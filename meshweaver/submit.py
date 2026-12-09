"""Submit side of the task path: from a Python function to its remote result.

This is the integration layer (member A) that connects every member's code:

1. **Package** the function and its arguments with member E's
   ``tasks.serializer.serialize_task`` (cloudpickle).
2. **Choose a peer** with member D's ``gossip.router.select_best_peer``: the
   lowest CPU load, free RAM as the tie-breaker, stale reports skipped. Only
   peers member C's DHT knows an address for are considered, and peers already
   tried for this task are excluded.
3. **Offer** the task (``TASK_OFFER``). If the peer replies
   ``accepted=False`` (member D's handshake), try the next peer. A peer with
   no offer handler answers ``NO_HANDLER``; that is treated as accepted, so
   the path works before the handshake is deployed as a module.
4. **Send** it over the transport (``TASK_SUBMIT``) and wait for the
   ``TASK_RESULT`` that member E's ``Tasks`` module replies with.
5. If no result arrives within ``task_timeout`` (the peer died or is
   unreachable), **re-route** to the next best peer, up to
   ``task_max_attempts`` peers. Member E's heartbeats will detect a dead
   worker sooner than the timeout once they land; this timeout is the backstop.

A task that runs but raises an exception is *not* re-routed: the error came
from the task itself, so running it elsewhere would fail the same way.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Callable, Optional

import cloudpickle

from .protocol import MessageType, TaskOffer, TaskStatus, TaskSubmit
from .transport import Address, TransportError

if TYPE_CHECKING:  # pragma: no cover
    from .node import Node


class TaskError(Exception):
    """Base class for task-path failures."""


class NoPeerAvailable(TaskError):
    """No fresh, reachable, untried peer is left to run the task."""


class TaskFailed(TaskError):
    """The task ran on a peer and raised an exception there."""

    def __init__(self, task_id: str, node_id: str, error: str) -> None:
        super().__init__(f"task {task_id} failed on {node_id[:8]}: {error}")
        self.task_id, self.node_id, self.error = task_id, node_id, error


class TaskLost(TaskError):
    """Every peer tried for the task died or stopped answering."""


@dataclass
class TaskOutcome:
    task_id: str
    value: Any
    node_id: str                      # hex ID of the node that ran it
    attempts: int                     # peers tried, including the successful one
    tried: list = field(default_factory=list)  # hex IDs of every peer tried, in order


AssignHook = Callable[[str, str, Address], None]   # (task_id, node_id, address)


def _busy_peers(node: "Node") -> set[str]:
    """Peers chosen for, or running, a task this node submitted."""
    active = {TaskStatus.PENDING.value, TaskStatus.ASSIGNED.value}
    return {t["worker"] for t in node.tasks.values()
            if t.get("status") in active and t.get("worker")}


def _choose_peer(node: "Node", exclude: set[str]) -> Optional[tuple[str, Address]]:
    """Least-loaded fresh peer with a known address, via member D's router.

    Load reports refresh only every ``gossip_interval``, so a burst of tasks
    would all pick the same "least loaded" peer. Peers already running one of
    this node's tasks are therefore skipped while any other peer is free.
    """
    from gossip.router import select_best_peer

    addresses = {p.node_id: tuple(p.address) for p in node.peers()}
    loads = node.module("gossip").get_peer_loads()
    candidates = [load for node_id, load in loads.items()
                  if node_id in addresses and node_id not in exclude]
    busy = _busy_peers(node)
    idle = [c for c in candidates if c.node_id not in busy]
    best = select_best_peer(idle or candidates, stale_after=node.config.stale_after)
    if best is None:
        return None
    # Log which peer was picked and why.
    node.log.event(
        "task.route",
        peer=best.node_id,
        cpu=best.cpu_usage,
        ram=best.free_ram_gb,
        reason="lowest_cpu_then_highest_free_ram",
        candidate_pool="idle" if idle else "all",
    )
    return best.node_id, addresses[best.node_id]


async def _offer(node: "Node", task_id: str, addr: Address) -> tuple[bool, str]:
    """Run the offer/accept handshake. Returns (accepted, reason)."""
    reply = await node.request(addr, MessageType.TASK_OFFER, TaskOffer(task_id))
    if reply.type is MessageType.TASK_OFFER_REPLY:
        decision = reply.parsed()
        return decision.accepted, decision.reason
    if reply.type is MessageType.ERROR and reply.parsed().code == "NO_HANDLER":
        return True, "no offer handler; accepted by default"
    return False, f"unexpected reply {reply.type.value}"


async def pull_loads_from_peers(node: "Node") -> int:
    """Copy the load reports that peers hold into this node's gossip store.

    Gossip pushes each node's load only to its ``gossip_fanout`` nearest
    neighbours, so a newly joined client may hear from nobody. Every node is
    someone's neighbour, though, so asking each peer for STATUS (which lists
    the reports it holds) and merging them gives the client a full load table.
    Returns how many reports were added or refreshed.
    """
    from .protocol import Status

    store = node.module("gossip").peer_store

    async def ask(addr):
        try:
            reply = await node.request(addr, MessageType.STATUS, Status(), timeout=1.0)
        except TransportError:
            return {}
        return reply.parsed().loads if reply.type is MessageType.STATUS_REPLY else {}

    now = time.time()
    views = await asyncio.gather(*(ask(tuple(p.address)) for p in node.peers()))
    added = 0
    for loads in views:
        for node_id, rep in loads.items():
            if node_id == node.id_hex:
                continue
            ts = now - rep["age"]
            mine = store.get_peer(node_id)
            if mine is not None and mine.timestamp >= ts:
                continue
            try:
                store.update_peer({"type": "GOSSIP_LOAD", "sender_id": node_id,
                                   "payload": {"node_id": node_id, "cpu_usage": rep["cpu"],
                                               "free_ram_gb": rep["ram"], "timestamp": ts}})
                added += 1
            except (ValueError, KeyError, TypeError):
                continue
    return added


async def run_task(node: "Node", func: Callable, *args: Any,
                   on_assign: Optional[AssignHook] = None, **kwargs: Any) -> TaskOutcome:
    """Run ``func(*args, **kwargs)`` on the best peer and return the outcome.

    The task's state is kept in ``node.tasks`` (shown by STATUS and the
    dashboard): pending -> assigned -> (re-routed -> assigned ...) -> done | failed.
    """
    from .tasks.serializer import serialize_task

    cfg = node.config
    task_id = uuid.uuid4().hex
    name = getattr(func, "__name__", type(func).__name__)
    blob = serialize_task(func, args, kwargs)
    submit = TaskSubmit(task_id=task_id, blob=blob, timeout=cfg.task_timeout)
    size = len(node.message(MessageType.TASK_SUBMIT, submit).encode())
    if size > cfg.max_message_size:
        raise TaskError(f"task {task_id} is {size} bytes, over the {cfg.max_message_size}-byte "
                        "message limit (large tasks need member B's TCP channel)")
    node.log.event("task.submit", task=task_id, func=name, bytes=size)
    node.record_task(task_id, func=name, status=TaskStatus.PENDING.value,
                     worker=None, attempts=0, error="")

    def fail(exc: TaskError) -> TaskError:
        node.record_task(task_id, status=TaskStatus.FAILED.value, error=str(exc))
        return exc

    tried: list[str] = []
    lost = 0
    while len(tried) < cfg.task_max_attempts:
        choice = _choose_peer(node, exclude=set(tried))
        if choice is None:
            break
        peer_id, addr = choice
        tried.append(peer_id)
        # Reserve the peer now, before awaiting the offer, so concurrent
        # submissions from this node pick different peers.
        node.record_task(task_id, worker=peer_id)

        try:
            accepted, reason = await _offer(node, task_id, addr)
        except TransportError:
            node.log.event("task.reroute", task=task_id, peer=peer_id, reason="no offer reply")
            node.record_task(task_id, status=TaskStatus.REROUTED.value, attempts=len(tried))
            lost += 1
            continue
        if not accepted:
            node.log.event("task.rejected", task=task_id, peer=peer_id, reason=reason)
            continue

        node.log.event("task.assign", task=task_id, peer=peer_id, attempt=len(tried))
        node.record_task(task_id, status=TaskStatus.ASSIGNED.value, worker=peer_id,
                         attempts=len(tried))
        if on_assign is not None:
            on_assign(task_id, peer_id, addr)
        try:
            reply = await node.request(addr, MessageType.TASK_SUBMIT, submit,
                                       timeout=cfg.task_timeout)
        except TransportError:
            node.log.event("task.reroute", task=task_id, peer=peer_id,
                           reason="no result before timeout")
            node.record_task(task_id, status=TaskStatus.REROUTED.value)
            lost += 1
            continue

        if reply.type is MessageType.ERROR:
            info = reply.parsed()
            node.log.event("task.reroute", task=task_id, peer=peer_id, reason=info.code)
            node.record_task(task_id, status=TaskStatus.REROUTED.value)
            continue
        result = reply.parsed()
        if result.status == TaskStatus.DONE.value:
            value = cloudpickle.loads(result.result) if result.result is not None else None
            node.log.event("task.done", task=task_id, peer=peer_id, attempts=len(tried))
            node.record_task(task_id, status=TaskStatus.DONE.value, result=repr(value)[:60])
            return TaskOutcome(task_id, value, peer_id, len(tried), tried)
        node.log.event("task.failed", task=task_id, peer=peer_id, error=result.error)
        raise fail(TaskFailed(task_id, peer_id, result.error))

    if lost and lost == len(tried):
        raise fail(TaskLost(f"task {task_id}: all {lost} peers tried stopped answering"))
    if tried:
        raise fail(NoPeerAvailable(f"task {task_id}: no peer accepted it after {len(tried)} tries"))
    raise fail(NoPeerAvailable(f"task {task_id}: no fresh peer load reports yet; "
                               "wait for gossip or check the mesh"))
