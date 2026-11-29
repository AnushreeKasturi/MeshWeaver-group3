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


def _choose_peer(node: "Node", exclude: set[str]) -> Optional[tuple[str, Address]]:
    """Least-loaded fresh peer with a known address, via member D's router."""
    from gossip.router import select_best_peer

    addresses = {p.node_id: tuple(p.address) for p in node.peers()}
    loads = node.module("gossip").get_peer_loads()
    candidates = [load for node_id, load in loads.items()
                  if node_id in addresses and node_id not in exclude]
    best = select_best_peer(candidates, stale_after=node.config.stale_after)
    if best is None:
        return None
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


async def run_task(node: "Node", func: Callable, *args: Any,
                   on_assign: Optional[AssignHook] = None, **kwargs: Any) -> TaskOutcome:
    """Run ``func(*args, **kwargs)`` on the best peer and return the outcome."""
    from .tasks.serializer import serialize_task

    cfg = node.config
    task_id = uuid.uuid4().hex
    blob = serialize_task(func, args, kwargs)
    submit = TaskSubmit(task_id=task_id, blob=blob, timeout=cfg.task_timeout)
    size = len(node.message(MessageType.TASK_SUBMIT, submit).encode())
    if size > cfg.max_message_size:
        raise TaskError(f"task {task_id} is {size} bytes, over the {cfg.max_message_size}-byte "
                        "message limit (large tasks need member B's TCP channel)")
    node.log.event("task.submit", task=task_id, bytes=size)

    tried: list[str] = []
    lost = 0
    while len(tried) < cfg.task_max_attempts:
        choice = _choose_peer(node, exclude=set(tried))
        if choice is None:
            break
        peer_id, addr = choice
        tried.append(peer_id)

        try:
            accepted, reason = await _offer(node, task_id, addr)
        except TransportError:
            node.log.event("task.reroute", task=task_id, peer=peer_id, reason="no offer reply")
            lost += 1
            continue
        if not accepted:
            node.log.event("task.rejected", task=task_id, peer=peer_id, reason=reason)
            continue

        node.log.event("task.assign", task=task_id, peer=peer_id, attempt=len(tried))
        if on_assign is not None:
            on_assign(task_id, peer_id, addr)
        try:
            reply = await node.request(addr, MessageType.TASK_SUBMIT, submit,
                                       timeout=cfg.task_timeout)
        except TransportError:
            node.log.event("task.reroute", task=task_id, peer=peer_id,
                           reason="no result before timeout")
            lost += 1
            continue

        if reply.type is MessageType.ERROR:
            info = reply.parsed()
            node.log.event("task.reroute", task=task_id, peer=peer_id, reason=info.code)
            continue
        result = reply.parsed()
        if result.status == TaskStatus.DONE.value:
            value = cloudpickle.loads(result.result) if result.result is not None else None
            node.log.event("task.done", task=task_id, peer=peer_id, attempts=len(tried))
            return TaskOutcome(task_id, value, peer_id, len(tried), tried)
        node.log.event("task.failed", task=task_id, peer=peer_id, error=result.error)
        raise TaskFailed(task_id, peer_id, result.error)

    if lost and lost == len(tried):
        raise TaskLost(f"task {task_id}: all {lost} peers tried stopped answering")
    if tried:
        raise NoPeerAvailable(f"task {task_id}: no peer accepted it after {len(tried)} tries")
    raise NoPeerAvailable(f"task {task_id}: no fresh peer load reports yet; "
                          "wait for gossip or check the mesh")
