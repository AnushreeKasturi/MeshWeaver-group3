"""End-to-end task path: submit on one node, route with member D's router,
send over the transport, run with member E's executor, return the result.

Most tests run real nodes in one process. The node-failure test runs workers
as separate processes so one can be killed while it is running a task.
"""

import asyncio
import os
import subprocess
import sys
import time
from unittest.mock import Mock
from pathlib import Path

import pytest

from meshweaver.config import NodeConfig
from meshweaver.node import Node
from meshweaver.submit import NoPeerAvailable, TaskError, TaskFailed, run_task

ROOT = Path(__file__).resolve().parents[2]

FAST = dict(port=0, rpc_timeout=0.5, peer_refresh_interval=0.2,
            gossip_interval=0.3, stale_after=1.5, task_timeout=5.0)


async def wait_until(cond, timeout, step=0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cond():
            return True
        await asyncio.sleep(step)
    return cond()


def loads(node):
    return node.module("gossip").get_peer_loads()


def ready_to_route(node, n_peers):
    """The submitter knows every peer's address (DHT) and fresh load (gossip)."""
    return len(node.peers()) >= n_peers and len(loads(node)) >= n_peers


async def start_mesh(n, **extra):
    cfg = {**FAST, **extra}
    seed = Node(NodeConfig(name="node-0", **cfg))
    await seed.start()
    nodes = [seed]
    for i in range(1, n):
        node = Node(NodeConfig(name=f"node-{i}", seeds=[seed.address], **cfg))
        await node.start()
        nodes.append(node)
    assert await wait_until(lambda: ready_to_route(seed, n - 1), timeout=10), \
        (len(seed.peers()), len(loads(seed)))
    return nodes


async def stop_all(nodes):
    await asyncio.gather(*(n.stop() for n in nodes))


def set_load(node, peer, cpu, ram):
    """Overwrite what ``node`` believes ``peer``'s load is (as gossip would)."""
    node.module("gossip").peer_store.update_peer({
        "type": "GOSSIP_LOAD", "sender_id": peer.id_hex,
        "payload": {"node_id": peer.id_hex, "cpu_usage": cpu,
                    "free_ram_gb": ram, "timestamp": time.time()},
    })


def test_task_runs_on_another_node_and_returns_its_result():
    async def go():
        nodes = await start_mesh(4)
        try:
            out = await run_task(nodes[0], sum, [1, 2, 3, 4])
            assert out.value == 10
            assert out.node_id in {n.id_hex for n in nodes[1:]}
            assert out.attempts == 1 and out.tried == [out.node_id]
        finally:
            await stop_all(nodes)

    asyncio.run(go())


def test_monte_carlo_pi_runs_remotely():
    def estimate_pi(samples, seed):
        import random
        rng = random.Random(seed)
        inside = sum(1 for _ in range(samples) if rng.random() ** 2 + rng.random() ** 2 <= 1)
        return 4 * inside / samples

    async def go():
        nodes = await start_mesh(3)
        try:
            pi = await nodes[0].submit(estimate_pi, 50_000, seed=7)
            assert abs(pi - 3.14159) < 0.05
        finally:
            await stop_all(nodes)

    asyncio.run(go())


def test_task_that_raises_is_reported_and_not_rerouted():
    def divide(a, b):
        return a / b

    async def go():
        nodes = await start_mesh(4)
        try:
            with pytest.raises(TaskFailed) as err:
                await run_task(nodes[0], divide, 1, 0)
            assert "division by zero" in err.value.error
            assert err.value.node_id in {n.id_hex for n in nodes[1:]}
        finally:
            await stop_all(nodes)

    asyncio.run(go())



def test_routes_to_lowest_cpu_peer_with_ram_as_tie_breaker():
    async def go():
        # Slow gossip so the loads set below are not overwritten mid-test.
        nodes = await start_mesh(4, gossip_interval=30.0, stale_after=60.0)
        me, a, b, c = nodes

        try:
            set_load(me, a, cpu=80.0, ram=8.0)
            set_load(me, b, cpu=10.0, ram=1.0)
            set_load(me, c, cpu=10.0, ram=4.0)

            # Capture routing log events.
            me.log.event = Mock(wraps=me.log.event)

            out = await run_task(me, abs, -5)

            # Verify task result and selected peer.
            assert out.value == 5
            assert out.node_id == c.id_hex

            # Verify the task.route event.
            route_events = [
                call for call in me.log.event.call_args_list
                if call.args and call.args[0] == "task.route"
            ]

            assert len(route_events) == 1

            event = route_events[0]
            assert event.kwargs["peer"] == c.id_hex
            assert event.kwargs["cpu"] == 10.0
            assert event.kwargs["ram"] == 4.0
            assert event.kwargs["reason"] == (
                "lowest_cpu_then_highest_free_ram"
            )
            assert event.kwargs["candidate_pool"] == "idle"

        finally:
            await stop_all(nodes)

    asyncio.run(go())


def test_busy_peer_rejects_the_offer_and_the_next_best_runs_it():
    async def go():
        nodes = await start_mesh(4, gossip_interval=30.0, stale_after=60.0)
        me, a, b, c = nodes
        try:
            set_load(me, a, cpu=5.0, ram=4.0)    # best, but busy
            set_load(me, b, cpu=20.0, ram=4.0)   # next best
            set_load(me, c, cpu=90.0, ram=4.0)
            a.busy = True   # member D's GossipModule rejects TASK_OFFER while busy
            out = await run_task(me, max, 3, 9)
            assert out.value == 9
            assert out.tried == [a.id_hex, b.id_hex] and out.node_id == b.id_hex
        finally:
            await stop_all(nodes)

    asyncio.run(go())


def test_no_peers_raises_no_peer_available():
    async def go():
        async with Node(NodeConfig(name="alone", **FAST)) as node:
            with pytest.raises(NoPeerAvailable):
                await run_task(node, abs, -1)

    asyncio.run(go())


def test_task_too_large_for_one_message_is_refused_before_sending():
    async def go():
        nodes = await start_mesh(2)
        try:
            with pytest.raises(TaskError, match="message limit"):
                await run_task(nodes[0], len, b"x" * 100_000)
        finally:
            await stop_all(nodes)

    asyncio.run(go())


def test_worker_killed_mid_task_and_task_is_rerouted():
    """Kill the worker while it is running the task; another worker finishes it."""

    def slow_job():
        import time as _time
        _time.sleep(1.5)
        return "finished"

    base_port = 19830
    env = dict(os.environ,
               PYTHONPATH=str(ROOT) + os.pathsep + os.environ.get("PYTHONPATH", ""),
               MESHWEAVER_GOSSIP_INTERVAL="0.3", MESHWEAVER_STALE_AFTER="1.5",
               MESHWEAVER_PEER_REFRESH_INTERVAL="0.3", MESHWEAVER_RPC_TIMEOUT="0.5")

    async def go():
        me = Node(NodeConfig(name="submitter", **{**FAST, "task_timeout": 4.0}))
        await me.start()
        seed = f"{me.address[0]}:{me.address[1]}"
        procs = {}
        try:
            for i in range(3):
                port = base_port + i
                procs[port] = subprocess.Popen(
                    [sys.executable, "-m", "meshweaver.node", "--name", f"worker-{i}",
                     "--port", str(port), "--seed", seed],
                    cwd=ROOT, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            assert await wait_until(lambda: ready_to_route(me, 3), timeout=30), \
                (len(me.peers()), len(loads(me)))

            killed = []
            loop = asyncio.get_running_loop()

            def kill_first_worker(task_id, peer_id, addr):
                if not killed:
                    killed.append(peer_id)
                    # Kill it 0.5 s in, while it is still sleeping inside the task.
                    loop.call_later(0.5, procs[addr[1]].kill)

            out = await run_task(me, slow_job, on_assign=kill_first_worker)
            assert out.value == "finished"
            assert out.attempts == 2
            assert out.tried[0] == killed[0] and out.node_id != killed[0]
        finally:
            for p in procs.values():
                if p.poll() is None:
                    p.kill()
            await me.stop()

    asyncio.run(go())
