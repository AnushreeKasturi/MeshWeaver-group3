
"""Integration test for routing to idle workers under simulated load."""

import asyncio
import time

from meshweaver.config import NodeConfig
from meshweaver.node import Node
from meshweaver.submit import _choose_peer, run_task


FAST = dict(
    port=0,
    rpc_timeout=0.5,
    peer_refresh_interval=0.2,
    gossip_interval=0.3,
    stale_after=1.5,
    task_timeout=10.0,
)


async def wait_until(cond, timeout, step=0.05):
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        if cond():
            return True
        await asyncio.sleep(step)

    return cond()


def ready_to_route(node, n_peers):
    loads = node.module("gossip").get_peer_loads()
    return len(node.peers()) >= n_peers and len(loads) >= n_peers


async def start_mesh(n):
    seed = Node(NodeConfig(name="load-node-0", **FAST))
    await seed.start()

    nodes = [seed]

    for i in range(1, n):
        node = Node(
            NodeConfig(
                name=f"load-node-{i}",
                seeds=[seed.address],
                **FAST,
            )
        )
        await node.start()
        nodes.append(node)

    assert await wait_until(
        lambda: ready_to_route(seed, n - 1),
        timeout=10,
    ), "Mesh did not become ready"

    return nodes


async def stop_all(nodes):
    await asyncio.gather(*(node.stop() for node in nodes))


def test_new_tasks_are_routed_to_idle_workers_under_simulated_load():

    async def go():
        nodes = await start_mesh(4)
        submitter = nodes[0]
        workers = {node.id_hex: node for node in nodes[1:]}

        try:
            # Identify the first two peers selected using real gossip loads.
            first = _choose_peer(submitter, exclude=set())
            assert first is not None

            first_id = first[0]

            second = _choose_peer(submitter, exclude={first_id})
            assert second is not None

            second_id = second[0]

            busy_ids = {first_id, second_id}

            # Simulate two workers already executing tasks.
            for peer_id in busy_ids:
                workers[peer_id].busy = True

            assert all(workers[peer_id].busy for peer_id in busy_ids)

            # The busy workers reject offers through GossipModule.
            # The router should eventually select the remaining idle worker.
            out = await run_task(submitter, abs, -42)

            idle_id = next(
                peer_id for peer_id in workers
                if peer_id not in busy_ids
            )

            assert out.value == 42
            assert out.node_id == idle_id
            assert out.tried[:2] == [first_id, second_id]
            assert out.attempts == 3

        finally:
            # Simulated tasks finish; mark the workers idle again.
            for worker in workers.values():
                worker.busy = False

            await stop_all(nodes)

    asyncio.run(go())
