"""Week 4: dashboard data, submit clients and the meshweaver command, end to end."""

import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path

from rich.console import Console

from meshweaver.cli import client_modules
from meshweaver.config import NodeConfig
from meshweaver.dashboard import MeshMonitor, render
from meshweaver.node import Node
from meshweaver.submit import pull_loads_from_peers, run_task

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


async def start_mesh(n):
    seed = Node(NodeConfig(name="node-0", **FAST))
    await seed.start()
    nodes = [seed]
    for i in range(1, n):
        node = Node(NodeConfig(name=f"node-{i}", seeds=[seed.address], **FAST))
        await node.start()
        nodes.append(node)
    assert await wait_until(
        lambda: len(seed.peers()) >= n - 1 and len(seed.peer_loads()) >= n - 1, timeout=10)
    return nodes


def text_of(renderable) -> str:
    console = Console(record=True, width=160, color_system=None)
    console.print(renderable)
    return console.export_text()


def test_dashboard_shows_nodes_loads_tasks_and_a_node_going_down():
    async def go():
        nodes = await start_mesh(4)
        try:
            await run_task(nodes[0], abs, -3)
            await run_task(nodes[0], max, 1, 2)
            async with MeshMonitor([nodes[0].address], timeout=0.3, down_after=0.5) as mon:
                snap = await mon.poll()
                assert {v.name for v in snap.nodes} == {f"node-{i}" for i in range(4)}
                assert all(v.up for v in snap.nodes)
                # CPU/RAM for every node comes from someone's gossip report.
                assert all(snap.load_of(v.status.node_id) for v in snap.nodes)
                tasks = snap.tasks()
                assert [t["status"] for t in tasks] == ["done", "done"]
                assert {t["func"] for t in tasks} == {"abs", "max"}
                text = text_of(render(snap))
                assert "4 up" in text and "2 done" in text and "node-3" in text

                victim = nodes.pop()
                await victim.stop()
                await asyncio.sleep(0.8)
                await mon.poll()
                await asyncio.sleep(0.6)
                snap = await mon.poll()
                down = [v.name for v in snap.nodes if not v.up]
                assert down == [victim.name]
                assert "DOWN" in text_of(render(snap))
        finally:
            await asyncio.gather(*(n.stop() for n in nodes))

    asyncio.run(go())


def test_burst_of_tasks_spreads_across_idle_peers():
    async def go():
        nodes = await start_mesh(4)
        try:
            outs = await asyncio.gather(*(run_task(nodes[0], abs, -i) for i in range(3)))
            assert len({o.node_id for o in outs}) == 3
        finally:
            await asyncio.gather(*(n.stop() for n in nodes))

    asyncio.run(go())


def test_submit_client_pulls_loads_and_is_never_chosen_as_a_worker():
    async def go():
        nodes = await start_mesh(3)
        client = Node(NodeConfig(name="client", seeds=[nodes[0].address], **FAST),
                      modules=client_modules())
        await client.start()
        try:
            assert await wait_until(lambda: len(client.peers()) >= 3, timeout=10)
            await pull_loads_from_peers(client)
            assert set(client.peer_loads()) >= {n.id_hex for n in nodes}
            out = await run_task(client, abs, -7)
            assert out.value == 7 and out.node_id != client.id_hex
            await asyncio.sleep(1.0)    # several gossip rounds
            # The client never advertised a load, so nobody can route to it.
            assert all(client.id_hex not in n.peer_loads() for n in nodes)
        finally:
            await asyncio.gather(*(n.stop() for n in nodes + [client]))

    asyncio.run(go())


def test_meshweaver_command_submit_and_dashboard_against_real_processes():
    base = 19860
    env = dict(os.environ, PYTHONIOENCODING="utf-8",
               PYTHONPATH=str(ROOT) + os.pathsep + os.environ.get("PYTHONPATH", ""),
               MESHWEAVER_GOSSIP_INTERVAL="0.5", MESHWEAVER_STALE_AFTER="3",
               MESHWEAVER_PEER_REFRESH_INTERVAL="0.3")
    procs = []
    try:
        for i in range(3):
            cmd = [sys.executable, "-m", "meshweaver", "start", "--name", f"w{i}",
                   "--port", str(base + i)]
            if i:
                cmd += ["--seed", f"127.0.0.1:{base}"]
            procs.append(subprocess.Popen(cmd, cwd=ROOT, env=env,
                                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
            time.sleep(0.5 if i == 0 else 0)

        def mw(*args):
            return subprocess.run([sys.executable, "-m", "meshweaver", *args], cwd=ROOT, env=env,
                                  capture_output=True, text=True, encoding="utf-8", timeout=90)

        r = mw("submit", "--seed", f"127.0.0.1:{base}", "--wait", "30",
               "meshweaver.examples:estimate_pi", "20000", "seed=3")
        assert r.returncode == 0, r.stdout + r.stderr
        assert "estimate_pi  ->  3.1" in r.stdout and "ran on w" in r.stdout

        r = mw("submit", "--seed", f"127.0.0.1:{base}", "meshweaver.examples:fail")
        assert r.returncode == 1 and "FAILED" in r.stdout and "always fails" in r.stdout

        r = mw("dashboard", "--seed", f"127.0.0.1:{base}", "--once")
        assert r.returncode == 0, r.stderr
        assert all(f"w{i}" in r.stdout for i in range(3)) and "UP" in r.stdout
    finally:
        for p in procs:
            p.kill()
