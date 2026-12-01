"""Live mesh dashboard: every node's peers, CPU and RAM, and task states.

    meshweaver dashboard --seed 127.0.0.1:9000
    meshweaver dashboard --seed 127.0.0.1:9000 --once     # print one snapshot and exit

How it works:

* :class:`MeshMonitor` starts from the seed address(es), sends ``STATUS`` to
  every node it knows and adds the peers each one lists, so it discovers the
  whole mesh. ``STATUS`` is answered by the node runtime, so the dashboard
  never becomes anyone's peer.
* CPU and free RAM for a node come from the freshest gossip load report
  about it held by any other node: the same numbers the router uses.
* Task states come from the nodes that submitted them (``node.tasks``).
* A node that stops answering stays on the screen marked DOWN, so a killed
  node and its re-routed tasks are visible.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Optional

from rich.console import Console, Group
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from .logs import NodeLogger
from .protocol import (
    Dispatcher, Message, MessageType, Status, StatusReply, node_id_to_hex,
)
from .transport import Address, TransportError, UdpTransport

MONITOR_ID = node_id_to_hex(0)   # all-zero ID: a monitor, never a real node

STATUS_STYLE = {
    "pending": "yellow", "assigned": "cyan", "running": "cyan",
    "re-routed": "magenta", "done": "green", "failed": "red",
}


@dataclass
class NodeView:
    address: Address
    status: Optional[StatusReply] = None
    last_seen: float = 0.0          # monotonic time of the last STATUS reply

    @property
    def up(self) -> bool:
        return self.status is not None and self.last_seen > 0

    @property
    def name(self) -> str:
        return self.status.name if self.status else f"{self.address[0]}:{self.address[1]}"


@dataclass
class Snapshot:
    nodes: list = field(default_factory=list)   # NodeView, in discovery order
    taken_at: float = field(default_factory=time.time)

    def names(self) -> dict:
        return {v.status.node_id: v.status.name for v in self.nodes if v.status}

    def load_of(self, node_id: str) -> Optional[dict]:
        """Freshest load report about ``node_id`` held by any live node."""
        best = None
        for v in self.nodes:
            if v.up and node_id in v.status.loads:
                rep = v.status.loads[node_id]
                if best is None or rep["age"] < best["age"]:
                    best = rep
        return best

    def tasks(self) -> list:
        """Every task any live node submitted, newest first, with its submitter."""
        rows = []
        for v in self.nodes:
            if v.up:
                for t in v.status.tasks:
                    rows.append({**t, "submitter": v.status.name})
        return sorted(rows, key=lambda t: t.get("updated", 0), reverse=True)


class MeshMonitor:
    """Discovers the mesh from seed addresses and polls every node's STATUS."""

    def __init__(self, seeds: list[Address], timeout: float = 1.0,
                 down_after: float = 3.0) -> None:
        self.seeds = [tuple(s) for s in seeds]
        self.timeout = timeout
        self.down_after = down_after
        self.views: dict[Address, NodeView] = {}
        self._transport: Optional[UdpTransport] = None

    async def start(self, host: str = "127.0.0.1") -> None:
        self._transport = UdpTransport(Dispatcher(MONITOR_ID), NodeLogger("dashboard"))
        await self._transport.start(host, 0)

    async def close(self) -> None:
        if self._transport is not None:
            await self._transport.close()
            self._transport = None

    async def __aenter__(self) -> "MeshMonitor":
        await self.start()
        return self

    async def __aexit__(self, *exc) -> None:
        await self.close()

    async def _ask(self, addr: Address) -> Optional[StatusReply]:
        msg = Message.create(MessageType.STATUS, MONITOR_ID, Status())
        try:
            reply = await self._transport.request(addr, msg, timeout=self.timeout)
        except TransportError:
            return None
        return reply.parsed() if reply.type is MessageType.STATUS_REPLY else None

    async def poll(self) -> Snapshot:
        """Ask every known node (and any newly listed peer) for its status."""
        for s in self.seeds:
            self.views.setdefault(s, NodeView(s))
        asked: set[Address] = set()
        while True:
            pending = [a for a in self.views if a not in asked]
            if not pending:
                break
            asked.update(pending)
            replies = await asyncio.gather(*(self._ask(a) for a in pending))
            now = time.monotonic()
            for addr, st in zip(pending, replies):
                view = self.views[addr]
                if st is not None:
                    view.status, view.last_seen = st, now
                    for p in st.peer_list:
                        self.views.setdefault((p["host"], p["port"]),
                                              NodeView((p["host"], p["port"])))
                elif view.last_seen and now - view.last_seen > self.down_after:
                    view.last_seen = 0.0     # stopped answering: mark DOWN
        # Hide addresses that never answered once (not real nodes).
        nodes = [v for v in self.views.values() if v.status is not None]
        return Snapshot(nodes=nodes)


def _fmt_age(seconds: float) -> str:
    seconds = max(0, int(seconds))
    return f"{seconds // 60}m{seconds % 60:02d}s" if seconds >= 60 else f"{seconds}s"


def render(snap: Snapshot) -> Group:
    """Build the dashboard view for one snapshot."""
    names = snap.names()
    up = [v for v in snap.nodes if v.up]
    tasks = snap.tasks()
    counts = {s: sum(1 for t in tasks if t.get("status") == s) for s in STATUS_STYLE}

    summary = Text.assemble(
        ("MeshWeaver  ", "bold"),
        (f"{len(up)} up", "green"), " / ",
        (f"{len(snap.nodes) - len(up)} down", "red" if len(up) < len(snap.nodes) else "dim"),
        "   tasks: ",
        *[(f"{counts[s]} {s}  ", STATUS_STYLE[s]) for s in STATUS_STYLE if counts[s]],
        (time.strftime("  %H:%M:%S", time.localtime(snap.taken_at)), "dim"),
    )

    nodes = Table(title="Nodes", expand=True, title_justify="left")
    for col, kw in [("node", {}), ("address", {}), ("pid", {"justify": "right"}),
                    ("state", {}), ("uptime", {"justify": "right"}),
                    ("peers", {"justify": "right"}), ("CPU %", {"justify": "right"}),
                    ("free RAM GB", {"justify": "right"}), ("loads held", {"justify": "right"})]:
        nodes.add_column(col, **kw)
    for v in sorted(snap.nodes, key=lambda v: v.name):
        st = v.status
        load = snap.load_of(st.node_id)
        cpu = f"{load['cpu']:.1f}" if load else "-"
        ram = f"{load['ram']:.2f}" if load else "-"
        state = Text("UP", "green") if v.up else Text("DOWN", "bold red")
        nodes.add_row(st.name, f"{v.address[0]}:{v.address[1]}", str(st.pid or "-"), state,
                      _fmt_age(st.uptime) if v.up else "-",
                      str(st.peers) if v.up else "-", cpu, ram,
                      str(len(st.loads)) if v.up else "-",
                      style=None if v.up else "dim")

    task_table = Table(title="Tasks", expand=True, title_justify="left")
    for col in ("task", "function", "state", "worker", "attempts", "submitted by", "age", "result / error"):
        task_table.add_column(col)
    now = time.time()
    for t in tasks[:15]:
        status = t.get("status", "?")
        worker = names.get(t.get("worker") or "", (t.get("worker") or "-")[:8])
        detail = t.get("error") or t.get("result") or ""
        task_table.add_row(t["task_id"][:8], t.get("func", "?"),
                           Text(status, STATUS_STYLE.get(status, "")), worker,
                           str(t.get("attempts", 0)), t["submitter"],
                           _fmt_age(now - t.get("submitted", now)), detail[:40])
    if not tasks:
        task_table.add_row("-", "no tasks yet", "", "", "", "", "", "")

    return Group(Panel(summary), nodes, task_table)


async def run_dashboard(seeds: list[Address], interval: float = 1.0, once: bool = False,
                        console: Optional[Console] = None) -> None:
    console = console or Console()
    async with MeshMonitor(seeds) as monitor:
        if once:
            snap = await monitor.poll()
            if not snap.nodes:
                console.print(f"[red]No node answered at {seeds}[/red]")
                return
            console.print(render(snap))
            return
        with Live(console=console, refresh_per_second=4, screen=False) as live:
            while True:
                live.update(render(await monitor.poll()))
                await asyncio.sleep(interval)
