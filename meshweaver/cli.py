"""The ``meshweaver`` command.

    meshweaver start --name node-0 --port 9000
    meshweaver start --name node-1 --port 9001 --seed 127.0.0.1:9000
    meshweaver submit --seed 127.0.0.1:9000 meshweaver.examples:estimate_pi 200000
    meshweaver submit --seed 127.0.0.1:9000 meshweaver.examples:slow_square 7 --repeat 10
    meshweaver dashboard --seed 127.0.0.1:9000

``start`` runs one node until Ctrl+C (same flags as ``python -m meshweaver.node``).

``submit`` joins the mesh as a short-lived client, waits until it knows at
least one peer's address and load, runs ``module:function`` with the given
arguments on the least-loaded peer, and prints each result and which node ran
it. The client runs the DHT and gossip but not the tasks module, so it never
executes other people's tasks. Arguments are Python literals (``7``, ``2.5``,
``"text"``, ``[1, 2]``); anything else is passed as a string. ``key=value``
arguments become keyword arguments.

``dashboard`` shows every node's peers, CPU and RAM, and task states, live.
"""

from __future__ import annotations

import argparse
import ast
import asyncio
import importlib
import sys
import time
from typing import Any, Callable, Optional, Sequence

from .config import load_config, parse_address
from .logs import setup_logging


# ---------------------------------------------------------------------------
# argument helpers
# ---------------------------------------------------------------------------

def load_function(spec: str) -> Callable:
    """Import ``"package.module:function"``."""
    module_name, sep, func_name = spec.partition(":")
    if not sep or not module_name or not func_name:
        raise ValueError(f"function must look like module:function, got {spec!r}")
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise ValueError(f"cannot import {module_name!r}: {exc}") from None
    func = getattr(module, func_name, None)
    if not callable(func):
        raise ValueError(f"{module_name} has no function {func_name!r}")
    return func


def parse_value(text: str) -> Any:
    """A Python literal if it parses as one, otherwise the text itself."""
    try:
        return ast.literal_eval(text)
    except (ValueError, SyntaxError):
        return text


def parse_call_args(items: Sequence[str]) -> tuple[list, dict]:
    args, kwargs = [], {}
    for item in items:
        key, sep, value = item.partition("=")
        if sep and key.isidentifier():
            kwargs[key] = parse_value(value)
        else:
            args.append(parse_value(item))
    return args, kwargs


# ---------------------------------------------------------------------------
# submit
# ---------------------------------------------------------------------------

def client_modules() -> list:
    """Modules for a submit-only client: member C's DHT to find peers, and
    member D's gossip in listen-only mode, so the client keeps a load table
    for routing but never advertises its own load and is never picked as a
    worker. No tasks module, so it never runs anyone's tasks."""
    from gossip import GossipModule
    from gossip.peer_store import PeerLoadStore

    from .dht.node import DHT

    class ListenOnlyGossip(GossipModule):
        async def start(self):
            self.peer_store = PeerLoadStore(stale_after=self.node.config.stale_after)

    return [DHT(), ListenOnlyGossip()]


async def submit_command(args: argparse.Namespace, out=None) -> int:
    from .node import Node
    from .submit import TaskError, pull_loads_from_peers, run_task

    out = out or sys.stdout
    func = load_function(args.function)
    call_args, call_kwargs = parse_call_args(args.args)
    seeds = [parse_address(s) for s in (args.seed or [])]
    if not seeds and not args.multicast:
        print("error: give --seed HOST:PORT or --multicast", file=sys.stderr)
        return 2
    config = load_config(
        args.config, name=args.name or "submit-client", host=args.host, port=0,
        seeds=seeds, multicast_enabled=True if args.multicast else None,
        task_timeout=args.timeout,
    )
    client = Node(config, modules=client_modules())
    await client.start()
    try:
        deadline = time.monotonic() + args.wait
        while time.monotonic() < deadline:
            await pull_loads_from_peers(client)
            ids = {p.node_id for p in client.peers()}
            if ids & set(client.peer_loads()):
                break
            await asyncio.sleep(0.5)
        else:
            print(f"error: no peer with a load report within {args.wait:.0f}s "
                  "(is the mesh running?)", file=out)
            return 1

        async def one(i: int) -> bool:
            t0 = time.monotonic()
            await pull_loads_from_peers(client)
            try:
                res = await run_task(client, func, *call_args, **call_kwargs)
            except TaskError as exc:
                print(f"[{i}] FAILED  {exc}", file=out, flush=True)
                return False
            names = await _peer_names(client)
            worker = names.get(res.node_id, res.node_id[:8])
            extra = f", re-routed after {res.attempts - 1} lost" if res.attempts > 1 else ""
            print(f"[{i}] {args.function}  ->  {res.value!r}   "
                  f"(ran on {worker}, {time.monotonic() - t0:.2f}s{extra})", file=out, flush=True)
            return True

        if args.parallel:
            results = await asyncio.gather(*(one(i + 1) for i in range(args.repeat)))
        else:
            results = [await one(i + 1) for i in range(args.repeat)]
        if args.keep:
            print("Done. Staying in the mesh so the dashboard can show these tasks; "
                  "Ctrl+C to leave.", file=out, flush=True)
            await asyncio.Event().wait()
        return 0 if all(results) else 1
    finally:
        await client.stop()


async def _peer_names(node) -> dict:
    """node_id -> name for every peer, via STATUS (best effort)."""
    from .protocol import MessageType, Status
    from .transport import TransportError

    async def ask(p):
        try:
            reply = await node.request(tuple(p.address), MessageType.STATUS, Status(), timeout=0.5)
            return p.node_id, reply.parsed().name
        except (TransportError, AttributeError):
            return p.node_id, p.node_id[:8]

    return dict(await asyncio.gather(*(ask(p) for p in node.peers())))


# ---------------------------------------------------------------------------
# parser
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    from .node import build_arg_parser

    p = argparse.ArgumentParser(prog="meshweaver",
                                description="MeshWeaver: a serverless Python task mesh.")
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("start", parents=[build_arg_parser()], add_help=False,
                   help="run one node until Ctrl+C")

    s = sub.add_parser("submit", help="run a function on the least-loaded peer")
    s.add_argument("function", help="module:function, e.g. meshweaver.examples:estimate_pi")
    s.add_argument("args", nargs="*", help="arguments (Python literals; key=value for keywords)")
    s.add_argument("--seed", action="append", metavar="HOST:PORT", help="node to join through")
    s.add_argument("--multicast", action="store_true", help="find the mesh by multicast")
    s.add_argument("--repeat", type=int, default=1, help="submit the task this many times")
    s.add_argument("--parallel", action="store_true", help="submit the repeats concurrently")
    s.add_argument("--timeout", type=float, default=None, help="seconds to wait for each result")
    s.add_argument("--wait", type=float, default=20.0,
                   help="seconds to wait for peer load reports before giving up")
    s.add_argument("--keep", action="store_true",
                   help="stay in the mesh afterwards so the dashboard shows the tasks")
    s.add_argument("--name", help="client node name (default submit-client)")
    s.add_argument("--host", help="interface to bind")
    s.add_argument("--config", help="JSON config file")

    d = sub.add_parser("dashboard", help="live view of peers, CPU/RAM and tasks")
    d.add_argument("--seed", action="append", required=True, metavar="HOST:PORT")
    d.add_argument("--interval", type=float, default=1.0, help="seconds between refreshes")
    d.add_argument("--once", action="store_true", help="print one snapshot and exit")
    return p


def main(argv: Optional[Sequence[str]] = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv[:1] == ["start"]:
        from .node import main as node_main

        node_main(argv[1:])
        return 0

    args = build_parser().parse_args(argv)
    if args.command == "submit":
        setup_logging("WARNING")
        if args.repeat < 1:
            print("error: --repeat must be at least 1", file=sys.stderr)
            return 2
        try:
            return asyncio.run(submit_command(args))
        except ValueError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
        except KeyboardInterrupt:
            return 130
    if args.command == "dashboard":
        from .dashboard import run_dashboard

        setup_logging("ERROR")
        try:
            asyncio.run(run_dashboard([parse_address(s) for s in args.seed],
                                      interval=args.interval, once=args.once))
        except KeyboardInterrupt:
            pass
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
