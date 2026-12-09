"""Node configuration: ports, gossip interval and timeouts.

Values are resolved in this order, later sources winning:

1. defaults in :class:`NodeConfig`
2. a JSON file (``--config node.json``)
3. environment variables named ``MESHWEAVER_<FIELD>`` (e.g. ``MESHWEAVER_PORT=9005``)
4. explicit overrides (command-line flags)

Every module reads its settings from the one ``NodeConfig`` the node runtime
creates, so intervals and timeouts are changed in a single place.
"""

from __future__ import annotations

import ipaddress
import json
import os
from dataclasses import asdict, dataclass, field, fields
from pathlib import Path
from typing import Any, Mapping, Optional

ENV_PREFIX = "MESHWEAVER_"

Address = tuple[str, int]


def parse_address(text: str) -> Address:
    """Parse ``"host:port"`` (or just ``"port"``, meaning localhost)."""
    text = text.strip()
    host, sep, port = text.rpartition(":")
    if not sep:
        host, port = "127.0.0.1", text
    try:
        port_num = int(port)
    except ValueError:
        raise ValueError(f"bad address {text!r}: port must be a number") from None
    if not 0 < port_num < 65536:
        raise ValueError(f"bad address {text!r}: port out of range")
    return (host or "127.0.0.1", port_num)


@dataclass
class NodeConfig:
    # Identity and network
    name: str = ""                       # human-readable; also seeds the node ID
    host: str = "127.0.0.1"
    port: int = 9000                     # 0 = let the OS pick a free port
    seeds: list = field(default_factory=list)  # [(host, port), ...] to join through

    # Transport (member B)
    max_message_size: int = 60_000       # bytes; larger payloads need TCP
    rpc_timeout: float = 2.0             # seconds to wait for a reply

    # DHT and peer discovery (member C)
    k: int = 20                          # k-bucket size and FIND_NODE reply size
    peer_refresh_interval: float = 2.0   # seconds between peer pings
    peer_max_misses: int = 3             # missed pings before a peer is dropped
    peer_liveness_interval: float = 2.0  # seconds between liveness pings to every peer
    bucket_idle_seconds: float = 60.0    # refresh a non-empty bucket idle this long

    # Optional multicast discovery (member C). Off by default; when on it runs
    # alongside seed bootstrap, so nodes on one LAN find each other with no
    # hard-coded addresses.
    multicast_enabled: bool = False
    multicast_group: str = "239.255.42.99"   # administratively scoped (local) range
    multicast_port: int = 9999               # separate from the node's own port
    multicast_interval: float = 5.0          # seconds between announcements

    # Gossip and routing (member D)
    gossip_interval: float = 5.0         # seconds between load broadcasts
    gossip_fanout: int = 3               # nearest neighbours to gossip to
    stale_after: float = 15.0            # seconds before a load entry is stale

    # Tasks (member E)
    heartbeat_interval: float = 2.0
    heartbeat_max_misses: int = 3
    task_timeout: float = 60.0
    task_max_attempts: int = 3            # peers to try before giving up on a task

    # Security (member E)
    security_enabled: bool = False
    private_key_path: Optional[str] = None
    trusted_public_keys: dict = field(default_factory=dict)

    # Runtime and logging (member A)
    shutdown_timeout: float = 5.0        # seconds to wait for modules to stop
    log_level: str = "INFO"
    log_json: bool = False               # JSON lines instead of readable text
    log_file: Optional[str] = None

    def __post_init__(self) -> None:
        self.seeds = [s if isinstance(s, tuple) else _coerce_seed(s) for s in self.seeds]
        self.validate()

    def validate(self) -> None:
        if not 0 <= self.port < 65536:
            raise ValueError(f"port out of range: {self.port}")
        positive = (
            "max_message_size", "rpc_timeout", "k", "peer_refresh_interval",
            "peer_liveness_interval", "bucket_idle_seconds",
            "peer_max_misses", "gossip_interval", "gossip_fanout", "stale_after",
            "heartbeat_interval", "heartbeat_max_misses", "task_timeout", "task_max_attempts",
            "shutdown_timeout", "multicast_interval",
        )
        for name in positive:
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be positive, got {getattr(self, name)}")
        if self.stale_after <= self.gossip_interval:
            raise ValueError("stale_after must be longer than gossip_interval")
        if not 0 < self.multicast_port < 65536:
            raise ValueError(f"multicast_port out of range: {self.multicast_port}")
        try:
            group = ipaddress.ip_address(self.multicast_group)
        except ValueError:
            raise ValueError(f"multicast_group is not an IP address: {self.multicast_group!r}") from None
        if not group.is_multicast:
            raise ValueError(f"multicast_group {self.multicast_group} is not a multicast address "
                             "(IPv4 multicast is 224.0.0.0-239.255.255.255)")
        if self.log_level.upper() not in {"DEBUG", "INFO", "WARNING", "ERROR"}:
            raise ValueError(f"unknown log level {self.log_level!r}")

        if not isinstance(self.trusted_public_keys, dict):
            raise ValueError("trusted_public_keys must be a dictionary")

    @property
    def address(self) -> Address:
        return (self.host, self.port)

    def to_dict(self) -> dict:
        data = asdict(self)
        data["seeds"] = [f"{h}:{p}" for h, p in self.seeds]
        return data

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "NodeConfig":
        known = {f.name for f in fields(cls)}
        unknown = set(data) - known
        if unknown:
            raise ValueError(f"unknown config keys: {sorted(unknown)}")
        return cls(**dict(data))

    def replace(self, **changes: Any) -> "NodeConfig":
        data = asdict(self)
        data.update({k: v for k, v in changes.items() if v is not None})
        return NodeConfig.from_dict(data)


def _coerce_seed(value: Any) -> Address:
    if isinstance(value, str):
        return parse_address(value)
    host, port = value
    return (str(host), int(port))


def _from_env(env: Mapping[str, str]) -> dict:
    """Read ``MESHWEAVER_*`` variables, converting each to its field's type."""
    out: dict[str, Any] = {}
    for f in fields(NodeConfig):
        raw = env.get(ENV_PREFIX + f.name.upper())
        if raw is None:
            continue
        default = getattr(NodeConfig(), f.name)
        if f.name == "seeds":
            out[f.name] = [parse_address(s) for s in raw.split(",") if s.strip()]
        elif isinstance(default, bool):
            out[f.name] = raw.strip().lower() in {"1", "true", "yes", "on"}
        elif isinstance(default, int):
            out[f.name] = int(raw)
        elif isinstance(default, float):
            out[f.name] = float(raw)
        else:
            out[f.name] = raw
    return out


def load_config(
    path: Optional[str | os.PathLike] = None,
    env: Optional[Mapping[str, str]] = None,
    **overrides: Any,
) -> NodeConfig:
    """Build a config from defaults, an optional JSON file, env vars and overrides."""
    data: dict[str, Any] = asdict(NodeConfig())
    if path is not None:
        loaded = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(loaded, dict):
            raise ValueError(f"{path}: config file must hold a JSON object")
        data.update(loaded)
    data.update(_from_env(os.environ if env is None else env))
    data.update({k: v for k, v in overrides.items() if v is not None})
    return NodeConfig.from_dict(data)
