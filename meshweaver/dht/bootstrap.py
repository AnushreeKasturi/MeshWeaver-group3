"""Seed bootstrap, UDP multicast discovery and periodic DHT refresh."""

import asyncio
import json
import random
import socket
import struct

from ..protocol import (
    MessageType,
    Ping,
    PeerInfo,
    node_id_from_hex,
    node_id_to_hex,
)

from .lookup import iterative_find_node
from .rpc import request_ping


async def bootstrap(dht):
    """Connect to configured seed nodes, then perform a normal DHT lookup."""

    seeds = dht.node.config.seeds

    for host, port in seeds:
        try:
            response = await dht.node.request(
                (host, port),
                MessageType.PING,
                Ping(port=dht.node.address[1]),
                timeout=dht.node.config.rpc_timeout,
            )

            peer_id = node_id_from_hex(response.sender_id)

            peer = PeerInfo(
                node_id=node_id_to_hex(peer_id),
                host=host,
                port=port,
            )

            dht.add_peer(peer)

            dht.log.info("Connected to seed %s:%s", host, port)

        except Exception as error:
            dht.log.warning(
                "Could not connect to seed %s:%s: %s",
                host,
                port,
                error,
            )

    await iterative_find_node(dht, dht.node.node_id)


def _get_advertised_host(dht, multicast_group, multicast_port):
    """Choose an address other nodes can use to contact this node."""

    address = dht.node.address
    if address is None:
        raise RuntimeError("Node transport has not started")

    host, _port = address

    if host not in ("0.0.0.0", "::", ""):
        return host

    probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        probe.connect((multicast_group, multicast_port))
        return probe.getsockname()[0]
    finally:
        probe.close()


async def multicast_discovery(dht):
    """Discover peers by exchanging UDP multicast announcements."""

    config = dht.node.config
    group = config.multicast_group
    multicast_port = config.multicast_port
    interval = config.multicast_interval

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("", multicast_port))

        membership = struct.pack(
            "4s4s",
            socket.inet_aton(group),
            socket.inet_aton("0.0.0.0"),
        )

        sock.setsockopt(
            socket.IPPROTO_IP,
            socket.IP_ADD_MEMBERSHIP,
            membership,
        )

        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)

        # Use a blocking socket with a short timeout for Windows compatibility.
        sock.settimeout(0.2)

        dht._multicast_socket = sock

        advertised_host = _get_advertised_host(
            dht,
            group,
            multicast_port,
        )

        actual_address = dht.node.address
        if actual_address is None:
            raise RuntimeError("Node transport has not started")

        announcement = {
            "node_id": dht.node.id_hex,
            "host": advertised_host,
            "port": actual_address[1],
        }

        message = json.dumps(announcement).encode("utf-8")
        destination = (group, multicast_port)
        loop = asyncio.get_running_loop()

        dht.log.info(
            "Multicast discovery started on %s:%s",
            group,
            multicast_port,
        )

        next_announcement = 0.0

        while True:
            now = loop.time()

            if now >= next_announcement:
                sock.sendto(message, destination)
                next_announcement = loop.time() + interval

            try:
                data, _sender_address = await asyncio.to_thread(
                    sock.recvfrom,
                    4096,
                )
            except socket.timeout:
                continue
            except OSError:
                if getattr(dht, "_multicast_socket", None) is not sock:
                    break
                raise

            try:
                announcement = json.loads(data.decode("utf-8"))

                peer_id_hex = announcement["node_id"]
                peer_host = announcement["host"]
                peer_port = int(announcement["port"])

                peer_id = node_id_from_hex(peer_id_hex)

                if peer_id == dht.node.node_id:
                    continue

                if not peer_host or not 0 < peer_port < 65536:
                    continue

                peer = PeerInfo(
                    node_id=node_id_to_hex(peer_id),
                    host=peer_host,
                    port=peer_port,
                )

                dht.add_peer(peer)

                dht.log.info(
                    "Discovered peer %s at %s:%s",
                    peer_id_hex,
                    peer_host,
                    peer_port,
                )

                await iterative_find_node(dht, dht.node.node_id)

            except (KeyError, TypeError, ValueError, UnicodeDecodeError) as error:
                dht.log.warning(
                    "Ignoring invalid multicast announcement: %s",
                    error,
                )

            except asyncio.CancelledError:
                raise

            except Exception as error:
                dht.log.warning(
                    "Multicast peer discovery failed: %s",
                    error,
                )

    finally:
        if getattr(dht, "_multicast_socket", None) is sock:
            dht._multicast_socket = None

        sock.close()


async def liveness_loop(dht):
    """
    Check peer liveness independently from bucket refresh.

    A peer is removed after the configured number of consecutive
    failed PING requests.
    """

    interval = getattr(
        dht.node.config,
        "peer_liveness_interval",
        dht.node.config.peer_refresh_interval,
    )

    max_misses = getattr(
        dht.node.config,
        "peer_max_misses",
        3,
    )

    peer_misses = {}

    while True:
        await asyncio.sleep(interval)

        try:
            peers = dht.routing_table.get_all_peers()

            if not peers:
                peer_misses.clear()
                continue

            results = await asyncio.gather(
                *[
                    request_ping(dht, peer_id)
                    for peer_id in peers
                ],
                return_exceptions=True,
            )

            for peer_id, result in zip(peers, results):

                # Ignore peers that were removed by another operation.
                if peer_id not in dht.routing_table.get_all_peers():
                    peer_misses.pop(peer_id, None)
                    continue

                if result is True:
                    peer_misses[peer_id] = 0
                    continue

                peer_misses[peer_id] = (
                    peer_misses.get(peer_id, 0) + 1
                )

                misses = peer_misses[peer_id]

                dht.log.warning(
                    "Peer %s missed PING (%s/%s)",
                    peer_id,
                    misses,
                    max_misses,
                )

                if misses >= max_misses:
                    dht.remove_peer(peer_id)
                    peer_misses.pop(peer_id, None)

                    dht.log.event(
                        "peer.leave",
                        peer=peer_id,
                        reason="no reply",
                    )

                    dht.log.warning(
                        "Removed dead peer: %s",
                        peer_id,
                    )

            current_peers = set(
                dht.routing_table.get_all_peers()
            )

            for peer_id in list(peer_misses):
                if peer_id not in current_peers:
                    peer_misses.pop(peer_id, None)

        except asyncio.CancelledError:
            raise

        except Exception as error:
            dht.log.warning(
                "Peer liveness check failed: %s",
                error,
            )


async def refresh_loop(dht):
    """
    Refresh non-empty idle buckets independently from peer liveness.

    Bucket refresh uses a longer idle period to avoid unnecessary
    FIND_NODE requests.
    """

    refresh_interval = dht.node.config.peer_refresh_interval

    idle_seconds = getattr(
        dht.node.config,
        "bucket_idle_seconds",
        60.0,
    )

    while True:
        await asyncio.sleep(refresh_interval)

        try:
            # Retry seeds when the routing table is empty.
            if not dht.routing_table.get_all_peers():

                dht.log.info(
                    "Routing table is empty. Retrying seed connections."
                )

                for host, port in dht.node.config.seeds:
                    try:
                        response = await dht.node.request(
                            (host, port),
                            MessageType.PING,
                            Ping(port=dht.node.address[1]),
                            timeout=dht.node.config.rpc_timeout,
                        )

                        peer_id = node_id_from_hex(
                            response.sender_id
                        )

                        peer = PeerInfo(
                            node_id=node_id_to_hex(peer_id),
                            host=host,
                            port=port,
                        )

                        dht.add_peer(peer)

                        dht.log.info(
                            "Reconnected to seed %s:%s",
                            host,
                            port,
                        )

                    except Exception as error:
                        dht.log.warning(
                            "Seed retry failed for %s:%s: %s",
                            host,
                            port,
                            error,
                        )

            # Get only idle buckets containing peers.
            idle_buckets = dht.routing_table.get_idle_buckets(
                idle_seconds
            )

            for bucket_index in idle_buckets:

                try:
                    distance = (
                        (1 << bucket_index)
                        | random.getrandbits(bucket_index)
                    )

                    target_id = (
                        dht.node.node_id ^ distance
                    )

                    await iterative_find_node(
                        dht,
                        target_id,
                    )

                    dht.log.info(
                        "Refreshed bucket %s",
                        bucket_index,
                    )

                except asyncio.CancelledError:
                    raise

                except Exception as error:
                    dht.log.warning(
                        "Bucket %s refresh failed: %s",
                        bucket_index,
                        error,
                    )

                finally:
                    dht.routing_table.mark_bucket_refreshed(
                        bucket_index
                    )

        except asyncio.CancelledError:
            raise

        except Exception as error:
            dht.log.warning(
                "DHT bucket refresh failed: %s",
                error,
            )
