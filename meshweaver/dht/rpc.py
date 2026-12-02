"""DHT RPC request helpers.

This module contains helper functions for communicating
with remote DHT peers using the shared MeshWeaver protocol.
"""

from ..protocol import (
    MessageType,
    Ping,
    FindNode,
    FindNodeReply,
    FindValue,
    FindValueReply,
    Store,
    StoreReply,
    node_id_to_hex,
)


async def request_ping(dht, peer_id):
    """Check whether a peer responds successfully to PING."""

    address = dht.peer_addresses.get(peer_id)

    if address is None:
        return False

    try:
        response = await dht.node.request(
            address,
            MessageType.PING,
            Ping(port=dht.node.config.port),
            timeout=dht.node.config.rpc_timeout,
        )

        # Validate the PONG response.
        return (
            response.type == MessageType.PONG
            and isinstance(response.parsed(), Ping)
        )

    except Exception as error:
        dht.log.debug(
            "Peer %s did not respond to PING: %s",
            peer_id,
            error,
        )
        return False


async def request_find_node(dht, peer_id, target_id):
    """Request the closest peers to a target node ID."""

    address = dht.peer_addresses.get(peer_id)

    if address is None:
        return []

    try:
        response = await dht.node.request(
            address,
            MessageType.FIND_NODE,
            FindNode(target_id=node_id_to_hex(target_id)),
            timeout=dht.node.config.rpc_timeout,
        )

        result = response.parsed()

        if not isinstance(result, FindNodeReply):
            return []

        return result.peer_infos()

    except Exception as error:
        dht.log.warning(
            "FIND_NODE failed for peer %s: %s",
            peer_id,
            error,
        )
        return []


async def request_store(dht, peer_id, key, value):
    """Send a STORE request to a remote peer."""

    address = dht.peer_addresses.get(peer_id)

    if address is None:
        return False

    try:
        response = await dht.node.request(
            address,
            MessageType.STORE,
            Store(key=key, value=value),
            timeout=dht.node.config.rpc_timeout,
        )

        result = response.parsed()

        return (
            isinstance(result, StoreReply)
            and result.ok
        )

    except Exception as error:
        dht.log.warning(
            "STORE failed for peer %s: %s",
            peer_id,
            error,
        )
        return False


async def request_find_value(dht, peer_id, key):
    """Request a stored value from a remote peer."""

    address = dht.peer_addresses.get(peer_id)

    if address is None:
        return None

    try:
        response = await dht.node.request(
            address,
            MessageType.FIND_VALUE,
            FindValue(key=key),
            timeout=dht.node.config.rpc_timeout,
        )

        result = response.parsed()

        if not isinstance(result, FindValueReply):
            return None

        if result.found:
            return result.value

        return None

    except Exception as error:
        dht.log.warning(
            "FIND_VALUE failed for peer %s: %s",
            peer_id,
            error,
        )
        return None
