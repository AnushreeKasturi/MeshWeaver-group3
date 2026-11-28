"""DHT RPC request helpers."""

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
    """Check whether a peer responds to PING."""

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

        # PONG uses the Ping payload in the shared protocol.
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
    address = dht.peer_addresses.get(peer_id)

    if address is None:
        return []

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


async def request_store(dht, peer_id, key, value):
    address = dht.peer_addresses.get(peer_id)

    if address is None:
        return False

    response = await dht.node.request(
        address,
        MessageType.STORE,
        Store(key=key, value=value),
        timeout=dht.node.config.rpc_timeout,
    )

    result = response.parsed()

    return isinstance(result, StoreReply) and result.ok


async def request_find_value(dht, peer_id, key):
    address = dht.peer_addresses.get(peer_id)

    if address is None:
        return None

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
