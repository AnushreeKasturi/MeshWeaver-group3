import asyncio
from types import SimpleNamespace
from unittest.mock import MagicMock

from meshweaver.dht.rpc import (
    request_ping,
    request_find_node,
    request_store,
    request_find_value,
)

from meshweaver.protocol import (
    FindNodeReply,
    FindValueReply,
    StoreReply,
    PeerInfo,
    Ping,
    MessageType,
    node_id_to_hex,
)


class FakeResponse:
    def __init__(self, result, message_type=None):
        self.result = result
        self.type = message_type

    def parsed(self):
        return self.result


class FakeNode:
    def __init__(self, response=None, error=None):
        self.response = response
        self.error = error
        self.calls = []

        self.config = SimpleNamespace(
            rpc_timeout=2.0,
            port=9000,
        )

        # Actual address assigned to this mocked node.
        self.address = ("127.0.0.1", 9000)

    async def request(
        self,
        address,
        message_type,
        payload,
        timeout=None,
    ):
        self.calls.append(
            (address, message_type, payload, timeout)
        )

        if self.error:
            raise self.error

        return self.response


def make_dht(response=None, error=None):
    dht = SimpleNamespace()

    dht.peer_addresses = {
        200: ("127.0.0.1", 9001)
    }

    dht.node = FakeNode(
        response=response,
        error=error,
    )

    # Mock logger required by rpc.py when requests fail.
    dht.log = MagicMock()

    return dht


# -------------------------------------------------
# PING REQUEST TESTS - WEEK 3
# -------------------------------------------------

def test_request_ping_success():
    dht = make_dht(
        FakeResponse(
            Ping(port=9001),
            message_type=MessageType.PONG,
        )
    )

    result = asyncio.run(request_ping(dht, 200))

    assert result is True
    assert len(dht.node.calls) == 1
    assert dht.node.calls[0][0] == ("127.0.0.1", 9001)
    assert dht.node.calls[0][1] == MessageType.PING

    # Verify that PING advertises the actual node port.
    sent_payload = dht.node.calls[0][2]
    assert sent_payload.port == 9000


def test_request_ping_failure():
    dht = make_dht(
        FakeResponse(
            Ping(port=9001),
            message_type=MessageType.PING,
        )
    )

    result = asyncio.run(request_ping(dht, 200))

    assert result is False


def test_request_ping_unknown_peer():
    dht = make_dht(
        FakeResponse(
            Ping(port=9001),
            message_type=MessageType.PONG,
        )
    )

    result = asyncio.run(request_ping(dht, 999))

    assert result is False
    assert dht.node.calls == []


def test_request_ping_handles_exception():
    dht = make_dht(
        error=TimeoutError("Peer did not respond")
    )

    result = asyncio.run(request_ping(dht, 200))

    assert result is False


# -------------------------------------------------
# FIND NODE REQUEST TESTS
# -------------------------------------------------

def test_request_find_node():
    peer = PeerInfo(
        node_id=node_id_to_hex(300),
        host="127.0.0.1",
        port=9002,
    )

    dht = make_dht(
        FakeResponse(
            FindNodeReply.from_peers([peer])
        )
    )

    result = asyncio.run(
        request_find_node(dht, 200, 300)
    )

    assert len(result) == 1
    assert result[0].node_id == node_id_to_hex(300)
    assert len(dht.node.calls) == 1


def test_request_find_node_unknown_peer():
    dht = make_dht(
        FakeResponse(FindNodeReply.from_peers([]))
    )

    result = asyncio.run(
        request_find_node(dht, 999, 300)
    )

    assert result == []
    assert dht.node.calls == []


def test_request_find_node_handles_exception():
    dht = make_dht(
        error=TimeoutError("Peer unavailable")
    )

    result = asyncio.run(
        request_find_node(dht, 200, 300)
    )

    assert result == []


# -------------------------------------------------
# STORE REQUEST TESTS
# -------------------------------------------------

def test_request_store_success():
    dht = make_dht(
        FakeResponse(StoreReply(ok=True))
    )

    result = asyncio.run(
        request_store(dht, 200, "name", "Sahana")
    )

    assert result is True
    assert len(dht.node.calls) == 1


def test_request_store_failure():
    dht = make_dht(
        FakeResponse(StoreReply(ok=False))
    )

    result = asyncio.run(
        request_store(dht, 200, "name", "Sahana")
    )

    assert result is False


def test_request_store_unknown_peer():
    dht = make_dht(
        FakeResponse(StoreReply(ok=True))
    )

    result = asyncio.run(
        request_store(dht, 999, "name", "Sahana")
    )

    assert result is False
    assert dht.node.calls == []


def test_request_store_handles_exception():
    dht = make_dht(
        error=TimeoutError("STORE request failed")
    )

    result = asyncio.run(
        request_store(dht, 200, "name", "Sahana")
    )

    assert result is False


# -------------------------------------------------
# FIND VALUE REQUEST TESTS
# -------------------------------------------------

def test_request_find_value_success():
    dht = make_dht(
        FakeResponse(
            FindValueReply(
                found=True,
                value="Sahana",
            )
        )
    )

    result = asyncio.run(
        request_find_value(dht, 200, "name")
    )

    assert result == "Sahana"


def test_request_find_value_missing():
    dht = make_dht(
        FakeResponse(
            FindValueReply(found=False)
        )
    )

    result = asyncio.run(
        request_find_value(dht, 200, "unknown")
    )

    assert result is None


def test_request_find_value_unknown_peer():
    dht = make_dht(
        FakeResponse(
            FindValueReply(found=True, value="Sahana")
        )
    )

    result = asyncio.run(
        request_find_value(dht, 999, "name")
    )

    assert result is None
    assert dht.node.calls == []


def test_request_find_value_handles_exception():
    dht = make_dht(
        error=TimeoutError("FIND_VALUE request failed")
    )

    result = asyncio.run(
        request_find_value(dht, 200, "name")
    )

    assert result is None


# -------------------------------------------------
# WEEK 3: TASK RECORD RPC TESTS
# -------------------------------------------------

def test_request_store_task_record():
    task_record = {
        "task_id": "task-001",
        "assigned_node": "node-abc",
        "status": "assigned",
    }

    dht = make_dht(
        FakeResponse(StoreReply(ok=True))
    )

    result = asyncio.run(
        request_store(
            dht,
            200,
            "task_record:task-001",
            task_record,
        )
    )

    assert result is True
    assert len(dht.node.calls) == 1

    sent_payload = dht.node.calls[0][2]

    assert sent_payload.key == "task_record:task-001"
    assert sent_payload.value == task_record


def test_request_find_task_record():
    task_record = {
        "task_id": "task-001",
        "assigned_node": "node-abc",
        "status": "completed",
    }

    dht = make_dht(
        FakeResponse(
            FindValueReply(
                found=True,
                value=task_record,
            )
        )
    )

    result = asyncio.run(
        request_find_value(
            dht,
            200,
            "task_record:task-001",
        )
    )

    assert result == task_record
    assert result["task_id"] == "task-001"
    assert result["assigned_node"] == "node-abc"
    assert result["status"] == "completed"

