
"""Integration tests for Member C - DHT Week 3."""

import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from meshweaver.dht.node import DHT
from meshweaver.dht.rpc import request_ping
from meshweaver.dht.routing_table import RoutingTable
from meshweaver.protocol import MessageType, Ping


def make_dht(local_id, port):
    """Create a lightweight DHT instance for testing."""

    dht = DHT.__new__(DHT)

    dht.node = SimpleNamespace(
        id_hex=f"node_{local_id}",
        node_id=local_id,
        address=("127.0.0.1", port),
        config=SimpleNamespace(
            port=port,
            rpc_timeout=5,
            k=20,
        ),
    )

    dht.routing_table = RoutingTable(local_id)
    dht.peer_addresses = {}
    dht.data_store = {}
    dht.log = MagicMock()

    return dht


class TestDHTWeek3Integration(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.dht = make_dht(1000, 8000)

    # -----------------------------------------
    # PING TESTS
    # -----------------------------------------

    async def test_request_ping_success(self):
        peer_id = 1000 ^ (1 << 10)

        response = MagicMock()
        response.type = MessageType.PONG
        response.parsed.return_value = Ping(port=8001)

        self.dht.peer_addresses[peer_id] = (
            "127.0.0.1",
            8001,
        )

        self.dht.node.request = AsyncMock(
            return_value=response
        )

        result = await request_ping(self.dht, peer_id)

        self.assertTrue(result)

        # Confirm the local node advertises its actual address port.
        call_args = self.dht.node.request.call_args
        sent_payload = call_args.args[2]

        self.assertIsInstance(sent_payload, Ping)
        self.assertEqual(sent_payload.port, 8000)

    async def test_request_ping_failure(self):
        peer_id = 1000 ^ (1 << 10)

        self.dht.peer_addresses[peer_id] = (
            "127.0.0.1",
            8001,
        )

        self.dht.node.request = AsyncMock(
            side_effect=TimeoutError("Peer not responding")
        )

        result = await request_ping(self.dht, peer_id)

        self.assertFalse(result)

    # -----------------------------------------
    # DEAD PEER REMOVAL
    # -----------------------------------------

    async def test_dead_peer_removal(self):
        peer_id = 1000 ^ (1 << 10)

        self.dht.routing_table.add_peer(peer_id)

        self.dht.peer_addresses[peer_id] = (
            "127.0.0.1",
            8001,
        )

        result = self.dht.remove_peer(peer_id)

        self.assertTrue(result)

        self.assertNotIn(
            peer_id,
            self.dht.routing_table.get_all_peers(),
        )

        self.assertNotIn(
            peer_id,
            self.dht.peer_addresses,
        )

    # -----------------------------------------
    # TASK RECORD STORAGE
    # -----------------------------------------

    async def test_store_task_record(self):
        self.dht.store_value = AsyncMock(
            return_value=True
        )

        result = await self.dht.store_task_record(
            "TASK101",
            "NODE_A",
            "assigned",
        )

        self.assertTrue(result)

        self.dht.store_value.assert_awaited_once_with(
            "task_record:TASK101",
            {
                "task_id": "TASK101",
                "assigned_node": "NODE_A",
                "status": "assigned",
            },
        )

    async def test_get_task_record(self):
        expected_record = {
            "task_id": "TASK101",
            "assigned_node": "NODE_A",
            "status": "assigned",
        }

        self.dht.find_value = AsyncMock(
            return_value=expected_record
        )

        result = await self.dht.get_task_record("TASK101")

        self.assertEqual(result, expected_record)

        self.dht.find_value.assert_awaited_once_with(
            "task_record:TASK101"
        )

    async def test_update_task_status(self):
        existing_record = {
            "task_id": "TASK101",
            "assigned_node": "NODE_A",
            "status": "assigned",
        }

        self.dht.find_value = AsyncMock(
            return_value=existing_record
        )

        self.dht.store_value = AsyncMock(
            return_value=True
        )

        result = await self.dht.update_task_status(
            "TASK101",
            "running",
        )

        self.assertTrue(result)

        self.dht.store_value.assert_awaited_once_with(
            "task_record:TASK101",
            {
                "task_id": "TASK101",
                "assigned_node": "NODE_A",
                "status": "running",
            },
        )

    async def test_update_missing_task(self):
        self.dht.find_value = AsyncMock(
            return_value=None
        )

        result = await self.dht.update_task_status(
            "UNKNOWN",
            "running",
        )

        self.assertFalse(result)

    # -----------------------------------------
    # TWO-NODE TASK RECORD REPLICATION
    # -----------------------------------------

    async def test_task_record_replication_to_second_node(self):
        node_a = make_dht(1000, 8000)
        node_b = make_dht(2000, 8001)

        task_record = {
            "task_id": "TASK202",
            "assigned_node": "NODE_A",
            "status": "assigned",
        }

        # Node A knows Node B.
        node_a.peer_addresses[2000] = (
            "127.0.0.1",
            8001,
        )

        # Simulate lookup finding Node B.
        node_a.find_node = AsyncMock(
            return_value=[2000]
        )

        # Simulate a successful STORE RPC from A to B.
        async def fake_request_store(
            dht,
            peer_id,
            key,
            value,
        ):
            node_b.data_store[key] = value
            return True

        with patch(
            "meshweaver.dht.node.request_store",
            new=fake_request_store,
        ):
            result = await node_a.store_task_record(
                "TASK202",
                "NODE_A",
                "assigned",
            )

        self.assertTrue(result)

        # Confirm Node B received the replicated record.
        self.assertIn(
            "task_record:TASK202",
            node_b.data_store,
        )

        self.assertEqual(
            node_b.data_store["task_record:TASK202"],
            task_record,
        )

        # Simulate Node A becoming unavailable.
        node_a.data_store.clear()

        # Retrieve the record using Node B's DHT method.
        recovered_record = await node_b.get_task_record(
            "TASK202"
        )

        self.assertEqual(
            recovered_record,
            task_record,
        )


if __name__ == "__main__":
    unittest.main()
