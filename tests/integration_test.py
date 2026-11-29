"""Integration tests for Member C - DHT Week 3."""

import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from meshweaver.dht.node import DHT
from meshweaver.dht.rpc import request_ping
from meshweaver.dht.routing_table import RoutingTable
from meshweaver.protocol import MessageType, Ping


class TestDHTWeek3Integration(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.dht = DHT.__new__(DHT)

        self.dht.node = SimpleNamespace(
            id_hex="local_node",
            node_id=1000,
            config=SimpleNamespace(
                port=8000,
                rpc_timeout=5,
            ),
        )

        self.dht.routing_table = RoutingTable(1000)
        self.dht.peer_addresses = {}
        self.dht.data_store = {}
        self.dht.log = MagicMock()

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

    async def test_dead_peer_removal(self):
        peer_id = 1000 ^ (1 << 10)

        self.dht.routing_table.add_peer(peer_id)

        self.dht.peer_addresses[peer_id] = (
            "127.0.0.1",
            8001,
        )

        self.dht.remove_peer(peer_id)

        self.assertNotIn(
            peer_id,
            self.dht.routing_table.get_all_peers(),
        )

        self.assertNotIn(
            peer_id,
            self.dht.peer_addresses,
        )

    async def test_store_task_record(self):
        self.dht.store_value = AsyncMock(
            return_value=True
        )

        result = await DHT.store_task_record(
            self.dht,
            "TASK101",
            "NODE_A",
            "assigned",
        )

        self.assertTrue(result)

        self.dht.store_value.assert_awaited_once_with(
            "task:TASK101",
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

        result = await DHT.get_task_record(
            self.dht,
            "TASK101",
        )

        self.assertEqual(result, expected_record)

        self.dht.find_value.assert_awaited_once_with(
            "task:TASK101"
        )

    async def test_update_task_record(self):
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

        result = await DHT.update_task_record(
            self.dht,
            "TASK101",
            "running",
        )

        self.assertTrue(result)

        self.dht.store_value.assert_awaited_once_with(
            "task:TASK101",
            {
                "task_id": "TASK101",
                "assigned_node": "NODE_A",
                "status": "running",
            },
        )


if __name__ == "__main__":
    unittest.main()
