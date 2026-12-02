
"""Week 3 unit tests for task handshake."""

import unittest
from unittest.mock import MagicMock, patch
from types import SimpleNamespace

from gossip.handshake import (
    create_task_offer,
    TaskOfferHandler,
)

from meshweaver.protocol import (
    MessageType,
    TaskOffer,
    TaskOfferReply,
)


class TestTaskOffer(unittest.TestCase):

    @patch("gossip.handshake.Message.create")
    def test_create_task_offer(self, mock_create):
        mock_create.return_value = "offer_message"

        result = create_task_offer(
            "NODE_A",
            "TASK101",
        )

        self.assertEqual(result, "offer_message")

        args = mock_create.call_args.args

        self.assertEqual(args[0], MessageType.TASK_OFFER)
        self.assertEqual(args[1], "NODE_A")
        self.assertIsInstance(args[2], TaskOffer)
        self.assertEqual(args[2].task_id, "TASK101")


class TestTaskOfferHandler(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.node = SimpleNamespace(
            id_hex="NODE_B"
        )

        self.message = MagicMock()
        self.message.parsed.return_value = TaskOffer(
            task_id="TASK101"
        )

    async def test_accept_task_when_node_available(self):
        handler = TaskOfferHandler(
            self.node,
            is_busy=lambda: False,
        )

        await handler.handle_offer(
            self.message,
            ("127.0.0.1", 8000),
        )

        self.message.reply.assert_called_once()

        args = self.message.reply.call_args.args

        self.assertEqual(
            args[0],
            MessageType.TASK_OFFER_REPLY,
        )

        reply = args[2]

        self.assertIsInstance(reply, TaskOfferReply)
        self.assertEqual(reply.task_id, "TASK101")
        self.assertTrue(reply.accepted)
        self.assertEqual(reply.reason, "Node is available")

    async def test_reject_task_when_node_busy(self):
        handler = TaskOfferHandler(
            self.node,
            is_busy=lambda: True,
        )

        await handler.handle_offer(
            self.message,
            ("127.0.0.1", 8000),
        )

        reply = self.message.reply.call_args.args[2]

        self.assertIsInstance(reply, TaskOfferReply)
        self.assertFalse(reply.accepted)
        self.assertEqual(reply.task_id, "TASK101")
        self.assertEqual(
            reply.reason,
            "Node is currently busy",
        )

    async def test_async_busy_check(self):

        async def check_busy():
            return True

        handler = TaskOfferHandler(
            self.node,
            is_busy=check_busy,
        )

        await handler.handle_offer(
            self.message,
            ("127.0.0.1", 8000),
        )

        reply = self.message.reply.call_args.args[2]

        self.assertFalse(reply.accepted)

    async def test_async_available_check(self):

        async def check_busy():
            return False

        handler = TaskOfferHandler(
            self.node,
            is_busy=check_busy,
        )

        await handler.handle_offer(
            self.message,
            ("127.0.0.1", 8000),
        )

        reply = self.message.reply.call_args.args[2]

        self.assertTrue(reply.accepted)


if __name__ == "__main__":
    unittest.main()
