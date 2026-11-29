
"""Task offer and acceptance handshake helpers."""

import inspect

from meshweaver.protocol import (
    Message,
    MessageType,
    TaskOffer,
    TaskOfferReply,
)


def create_task_offer(sender_id, task_id):
    """Create a task offer message."""

    offer = TaskOffer(
        task_id=task_id,
    )

    return Message.create(
        MessageType.TASK_OFFER,
        sender_id,
        offer,
    )


class TaskOfferHandler:
    """Handle incoming task offers and accept or reject them."""

    def __init__(self, node, is_busy):
        """
        Args:
            node: Local MeshWeaver node.
            is_busy: Function that returns True if the node is busy.
        """

        self.node = node
        self.is_busy = is_busy

    async def handle_offer(self, msg, addr):
        """Check node availability and reply to a task offer."""

        offer = msg.parsed()

        busy = self.is_busy()

        if inspect.isawaitable(busy):
            busy = await busy

        if busy:
            response = TaskOfferReply(
                task_id=offer.task_id,
                accepted=False,
                reason="Node is currently busy",
            )
        else:
            response = TaskOfferReply(
                task_id=offer.task_id,
                accepted=True,
                reason="Node is available",
            )

        return msg.reply(
            MessageType.TASK_OFFER_REPLY,
            self.node.id_hex,
            response,
        )
