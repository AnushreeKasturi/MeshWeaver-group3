
"""Kademlia routing table for managing known peers.

The routing table contains 160 K-Buckets for a 160-bit node ID space.
Each bucket stores peers grouped by XOR distance from the local node.
"""

from .bucket import KBucket
from .node_id import get_bucket_index

ID_BITS = 160


class RoutingTable:
    """Maintain peer information using Kademlia distance buckets."""

    def __init__(self, local_node_id):
        """Initialize the routing table for the local node.

        Args:
            local_node_id (int): The local node's 160-bit ID.
        """
        self.local_node_id = local_node_id

        # One K-Bucket for each possible XOR distance range.
        self.buckets = [
            KBucket() for _ in range(ID_BITS)
        ]

    def add_peer(self, peer_id):
        """Add a peer to the appropriate bucket.

        The local node is never added to its own routing table.

        Args:
            peer_id (int): The peer's 160-bit node ID.

        Returns:
            bool: True if the peer was added or already existed.
                  False if the peer is the local node or the bucket
                  is full and requires a replacement decision.
        """
        if peer_id == self.local_node_id:
            return False

        index = get_bucket_index(
            self.local_node_id,
            peer_id
        )

        if index == -1:
            return False

        result = self.buckets[index].add_peer(peer_id)

        # None means added or already present.
        # A peer ID means the bucket is full.
        return result is None

    def remove_peer(self, peer_id):
        """Remove a peer from the routing table.

        Args:
            peer_id (int): The peer's node ID.

        Returns:
            bool: True if the peer was removed, otherwise False.
        """
        index = get_bucket_index(
            self.local_node_id,
            peer_id
        )

        if index == -1:
            return False

        bucket = self.buckets[index]

        if peer_id not in bucket.get_peers():
            return False

        bucket.remove_peer(peer_id)
        return True

    def get_bucket(self, index):
        """Return the K-Bucket at the specified index.

        Args:
            index (int): Bucket index between 0 and 159.

        Returns:
            KBucket: The bucket at the specified index.

        Raises:
            IndexError: If the bucket index is invalid.
        """
        if not 0 <= index < ID_BITS:
            raise IndexError("Invalid bucket index")

        return self.buckets[index]

    def get_all_peers(self):
        """Return all peer IDs stored in the routing table.

        Returns:
            list: A list of peer IDs from all buckets.
        """
        peers = []

        for bucket in self.buckets:
            peers.extend(bucket.get_peers())

        return peers

    def get_peer_count(self):
        """Return the total number of peers in the routing table."""
        return len(self.get_all_peers())

    def get_idle_buckets(self, idle_seconds):
        """Return indexes of buckets that need refreshing.

        A bucket is considered idle if it has not been refreshed
        for at least the specified number of seconds.

        Args:
            idle_seconds (float): Minimum idle duration.

        Returns:
            list: Indexes of idle buckets.
        """
        return [
            index
            for index, bucket in enumerate(self.buckets)
            if bucket.is_idle(idle_seconds)
        ]

    def mark_bucket_refreshed(self, index):
        """Mark a bucket as recently refreshed.

        Args:
            index (int): Bucket index to update.
        """
        self.get_bucket(index).mark_refreshed()

    def get_bucket_index(self, peer_id):
        """Return the bucket index corresponding to a peer ID.

        Args:
            peer_id (int): The peer's 160-bit node ID.

        Returns:
            int: Bucket index, or -1 if the peer ID is identical
                 to the local node ID.
        """
        return get_bucket_index(
            self.local_node_id,
            peer_id
        )
