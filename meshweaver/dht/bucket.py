
"""Kademlia K-Bucket with peer activity and refresh tracking.

Each K-Bucket stores up to K peer IDs in insertion/activity order.
Peer activity timestamps are maintained to track when peers were
last seen. Bucket refresh timestamps are used to identify idle
buckets that need refreshing.
"""

import time
from collections import OrderedDict

K = 20


class KBucket:
    """Store and manage a limited collection of Kademlia peers."""

    def __init__(self):
        """Initialize an empty bucket and its refresh timestamp."""
        # Peer ID -> last-seen monotonic timestamp
        self.peers = OrderedDict()

        # Last time this bucket was refreshed
        self.last_refreshed = time.monotonic()

    def add_peer(self, peer_id):
        """Add or update a peer.

        If the peer already exists, update its timestamp and move it
        to the newest position.

        If the bucket has space, add the peer.

        If the bucket is full, return the oldest peer ID so the caller
        can decide whether to replace it.

        Returns:
            None: If the peer was updated or successfully added.
            str: The oldest peer ID if the bucket is full.
        """
        now = time.monotonic()

        if peer_id in self.peers:
            self.peers[peer_id] = now
            self.peers.move_to_end(peer_id)
            return None

        if len(self.peers) < K:
            self.peers[peer_id] = now
            return None

        return next(iter(self.peers))

    def remove_peer(self, peer_id):
        """Remove a peer from the bucket if it exists."""
        self.peers.pop(peer_id, None)

    def get_peers(self):
        """Return the peer IDs currently stored in the bucket."""
        return list(self.peers.keys())

    def get_last_seen(self, peer_id):
        """Return the last-seen timestamp for a peer.

        Returns:
            float: Timestamp if peer exists.
            None: If peer is not present.
        """
        return self.peers.get(peer_id)

    def mark_refreshed(self):
        """Record the current time as the bucket's last refresh."""
        self.last_refreshed = time.monotonic()

    def is_idle(self, idle_seconds):
        """Check whether the bucket has been idle long enough.

        Args:
            idle_seconds (float): Minimum idle duration in seconds.

        Returns:
            bool: True if the bucket should be refreshed.
        """
        return (
            time.monotonic() - self.last_refreshed
            >= idle_seconds
        )

    def size(self):
        """Return the number of peers currently in the bucket."""
        return len(self.peers)
