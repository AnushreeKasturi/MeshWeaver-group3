
import pytest

from meshweaver.dht.routing_table import RoutingTable
from meshweaver.dht.node_id import get_bucket_index


# -------------------------------------------------
# BASIC ROUTING TABLE TESTS
# -------------------------------------------------

def test_routing_table_creation():
    table = RoutingTable(100)
    assert len(table.buckets) == 160


def test_add_peer():
    table = RoutingTable(100)

    assert table.add_peer(200) is True
    assert 200 in table.get_all_peers()


def test_add_multiple_peers():
    table = RoutingTable(100)

    table.add_peer(200)
    table.add_peer(300)
    table.add_peer(400)

    assert table.get_peer_count() == 3


def test_ignore_local_node():
    table = RoutingTable(100)

    assert table.add_peer(100) is False
    assert table.get_all_peers() == []


def test_get_peer_count():
    table = RoutingTable(100)

    table.add_peer(200)
    table.add_peer(300)

    assert table.get_peer_count() == 2


def test_remove_peer():
    table = RoutingTable(100)

    table.add_peer(200)

    assert table.remove_peer(200) is True
    assert 200 not in table.get_all_peers()


def test_remove_missing_peer():
    table = RoutingTable(100)

    assert table.remove_peer(200) is False


def test_get_bucket():
    table = RoutingTable(100)

    assert table.get_bucket(0) is not None


def test_invalid_bucket():
    table = RoutingTable(100)

    with pytest.raises(IndexError):
        table.get_bucket(160)


def test_duplicate_peer():
    table = RoutingTable(100)

    table.add_peer(200)
    table.add_peer(200)

    assert table.get_peer_count() == 1


# -------------------------------------------------
# WEEK 3: DEAD PEER REMOVAL TESTS
# -------------------------------------------------

def test_remove_dead_peer():
    table = RoutingTable(100)

    table.add_peer(200)
    table.add_peer(300)

    # Remove an unresponsive peer.
    assert table.remove_peer(200) is True

    assert 200 not in table.get_all_peers()
    assert 300 in table.get_all_peers()


def test_peer_count_after_removal():
    table = RoutingTable(100)

    table.add_peer(200)
    table.add_peer(300)
    table.add_peer(400)

    table.remove_peer(300)

    assert table.get_peer_count() == 2


def test_remove_peer_does_not_remove_other_peers():
    table = RoutingTable(100)

    table.add_peer(200)
    table.add_peer(300)

    table.remove_peer(200)

    assert table.get_all_peers() == [300]


# -------------------------------------------------
# WEEK 3: BUCKET REFRESH TESTS
# -------------------------------------------------

def test_get_idle_buckets(monkeypatch):
    table = RoutingTable(100)

    # Add peers to buckets 2 and 10.
    table.add_peer(100 ^ (1 << 2))
    table.add_peer(100 ^ (1 << 10))

    # Simulate buckets 2 and 10 being idle.
    for index, bucket in enumerate(table.buckets):
        monkeypatch.setattr(
            bucket,
            "is_idle",
            lambda idle_seconds, i=index: i in [2, 10],
        )

    idle_buckets = table.get_idle_buckets(60)

    assert idle_buckets == [2, 10]


def test_get_idle_buckets_when_none_are_idle(monkeypatch):
    table = RoutingTable(100)

    for bucket in table.buckets:
        monkeypatch.setattr(
            bucket,
            "is_idle",
            lambda idle_seconds: False,
        )

    assert table.get_idle_buckets(60) == []


def test_mark_bucket_refreshed():
    table = RoutingTable(100)

    bucket = table.get_bucket(5)

    table.mark_bucket_refreshed(5)

    # A freshly refreshed bucket should not be idle
    # for a long idle-time threshold.
    assert bucket.is_idle(3600) is False


def test_mark_invalid_bucket_refreshed():
    table = RoutingTable(100)

    with pytest.raises(IndexError):
        table.mark_bucket_refreshed(160)


# -------------------------------------------------
# WEEK 3: BUCKET INDEX TESTS
# -------------------------------------------------

def test_get_bucket_index_for_peer():
    index = get_bucket_index(100, 200)

    assert index >= 0
    assert index < 160


def test_get_bucket_index_for_local_node():
    assert get_bucket_index(100, 100) == -1
