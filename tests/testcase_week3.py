"""Unit and integration tests for Member C - DHT Week 3."""

import asyncio
from types import SimpleNamespace
from unittest.mock import MagicMock

from meshweaver.dht import bootstrap as bootstrap_module
from meshweaver.dht.node import DHT
from meshweaver.dht.routing_table import RoutingTable
from meshweaver.protocol import node_id_to_hex


def make_dht():
    """Create a lightweight DHT instance for testing."""

    dht = DHT()

    dht.node = SimpleNamespace(
        node_id=100,
        id_hex=node_id_to_hex(100),
        address=("127.0.0.1", 9000),
        config=SimpleNamespace(
            seeds=[("127.0.0.1", 9001)],
            port=9000,
            rpc_timeout=2.0,
            peer_refresh_interval=2.0,
            peer_max_misses=3,
            multicast_enabled=False,
            multicast_group="239.255.42.99",
            multicast_port=10099,
            multicast_interval=0.2,
            k=20,
        ),
        request=None,
    )

    dht.routing_table = RoutingTable(100)

    dht.log = MagicMock()

    return dht


# ---------------------------------------------------------
# BOOTSTRAP TESTS
# ---------------------------------------------------------

def test_bootstrap_connects_to_seed(monkeypatch):
    """Bootstrap should connect to an available seed."""

    dht = make_dht()

    async def fake_request(*args, **kwargs):
        return SimpleNamespace(
            sender_id=node_id_to_hex(200)
        )

    dht.node.request = fake_request

    async def fake_lookup(dht_instance, target_id):
        return []

    monkeypatch.setattr(
        bootstrap_module,
        "iterative_find_node",
        fake_lookup,
    )

    asyncio.run(bootstrap_module.bootstrap(dht))

    assert 200 in dht.routing_table.get_all_peers()
    assert dht.peer_addresses[200] == ("127.0.0.1", 9001)


def test_bootstrap_handles_seed_failure(monkeypatch):
    """Bootstrap should handle an unavailable seed."""

    dht = make_dht()

    async def fake_request(*args, **kwargs):
        raise TimeoutError("Seed unavailable")

    dht.node.request = fake_request

    async def fake_lookup(dht_instance, target_id):
        return []

    monkeypatch.setattr(
        bootstrap_module,
        "iterative_find_node",
        fake_lookup,
    )

    asyncio.run(bootstrap_module.bootstrap(dht))

    assert dht.routing_table.get_peer_count() == 0


def test_bootstrap_uses_configured_seed():
    """Bootstrap should use the configured seed address."""

    dht = make_dht()

    assert dht.node.config.seeds == [
        ("127.0.0.1", 9001)
    ]


# ---------------------------------------------------------
# WEEK 3: REFRESH LOOP TESTS
# ---------------------------------------------------------

def test_refresh_loop_uses_configured_interval(monkeypatch):
    """Refresh loop must use the configured refresh interval."""

    dht = make_dht()
    calls = []

    async def fake_sleep(interval):
        calls.append(interval)
        raise asyncio.CancelledError

    monkeypatch.setattr(
        bootstrap_module.asyncio,
        "sleep",
        fake_sleep,
    )

    try:
        asyncio.run(bootstrap_module.refresh_loop(dht))
    except asyncio.CancelledError:
        pass

    assert calls == [2.0]


def test_dead_peer_removed_after_three_failed_pings(monkeypatch):
    """A peer should be removed after three consecutive PING failures."""

    dht = make_dht()
    dht.node.config.seeds = []

    peer_id = 200

    dht.peer_addresses[peer_id] = (
        "127.0.0.1",
        9001,
    )
    dht.routing_table.add_peer(peer_id)

    async def fake_request_ping(dht_instance, target_peer):
        return False

    monkeypatch.setattr(
        bootstrap_module,
        "request_ping",
        fake_request_ping,
    )

    sleep_calls = 0

    async def fake_sleep(interval):
        nonlocal sleep_calls

        assert interval == 2.0
        sleep_calls += 1

        if sleep_calls > 3:
            raise asyncio.CancelledError

    monkeypatch.setattr(
        bootstrap_module.asyncio,
        "sleep",
        fake_sleep,
    )

    try:
        asyncio.run(bootstrap_module.liveness_loop(dht))
    except asyncio.CancelledError:
        pass

    assert peer_id not in dht.routing_table.get_all_peers()
    assert peer_id not in dht.peer_addresses


def test_peer_leave_event_logged_after_removal(monkeypatch):
    """Removing an unresponsive peer should log peer.leave."""

    dht = make_dht()
    dht.node.config.seeds = []

    peer_id = 200

    dht.peer_addresses[peer_id] = (
        "127.0.0.1",
        9001,
    )
    dht.routing_table.add_peer(peer_id)

    async def fake_request_ping(dht_instance, target_peer):
        return False

    monkeypatch.setattr(
        bootstrap_module,
        "request_ping",
        fake_request_ping,
    )

    sleep_calls = 0

    async def fake_sleep(interval):
        nonlocal sleep_calls

        sleep_calls += 1

        if sleep_calls > 3:
            raise asyncio.CancelledError

    monkeypatch.setattr(
        bootstrap_module.asyncio,
        "sleep",
        fake_sleep,
    )

    try:
        asyncio.run(bootstrap_module.liveness_loop(dht))
    except asyncio.CancelledError:
        pass

    dht.log.event.assert_called_once_with(
        "peer.leave",
        peer=peer_id,
        reason="no reply",
    )


def test_peer_failure_counter_resets_after_success(monkeypatch):
    """A successful PING should reset the consecutive failure counter."""

    dht = make_dht()
    dht.node.config.seeds = []

    peer_id = 200

    dht.peer_addresses[peer_id] = (
        "127.0.0.1",
        9001,
    )
    dht.routing_table.add_peer(peer_id)

    ping_results = iter([
        False,
        True,
        False,
        False,
    ])

    async def fake_request_ping(dht_instance, target_peer):
        return next(ping_results)

    monkeypatch.setattr(
        bootstrap_module,
        "request_ping",
        fake_request_ping,
    )

    sleep_calls = 0

    async def fake_sleep(interval):
        nonlocal sleep_calls

        assert interval == 2.0
        sleep_calls += 1

        if sleep_calls > 4:
            raise asyncio.CancelledError

    monkeypatch.setattr(
        bootstrap_module.asyncio,
        "sleep",
        fake_sleep,
    )

    try:
        asyncio.run(bootstrap_module.liveness_loop(dht))
    except asyncio.CancelledError:
        pass

    # Only two consecutive failures occurred after the successful PING.
    assert peer_id in dht.routing_table.get_all_peers()
    assert peer_id in dht.peer_addresses


def test_refresh_loop_refreshes_idle_bucket(monkeypatch):
    """Refresh loop should look up a random ID in an idle bucket."""

    dht = make_dht()
    dht.node.config.seeds = []

    lookup_targets = []

    async def fake_lookup(dht_instance, target_id):
        lookup_targets.append(target_id)
        return []

    monkeypatch.setattr(
        bootstrap_module,
        "iterative_find_node",
        fake_lookup,
    )

    # Add a peer to bucket 3 so it is not empty.
    bucket_index = 3
    peer_id = dht.node.node_id ^ (1 << bucket_index)
    dht.routing_table.add_peer(peer_id)

    bucket = dht.routing_table.get_bucket(bucket_index)
    previous_refresh_time = bucket.last_refreshed

    # Make only bucket 3 idle.
    for index, current_bucket in enumerate(dht.routing_table.buckets):
        current_bucket.is_idle = (
            lambda idle_seconds, i=index: i == bucket_index
        )

    sleep_calls = 0

    async def fake_sleep(interval):
        nonlocal sleep_calls

        assert interval == 2.0
        sleep_calls += 1

        if sleep_calls > 1:
            raise asyncio.CancelledError

    monkeypatch.setattr(
        bootstrap_module.asyncio,
        "sleep",
        fake_sleep,
    )

    try:
        asyncio.run(bootstrap_module.refresh_loop(dht))
    except asyncio.CancelledError:
        pass

    assert len(lookup_targets) == 1

    # Bucket 3 has XOR distances from 8 through 15.
    distance = dht.node.node_id ^ lookup_targets[0]

    assert 8 <= distance <= 15

    # The bucket should be marked refreshed after the lookup.
    assert bucket.last_refreshed >= previous_refresh_time


# ---------------------------------------------------------
# PEER LIST TEST
# ---------------------------------------------------------

def test_peer_list_returns_peer_objects():
    """Peer list must expose node_id and address as object attributes."""

    dht = DHT()

    dht.peer_addresses[200] = ("127.0.0.1", 9001)

    peers = dht.peer_list()

    assert len(peers) == 1

    peer = peers[0]

    assert peer.node_id == node_id_to_hex(200)
    assert peer.address == ("127.0.0.1", 9001)


# ---------------------------------------------------------
# LATE SEED RETRY TEST
# ---------------------------------------------------------

def test_refresh_loop_retries_seed_when_seed_starts_late(monkeypatch):
    """A node should discover its seed when the seed starts later."""

    dht = make_dht()
    seed_ready = False

    async def fake_request(*args, **kwargs):
        if not seed_ready:
            raise ConnectionError("Seed is not running yet")

        return SimpleNamespace(
            sender_id=node_id_to_hex(200)
        )

    dht.node.request = fake_request

    async def fake_lookup(dht_instance, target_id):
        return []

    monkeypatch.setattr(
        bootstrap_module,
        "iterative_find_node",
        fake_lookup,
    )

    async def run_test():
        nonlocal seed_ready

        # First, bootstrap while the seed is offline.
        await bootstrap_module.bootstrap(dht)

        assert dht.routing_table.get_peer_count() == 0

        # The seed starts after the initial bootstrap attempt.
        seed_ready = True

        sleep_calls = 0

        async def fake_sleep(interval):
            nonlocal sleep_calls

            assert interval == 2.0
            sleep_calls += 1

            if sleep_calls > 1:
                raise asyncio.CancelledError

        monkeypatch.setattr(
            bootstrap_module.asyncio,
            "sleep",
            fake_sleep,
        )

        try:
            await bootstrap_module.refresh_loop(dht)
        except asyncio.CancelledError:
            pass

        assert 200 in dht.routing_table.get_all_peers()
        assert dht.peer_addresses[200] == ("127.0.0.1", 9001)

    asyncio.run(run_test())
