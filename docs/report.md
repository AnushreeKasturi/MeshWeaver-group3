# MeshWeaver: Project Report

**Infotact Solutions internship, Group 3, Project 1 (5 Nov – 4 Dec 2026)**

> Each member writes the section for their own module (2–4 below). Keep to
> the same headings: what the module does, how it works, how it connects to
> the rest, how it was tested, and what you would improve.

## 1. Introduction

MeshWeaver is a pure-Python, serverless distributed task queue. There is no
central scheduler: every machine runs the same node program. Nodes find each
other through a Kademlia distributed hash table, share CPU and RAM load by
gossip, and send each task to the least-loaded peer. If the peer running a
task dies, the task is re-routed to another node and still finishes.

**Goals.** No single point of failure; nodes can join and leave at any time;
tasks go where there is spare capacity; a failed node does not lose work.

## 2. Architecture and integration (Member A: Sai Anushree Kasturi, Team Lead)

### 2.1 Design

Every node runs the same set of modules on one asyncio event loop:

| Module | Owner | Role |
|---|---|---|
| Protocol and dispatcher | A | One message format for the whole mesh; routes each message type to its handler |
| Node runtime, config, logging | A | Starts and stops modules in order; settings; structured event logs |
| Transport | B (placeholder by A) | UDP request/response matched by message ID |
| DHT | C | 160-bit node IDs, k-buckets, iterative lookup, seed and multicast bootstrap, dead-peer removal, task records |
| Gossip and routing | D | CPU/RAM load reports to the 3 nearest peers every 5 s; least-loaded routing; offer/accept handshake |
| Tasks | E | cloudpickle serialization and remote execution |
| Task path, CLI, dashboard | A | Connects all of the above into `submit`; `meshweaver` command; live dashboard |

See `docs/architecture.md` for the message table, the dispatcher rules and
the startup order.

### 2.2 The message protocol

Every message is a `Message(type, msg_id, sender_id, payload)` sent as JSON;
replies carry `reply_to` so a request can be awaited. Each message type has a
payload dataclass. Binary data (pickled tasks) is base64-encoded
automatically. The dispatcher never lets a bad message crash a node: malformed
input is dropped and handler errors become `ERROR` replies.

### 2.3 Node runtime

Modules implement a small `Module` interface (`handlers()`, `start()`,
`stop()`, `spawn()`). The runtime starts the transport, then each module in
order, registering its handlers first; on shutdown it stops modules in reverse
and cancels every background task they spawned. A `STATUS` request answered by
the runtime itself lets the launcher and dashboard inspect a node without
becoming its peer.

### 2.4 The task path

`node.submit(func, *args)`: serialize (E) → choose the least-loaded fresh peer
known to the DHT (D's router, C's addresses), skipping peers already running
one of this node's tasks → offer (D's handshake) → send `TASK_SUBMIT` → wait
for `TASK_RESULT` (E). If no result arrives within `task_timeout`, the task is
re-routed to the next best peer. Each task's state (pending, assigned,
re-routed, done, failed) is tracked and shown on the dashboard.

### 2.5 Tooling

- `scripts/launch_mesh.py` starts N nodes and shows the mesh forming.
- `meshweaver start | submit | dashboard`, installable with `pip install .`.
- A live `rich` dashboard: every node's peers, CPU, RAM and PID, and every
  task's state; killed nodes are shown DOWN.

### 2.6 Problems solved

- **Windows UDP:** after a few datagrams to a dead port, Windows stopped
  delivering packets to the socket, so a node went deaf exactly when a peer
  died. Fixed by disabling `SIO_UDP_CONNRESET` through Winsock.
- **Launcher counted as a peer:** querying nodes with `FIND_NODE` made the
  launcher a DHT peer that received gossip; fixed with the `STATUS` message.
- **Clients never heard any load:** gossip only reaches the 3 nearest peers,
  so a submit client pulls load reports from its peers' `STATUS`.
- **Bursts all went to one node:** loads refresh every 5 s, so concurrent
  submissions now skip peers already running one of their tasks.
- **Integration bugs between modules,** each passing its own unit tests: the
  DHT returned peers as dicts while gossip read attributes (gossip silently
  sent nothing), and seeds were pinged only once (a node starting a few ms
  before the seed stayed alone). Both were found by integration tests.

### 2.7 Testing

Unit tests for the protocol, config, logging, node runtime and CLI; integration
tests with real nodes for mesh formation (seed and multicast), gossip over DHT
peers, stale loads, the full task path, routing and the busy-peer handshake,
the dashboard, the `meshweaver` command against real processes, and a worker
process killed mid-task whose task is re-routed and completed.

## 3. Networking and security (Member B)

_No contributions were made to this module. `meshweaver/transport.py` (by A)
provides the UDP transport the system currently uses._

## 4. DHT and peer discovery (Member C: Marimganti Lakshmi Sahana)

_To be written by member C._

## 5. Gossip and task routing (Member D: PadmaSrivalli Bathula)

### 5.1 What the module does

The Gossip and task routing module shares CPU and RAM usage information between MeshWeaver nodes and helps identify the least-loaded peer for task execution. It allows nodes to make routing decisions based on the latest available system resource information.

### 5.2 How it works

**Gossip-based load sharing**

Each node collects its system load information, including CPU usage and available RAM. It creates a `LoadReport` containing the node ID, CPU usage, free RAM and timestamp.

The Gossip module periodically sends load reports to its three nearest neighbouring peers through the DHT. The default gossip interval is 5 seconds.

When a node receives a `GOSSIP_LOAD` message, it stores the information in `PeerLoadStore`. Peer records are maintained with timestamps, and stale records are removed after the configured timeout (15 seconds by default).

**Load-aware peer selection**

The router uses the stored peer load information to select a suitable peer for task execution.

The selection process follows these rules:

1. Ignore stale or invalid peer load records.
2. Select the peer with the lowest CPU usage.
3. If multiple peers have the same CPU usage, select the peer with the highest free RAM.
4. Return no eligible peer if all available records are stale or invalid.

The `select_best_peer()` function performs the selection, while `select_best_peer_from_store()` selects from the fresh peer records maintained by `PeerLoadStore`.

**Task offer and acceptance handshake**

Before assigning a task, the requesting node sends a `TASK_OFFER` message containing the task ID to the selected peer.

The receiving peer checks its availability:
- If available, it sends an acceptance reply.
- If busy, it rejects the offer with a reason.

This handshake helps prevent tasks from being assigned to unavailable peers.

### 5.3 How it connects to the rest of the system

The Gossip module uses the DHT module to discover connected peers and identify the nearest neighbours for load broadcasting.

The shared protocol defines the `GOSSIP_LOAD`, `TASK_OFFER` and reply message types. The node runtime and dispatcher deliver incoming messages to the appropriate Gossip handlers.

The router provides load-aware peer selection for the task submission flow, while the handshake checks peer availability before task assignment.

### 5.4 How it was tested

The Member D module was tested using unit tests for load collection, peer registration, peer load storage, gossip broadcasting, message handling, task handshake and routing.

The routing tests covered:
- Selecting the peer with the lowest CPU usage.
- Selecting the peer with the highest free RAM when CPU usage is equal.
- Ignoring stale peer records.
- Handling invalid CPU and RAM values.
- Handling empty peer lists and empty peer stores.
- Selecting peers from `PeerLoadStore`.
- Handling stale `PeerLoad` records.

The team lead also tested the Member D branch merged with `main` and confirmed that all tests passed.

### 5.5 What could be improved

Future improvements include testing load-aware routing under heavier concurrent task submissions, improving routing decisions with additional resource information, and further validating task reassignment when a selected peer becomes unavailable.

## 6. Task serialization and execution (Member E: Lakshmi Amudalapalli)

_To be written by member E._

## 7. Results

| Measurement | Result |
|---|---|
| 10-node mesh formation (seed) | ~2 s until every node knows all 9 others |
| 10-node mesh formation (multicast, no seeds) | ~2 s |
| Gossip delivery, 10 nodes | 30 load reports per round (10 × 3) |
| Dead peer removed from all peer tables | ~10 s (member C's Week 3 branch, before merge) |
| Worker killed mid-task | task re-routed and completed (attempts = 2) |
| Network traffic per node at rest | ~10 messages/s |

## 8. Limitations and future work

- TCP for tasks larger than one UDP datagram, and TLS with signed task
  requests (member B's module).
- Running tasks in a process pool with heartbeats, so a slow task does not
  block its node and a dead worker is detected in seconds rather than at
  `task_timeout` (member E's Week 2–3 work).
- Writing task records into the DHT so a task's state survives the failure
  of the node that submitted it (member C's task records are ready for this).

## 9. Conclusion

_To be written together after the Final Review._
