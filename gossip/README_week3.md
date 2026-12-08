

## 1. Overview
In Week 3, the main focus is selecting suitable peer nodes based on their system load and implementing a task offer and acceptance mechanism between nodes.
The goal is to distribute tasks to available nodes while avoiding overloaded or unavailable peers.

## 2. Week 3 Objectives

- Select the peer with the lowest CPU usage for task execution.
- Use available RAM as a tie-breaker when multiple peers have the same CPU usage.
- Ignore stale or outdated peer load information.
- Create task offers and send them to selected peers.
- Handle task acceptance and rejection.
- Allow busy nodes to reject incoming task offers.

## 3. Files Implemented

### 3.1 handshake.py

This file manages communication between nodes during task allocation.

**Main responsibilities:**

- Create task offers.
- Handle incoming task offers.
- Check whether a node is busy or available.
- Accept task offers when the node is available.
- Reject task offers when the node is busy.

**Important functions and components:**

- `create_task_offer()` – Creates a task offer.
- `TaskOfferHandler` – Handles incoming task offers.
- `handle_offer()` – Processes an incoming offer and determines whether it can be accepted.
- `is_busy()` – Checks the node's availability, including synchronous and asynchronous checks.

### 3.2 router.py

This file is responsible for selecting a suitable peer for task execution based on the load information received through the Gossip mechanism.

**Main responsibilities:**

- Examine the load information of available peers.
- Select the peer with the lowest CPU usage.
- Use free RAM to break CPU usage ties.
- Ignore stale load information.
- Help direct tasks towards suitable peers.

## 4. Task Scheduling Workflow

1. A node collects and receives peer load information.
2. The router examines the available peer information.
3. Stale peer information is ignored.
4. The peer with the lowest CPU usage is selected.
5. If CPU usage is equal, available RAM is used as the tie-breaker.
6. A task offer is created and sent to the selected peer.
7. The receiving node checks whether it is busy.
8. If available, the node accepts the task offer.
9. If busy, the node rejects the task offer.

## 5. Task Offer and Acceptance

The task offer mechanism helps nodes coordinate task distribution.

- **Offer:** A node proposes a task to another peer.
- **Accept:** The receiving peer accepts the task when it is available.
- **Reject:** The receiving peer rejects the task when it is busy.

This mechanism helps prevent tasks from being assigned to nodes that cannot currently handle them.

## 6. Expected Benefits

- Better task distribution across peer nodes.
- Reduced load on heavily utilized nodes.
- Improved resource utilization.
- Avoidance of decisions based on outdated load information.
- Reliable task coordination through offer and acceptance handling.

In Week 3, Member D focuses on load-aware peer selection and task coordination in MeshWeaver. The router uses CPU and RAM information to identify suitable peers, while the handshake module manages task offers, acceptance, and rejection.

These features support efficient and balanced task distribution across the MeshWeaver network.
