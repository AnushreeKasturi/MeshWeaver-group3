# Review demos

Everything runs on one laptop. Open four terminals in the repository folder
with the virtual environment active (`pip install .` once beforehand).
`python -m meshweaver` can replace `meshweaver` if the package is not installed.

## Mid Review (Weeks 1–2)

**1. The mesh forms (A, C).**

```bash
python scripts/launch_mesh.py
```

The table fills in until `Mesh formed in 2.0s: every node knows all 9 others.`
Leave it running. Point out the `peers` column (from member C's DHT) and the
`loads` column (fresh gossip reports from member D).

To show discovery without any seed address:

```bash
python scripts/launch_mesh.py --multicast --base-port 9100
```

**2. Live load tables on every node (D).**

```bash
meshweaver dashboard --seed 127.0.0.1:9000
```

Every node shows CPU % and free RAM, taken from gossip load reports.

**3. A maths task running remotely (E).**

```bash
meshweaver submit --seed 127.0.0.1:9000 meshweaver.examples:estimate_pi 500000
meshweaver submit --seed 127.0.0.1:9000 meshweaver.examples:gradient_descent target=3.0
```

The output names the node that ran it, e.g.
`estimate_pi -> 3.14 (ran on node-6, 0.4s)`.

## Final Review (Weeks 3–4)

**1. Start the mesh and the dashboard.**

```bash
python scripts/launch_mesh.py                       # terminal 1
meshweaver dashboard --seed 127.0.0.1:9000          # terminal 2
```

**2. Submit a burst of slow tasks** that stays visible on the dashboard:

```bash
meshweaver submit --seed 127.0.0.1:9000 --keep --parallel --repeat 6 meshweaver.examples:slow_square 7 seconds=8
```

The tasks spread over six different nodes (state `assigned`).

**3. Kill a worker while it is running a task.** Read a worker's PID from
the dashboard (a node named in the `worker` column of an `assigned` task):

```bash
taskkill /F /PID <pid>        # Windows
kill -9 <pid>                 # Linux / macOS
```

On the dashboard:

- the node turns **DOWN** within about 3 seconds;
- its task shows `re-routed`, then `assigned` to another worker, then `done`
  with `attempts = 2`, after `task_timeout` (60 s by default; start the
  submit with `--timeout 15` for a quicker demo);
- once member C's Week 3 branch is merged, her DHT removes the dead node
  from every peer table within about 10 seconds (the `peers` column drops by one).

**4. A failing task is reported, not re-routed.**

```bash
meshweaver submit --seed 127.0.0.1:9000 meshweaver.examples:fail
```

**5. Tests.** `python -m pytest` runs the unit and integration tests,
including `tests/integration/test_task_path.py::test_worker_killed_mid_task_and_task_is_rerouted`,
which kills a worker process mid-task automatically.

## Talking points for the viva (A)

- **Architecture:** five modules behind one message format (`protocol.py`);
  the dispatcher sends each message type to its module's handler.
- **One event loop:** the runtime starts every module on one asyncio loop;
  long-running work is a background task the runtime cancels on shutdown.
- **A task's journey:** serialize (E) → choose the least-loaded fresh peer
  (D's router over gossip loads, C's DHT for addresses) → offer (D) → send
  (transport) → run (E) → result; re-route if the worker stops answering.
- **Why STATUS is separate:** the launcher and dashboard ask nodes for status
  without becoming DHT peers or receiving gossip.
