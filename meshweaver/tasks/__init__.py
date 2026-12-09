
"""Task serialization, execution and fault tolerance (member E).

Handles TASK_SUBMIT, TASK_RESULT and periodic HEARTBEAT messages.
When security is enabled, only registered senders with valid signatures
are accepted.
"""

import asyncio
import concurrent.futures
import time

from .executor import execute_task_async
from ..node import Module
from ..protocol import (
    MessageType,
    Heartbeat,
    TaskStatus,
    TaskResult,
)
from ..security import verify_task_signature


class Tasks(Module):
    name = "tasks"

    def __init__(self):
        super().__init__()
        self.task_states = {}
        self.completed_tasks = set()
        self.process_pool = None
        self.heartbeat_last_seen = {}
        self.heartbeat_sequences = {}
        self.trusted_public_keys = {}

    def register_trusted_key(self, sender_id: str, public_key):
        """Register a trusted public key for a task sender."""
        self.trusted_public_keys[sender_id] = public_key

    async def stop(self) -> None:
        """Stop task execution."""
        if self.process_pool is not None:
            self.process_pool.shutdown(
                wait=False,
                cancel_futures=True,
            )
        self.process_pool = None

    async def start(self) -> None:
        """Start task execution and heartbeat monitoring."""
        self.process_pool = concurrent.futures.ProcessPoolExecutor()
        self.spawn(
            self.heartbeat_monitor(),
            name="heartbeat-monitor",
        )

    async def _send_heartbeats(self, task_id: str, addr) -> None:
        """Send a heartbeat every two seconds while a task runs."""
        seq = 0

        while True:
            await asyncio.sleep(2)
            seq += 1

            heartbeat = Heartbeat(
                task_id=task_id,
                seq=seq,
                status=TaskStatus.RUNNING.value,
            )

            msg = self.node.message(
                MessageType.HEARTBEAT,
                heartbeat,
            )

            self.node.transport.send(addr, msg)

    def handlers(self):
        """Register message handlers."""
        return {
            MessageType.TASK_SUBMIT: self.on_task_submit,
            MessageType.HEARTBEAT: self.on_heartbeat,
        }

    async def on_heartbeat(self, msg, addr):
        """Process incoming heartbeat messages."""
        heartbeat = msg.parsed()
        task_id = heartbeat.task_id

        last_seq = self.heartbeat_sequences.get(task_id, 0)

        if heartbeat.seq > last_seq:
            self.heartbeat_sequences[task_id] = heartbeat.seq
            self.heartbeat_last_seen[task_id] = time.monotonic()
            self.task_states[task_id] = heartbeat.status

    async def heartbeat_monitor(self):
        """Mark tasks failed when heartbeats are missed."""
        while True:
            await asyncio.sleep(2)
            now = time.monotonic()

            for task_id, last_seen in list(
                self.heartbeat_last_seen.items()
            ):
                if now - last_seen >= 6:
                    self.task_states[task_id] = TaskStatus.FAILED.value

                    self.log.error(
                        f"Task {task_id} failed: "
                        "3 heartbeats missed"
                    )

                    self.heartbeat_last_seen.pop(task_id, None)

    async def on_task_submit(self, msg, addr):
        """Verify and execute a submitted task."""
        task = msg.parsed()

        security_enabled = getattr(
            self.node.config,
            "security_enabled",
            False,
        )

        # Verify signatures only when security is enabled.
        if security_enabled:
            public_key = self.trusted_public_keys.get(msg.sender_id)

            if public_key is None:
                result = TaskResult(
                    task_id=task.task_id,
                    status=TaskStatus.FAILED.value,
                    error="Untrusted sender",
                )
                return msg.reply(
                    MessageType.TASK_RESULT,
                    self.node.id_hex,
                    result,
                )

            if not task.signature or not verify_task_signature(
                task,
                task.signature,
                public_key,
                msg.sender_id,
            ):
                result = TaskResult(
                    task_id=task.task_id,
                    status=TaskStatus.FAILED.value,
                    error="Invalid or missing task signature",
                )
                return msg.reply(
                    MessageType.TASK_RESULT,
                    self.node.id_hex,
                    result,
                )

        # Execute the task.
        self.task_states[task.task_id] = TaskStatus.RUNNING.value
        self.node.busy = True

        heartbeat_coro = self._send_heartbeats(
            task.task_id,
            addr,
        )
        heartbeat_task = None

        try:
            heartbeat_task = self.spawn(
                heartbeat_coro,
                name=f"heartbeat-{task.task_id}",
            )

            result = await execute_task_async(
                task,
                self.process_pool,
            )

        except Exception as error:
            result = TaskResult(
                task_id=task.task_id,
                status=TaskStatus.FAILED.value,
                error=str(error),
            )

        finally:
            if heartbeat_task is not None:
                heartbeat_task.cancel()
            else:
                heartbeat_coro.close()

            self.node.busy = False

        self.task_states[task.task_id] = result.status

        if result.status == TaskStatus.DONE.value:
            self.completed_tasks.add(task.task_id)

        return msg.reply(
            MessageType.TASK_RESULT,
            self.node.id_hex,
            result,
        )
