
"""Task serialization, execution and fault tolerance (member E)."""

import asyncio
import concurrent.futures
import time

from .executor import execute_task_async
from ..node import Module
from ..protocol import MessageType, Heartbeat, TaskStatus, Message, TaskResult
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
        if self.process_pool is not None:
            self.process_pool.shutdown(wait=False, cancel_futures=True)
        self.process_pool = None

    async def start(self) -> None:
        self.process_pool = concurrent.futures.ProcessPoolExecutor()
        self.spawn(
            self.heartbeat_monitor(),
            name="heartbeat-monitor"
        )

    async def _send_heartbeats(self, task_id: str, addr) -> None:
        seq = 0

        while True:
            await asyncio.sleep(2)
            seq += 1

            heartbeat = Heartbeat(
                task_id=task_id,
                seq=seq,
                status=TaskStatus.RUNNING.value
            )

            msg = Message.create(
                MessageType.HEARTBEAT,
                self.node.id_hex,
                heartbeat
            )


            self.node.transport.send(addr, msg)

    def handlers(self):
        return {
            MessageType.TASK_SUBMIT: self.on_task_submit,
            MessageType.HEARTBEAT: self.on_heartbeat,
        }

    async def on_heartbeat(self, msg, addr):
        heartbeat = msg.parsed()
        task_id = heartbeat.task_id

        last_seq = self.heartbeat_sequences.get(task_id, 0)

        if heartbeat.seq > last_seq:
            self.heartbeat_sequences[task_id] = heartbeat.seq
            self.heartbeat_last_seen[task_id] = time.monotonic()
            self.task_states[task_id] = heartbeat.status

    async def heartbeat_monitor(self):
        while True:
            await asyncio.sleep(2)

            now = time.monotonic()

            for task_id, last_seen in list(self.heartbeat_last_seen.items()):
                if now - last_seen >= 6:
                    self.task_states[task_id] = TaskStatus.FAILED.value
                    print(f"Task {task_id} failed: 3 heartbeats missed")
                    self.heartbeat_last_seen.pop(task_id, None)

    async def on_task_submit(self, msg, addr):
        task = msg.parsed()
        
        public_key = self.trusted_public_keys.get(msg.sender_id)
        
        if public_key is None:
            result = TaskResult(
                task_id=task.task_id,
                status=TaskStatus.FAILED.value,
                error="Untrusted sender"
            )
            return msg.reply(MessageType.TASK_RESULT, self.node.id_hex, result)
        if not task.signature or not verify_task_signature(
            task, task.signature, public_key, msg.sender_id
        ):
            result = TaskResult(
                task_id=task.task_id,
                status=TaskStatus.FAILED.value,
                error="Invalid or missing task signature"
            )
            return msg.reply(MessageType.TASK_RESULT, self.node.id_hex, result)
        
        self.task_states[task.task_id] = TaskStatus.RUNNING.value
        
        heartbeat_task = self.spawn(
            self._send_heartbeats(task.task_id, addr),
            name=f"heartbeat-{task.task_id}"
        )
        
        try:
            result = await execute_task_async(task, self.process_pool)
        except Exception as e:
            result = TaskResult(
            task_id=task.task_id,
            status=TaskStatus.FAILED.value,
            error=str(e)
        )
        
        finally:
            heartbeat_task.cancel()
            
        self.task_states[task.task_id] = result.status
        
        if result.status == TaskStatus.DONE.value:
            self.completed_tasks.add(task.task_id)
            
        return msg.reply(MessageType.TASK_RESULT, self.node.id_hex, result)
