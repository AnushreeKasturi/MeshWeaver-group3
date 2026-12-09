import asyncio
from unittest.mock import Mock

from meshweaver.tasks import Tasks
from meshweaver.protocol import TaskSubmit, TaskResult
from meshweaver.security import (
    generate_key_pair,
    sign_task,
    verify_task_signature,
)


# --------------------------------------------------
# Signature verification tests
# --------------------------------------------------

def test_valid_task_signature():
    private_key, public_key = generate_key_pair()

    task = TaskSubmit(
        task_id="task-1",
        blob=b"test task",
        timeout=60.0,
    )

    sender_id = "trusted-sender"
    signature = sign_task(task, private_key, sender_id)

    assert verify_task_signature(
        task, signature, public_key, sender_id
    ) is True


def test_invalid_task_signature():
    private_key, public_key = generate_key_pair()

    task = TaskSubmit(
        task_id="task-2",
        blob=b"test task",
        timeout=60.0,
    )

    signature = sign_task(
        task, private_key, "trusted-sender"
    )

    assert verify_task_signature(
        task, signature, public_key, "another-sender"
    ) is False


def test_modified_task_rejects_signature():
    private_key, public_key = generate_key_pair()

    task = TaskSubmit(
        task_id="task-3",
        blob=b"original task",
        timeout=60.0,
    )

    signature = sign_task(
        task, private_key, "trusted-sender"
    )

    modified_task = TaskSubmit(
        task_id="task-3",
        blob=b"modified task",
        timeout=60.0,
    )

    assert verify_task_signature(
        modified_task, signature, public_key, "trusted-sender"
    ) is False


# --------------------------------------------------
# Fake message
# --------------------------------------------------

class FakeMessage:
    def __init__(self, task, sender_id):
        self.task = task
        self.sender_id = sender_id

    def parsed(self):
        return self.task

    def reply(self, message_type, sender_id, result):
        return result


# --------------------------------------------------
# Test helper
# --------------------------------------------------

def prepare_tasks(monkeypatch):
    tasks = Tasks()
    tasks.node = Mock()
    tasks.node.id_hex = "receiver-id"

    heartbeat_task = Mock()

    def fake_spawn(coro, name=""):
        coro.close()
        return heartbeat_task

    tasks.spawn = fake_spawn

    async def fake_execute(task, process_pool):
        return TaskResult(
            task_id=task.task_id,
            status="done",
        )

    monkeypatch.setattr(
        "meshweaver.tasks.execute_task_async",
        fake_execute,
    )

    return tasks, heartbeat_task


# --------------------------------------------------
# Unknown sender: task is rejected
# --------------------------------------------------

def test_tasks_reject_untrusted_sender():
    tasks = Tasks()
    tasks.node = Mock()
    tasks.node.id_hex = "receiver-id"

    task = TaskSubmit(
        task_id="task-4",
        blob=b"test task",
        timeout=60.0,
    )

    msg = FakeMessage(task, "unknown-sender")

    result = asyncio.run(
        tasks.on_task_submit(msg, None)
    )

    assert result.status == "failed"
    assert "untrusted" in result.error.lower()


# --------------------------------------------------
# Trusted sender: missing signature is rejected
# --------------------------------------------------

def test_tasks_reject_missing_signature():
    tasks = Tasks()
    tasks.node = Mock()
    tasks.node.id_hex = "receiver-id"

    _, public_key = generate_key_pair()

    tasks.register_trusted_key(
        "trusted-sender", public_key
    )

    task = TaskSubmit(
        task_id="task-5",
        blob=b"test task",
        timeout=60.0,
        signature=None,
    )

    msg = FakeMessage(task, "trusted-sender")

    result = asyncio.run(
        tasks.on_task_submit(msg, None)
    )

    assert result.status == "failed"
    assert "signature" in result.error.lower()


# --------------------------------------------------
# Trusted sender: invalid signature is rejected
# --------------------------------------------------

def test_tasks_reject_invalid_signature():
    tasks = Tasks()
    tasks.node = Mock()
    tasks.node.id_hex = "receiver-id"

    _, public_key = generate_key_pair()
    wrong_private_key, _ = generate_key_pair()

    tasks.register_trusted_key(
        "trusted-sender", public_key
    )

    task = TaskSubmit(
        task_id="task-6",
        blob=b"test task",
        timeout=60.0,
    )

    task.signature = sign_task(
        task, wrong_private_key, "trusted-sender"
    )

    msg = FakeMessage(task, "trusted-sender")

    result = asyncio.run(
        tasks.on_task_submit(msg, None)
    )

    assert result.status == "failed"
    assert "signature" in result.error.lower()


# --------------------------------------------------
# Trusted sender: valid signed task is accepted
# --------------------------------------------------

def test_tasks_accept_valid_signed_task(monkeypatch):
    tasks, heartbeat_task = prepare_tasks(monkeypatch)

    private_key, public_key = generate_key_pair()

    tasks.register_trusted_key(
        "trusted-sender", public_key
    )

    task = TaskSubmit(
        task_id="task-7",
        blob=b"test task",
        timeout=60.0,
    )

    task.signature = sign_task(
        task, private_key, "trusted-sender"
    )

    msg = FakeMessage(task, "trusted-sender")

    result = asyncio.run(
        tasks.on_task_submit(msg, None)
    )

    assert result.status == "done"
    assert tasks.task_states["task-7"] == "done"
    assert "task-7" in tasks.completed_tasks
    heartbeat_task.cancel.assert_called_once()
