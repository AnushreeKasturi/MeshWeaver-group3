
import asyncio
import cloudpickle
from meshweaver.protocol import TaskSubmit, TaskResult


def _run_task(blob, task_id):
    try:
        func, args, kwargs = cloudpickle.loads(blob)
        result = func(*args, **kwargs)

        return TaskResult(
            task_id=task_id,
            status="done",
            result=cloudpickle.dumps(result)
        )

    except Exception as e:
        return TaskResult(
            task_id=task_id,
            status="failed",
            error=str(e)
        )


def execute_task(task: TaskSubmit) -> TaskResult:
    return _run_task(task.blob, task.task_id)


async def execute_task_async(task: TaskSubmit, process_pool):
    loop = asyncio.get_running_loop()

    try:
        return await asyncio.wait_for(
            loop.run_in_executor(
                process_pool,
                _run_task,
                task.blob,
                task.task_id
            ),
            timeout=task.timeout
        )

    except asyncio.TimeoutError:
        return TaskResult(
            task_id=task.task_id,
            status="failed",
            error=f"Task timed out after {task.timeout} seconds"
        )

    except Exception as e:
        return TaskResult(
            task_id=task.task_id,
            status="failed",
            error=str(e)
        )
