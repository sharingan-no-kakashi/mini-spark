import asyncio
import os
import time
from pathlib import Path
from typing import Optional
from uuid import uuid4

from fastapi import FastAPI, HTTPException

from .config import load_config
from .dag import CountPizza
from .operations import output_candidate_path
from .models import (
    FetchSource,
    Task,
    TaskRequest,
    TaskResult,
    TaskHeartbeat,
    TaskSpec,
    TaskState,
    TaskType,
)

app = FastAPI(title="MinSpark Coordinator")

CONFIG = load_config()

MAX_RETRIES = CONFIG.coordinator.max_retries
TASK_TIMEOUT_SECONDS = CONFIG.coordinator.task_timeout_seconds
WORKER_URLS: dict[str, str] = dict(CONFIG.coordinator.workers)
INPUT_FILE = CONFIG.coordinator.input_file
OUTPUT_FILE = CONFIG.coordinator.output_file
NUM_PARTITIONS = CONFIG.coordinator.num_partitions
NUM_REDUCE_PARTITIONS = CONFIG.coordinator.num_reduce_partitions
PARTITIONED_OUTPUT = CONFIG.coordinator.partitioned_output
OUTPUT_DIR = CONFIG.coordinator.output_dir


class Job:
    def __init__(self, job_id: str, tasks: list[Task]):
        self.job_id = job_id
        self.tasks: dict[str, Task] = {t.id: t for t in tasks}
        self.created_at = time.time()

    def get_ready_tasks(self) -> list[Task]:
        ready = []
        for task in self.tasks.values():
            if task.state == TaskState.PENDING:
                deps = [self.tasks[d] for d in task.dependencies]
                if all(d.state == TaskState.COMPLETED for d in deps):
                    task.state = TaskState.READY
            if task.state == TaskState.READY:
                ready.append(task)
        return ready

    def is_complete(self) -> bool:
        return all(
            t.state == TaskState.COMPLETED
            for t in self.tasks.values()
            if t.task_type == TaskType.WRITE_RESULT
        )

    def is_failed(self) -> bool:
        return any(t.state == TaskState.FAILED for t in self.tasks.values())


current_job: Optional[Job] = None


def prepare_partitioned_output(output_dir: str) -> None:
    destination = Path(output_dir)
    destination.mkdir(parents=True, exist_ok=True)
    for part_file in destination.glob("part-*.csv"):
        if part_file.is_file():
            part_file.unlink()


def build_task_spec(task: Task, job: Job) -> TaskSpec:
    spec = TaskSpec(
        job_id=job.job_id,
        id=task.id,
        attempt=task.attempt,
        task_type=task.task_type,
    )

    match task.task_type:
        case TaskType.MAP_COUNT:
            spec.input_file = task.input_file
            spec.start_row = task.start_row
            spec.end_row = task.end_row
            spec.num_reduce_partitions = task.num_reduce_partitions

        case TaskType.REDUCE_SUM:
            spec.reduce_partition_id = task.reduce_partition_id
            for upstream_id in task.upstream_task_ids:
                upstream = job.tasks[upstream_id]
                spec.fetch_from.append(
                    FetchSource(
                        worker_url=upstream.output_worker_url,
                        job_id=job.job_id,
                        task_id=upstream_id,
                        attempt=upstream.attempt,
                        block_id=task.reduce_partition_id,
                    )
                )

        case TaskType.WRITE_RESULT:
            spec.output_file = task.output_file
            for upstream_id in task.upstream_task_ids:
                upstream = job.tasks[upstream_id]
                spec.fetch_from.append(
                    FetchSource(
                        worker_url=upstream.output_worker_url,
                        job_id=job.job_id,
                        task_id=upstream_id,
                        attempt=upstream.attempt,
                    )
                )

    return spec


@app.post("/jobs")
async def submit_job():
    global current_job
    if current_job and not current_job.is_complete() and not current_job.is_failed():
        raise HTTPException(status_code=409, detail="a job is already running")

    try:
        tasks = CountPizza(
            INPUT_FILE,
            NUM_PARTITIONS,
            NUM_REDUCE_PARTITIONS,
            OUTPUT_FILE,
            partitioned_output=PARTITIONED_OUTPUT,
            output_dir=OUTPUT_DIR,
        )
        if PARTITIONED_OUTPUT:
            prepare_partitioned_output(OUTPUT_DIR)
    except (OSError, ValueError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    current_job = Job(f"job_{uuid4().hex}", tasks)
    return {"job_id": current_job.job_id, "status": "started", "tasks": len(tasks)}


@app.get("/jobs/{job_id}")
async def get_job(job_id: str):
    if not current_job or current_job.job_id != job_id:
        raise HTTPException(status_code=404, detail="job not found")
    return {
        "job_id": current_job.job_id,
        "complete": current_job.is_complete(),
        "failed": current_job.is_failed(),
        "tasks": [
            {
                "id": t.id,
                "type": t.task_type.value,
                "state": t.state.value,
                "attempt": t.attempt,
                "assigned_worker": t.assigned_worker,
            }
            for t in current_job.tasks.values()
        ],
    }


@app.post("/task_request")
async def task_request(request: TaskRequest):
    if request.worker_id not in WORKER_URLS:
        raise HTTPException(status_code=403, detail="unregistered worker")
    if not current_job or current_job.is_complete() or current_job.is_failed():
        return {"task": None}

    ready_tasks = current_job.get_ready_tasks()
    if not ready_tasks:
        return {"task": None}

    task = ready_tasks[0]
    task.state = TaskState.RUNNING
    task.assigned_worker = request.worker_id
    task.started_at = time.time()
    task.last_heartbeat_at = task.started_at
    task.attempt += 1

    spec = build_task_spec(task, current_job)
    return {"task": spec.model_dump()}


@app.post("/task_result")
async def task_result(result: TaskResult):
    if result.worker_id not in WORKER_URLS:
        raise HTTPException(status_code=403, detail="unregistered worker")
    if not current_job or result.job_id != current_job.job_id:
        return {"ok": True, "accepted": False, "reason": "inactive job"}

    task = current_job.tasks.get(result.task_id)
    if not task:
        return {"ok": True, "accepted": False, "reason": "unknown task"}

    if (
        task.state != TaskState.RUNNING
        or result.attempt != task.attempt
        or result.worker_id != task.assigned_worker
    ):
        return {"ok": True, "accepted": False, "reason": "stale task attempt"}

    if result.success:
        if task.task_type == TaskType.WRITE_RESULT:
            expected_path = output_candidate_path(
                task.output_file, current_job.job_id, task.id, task.attempt
            )
            if result.output_path != expected_path:
                task.state = (
                    TaskState.FAILED
                    if task.attempt >= MAX_RETRIES
                    else TaskState.READY
                )
                task.assigned_worker = None
                task.started_at = None
                task.last_heartbeat_at = None
                return {
                    "ok": True,
                    "accepted": False,
                    "reason": "invalid output candidate",
                }
            try:
                os.replace(expected_path, task.output_file)
            except OSError as exc:
                task.state = (
                    TaskState.FAILED
                    if task.attempt >= MAX_RETRIES
                    else TaskState.READY
                )
                task.assigned_worker = None
                task.started_at = None
                task.last_heartbeat_at = None
                return {
                    "ok": True,
                    "accepted": False,
                    "reason": f"could not publish output: {exc}",
                }
        task.state = TaskState.COMPLETED
        task.output_worker_url = WORKER_URLS[result.worker_id]
        task.last_heartbeat_at = None
    else:
        failed_upstream = result.failed_upstream_task_id
        if (
            failed_upstream
            and result.failed_upstream_attempt is not None
            and failed_upstream in task.upstream_task_ids
        ):
            producer = current_job.tasks[failed_upstream]
            if (
                producer.state == TaskState.COMPLETED
                and producer.attempt == result.failed_upstream_attempt
            ):
                producer.output_worker_url = None
                producer.assigned_worker = None
                producer.started_at = None
                producer.last_heartbeat_at = None
                producer.state = (
                    TaskState.FAILED
                    if producer.attempt >= MAX_RETRIES
                    else TaskState.READY
                )
            task.state = (
                TaskState.FAILED
                if task.attempt >= MAX_RETRIES
                else TaskState.PENDING
            )
        else:
            task.state = (
                TaskState.FAILED
                if task.attempt >= MAX_RETRIES
                else TaskState.READY
            )
        task.assigned_worker = None
        task.started_at = None
        task.last_heartbeat_at = None

    return {"ok": True, "accepted": True}


@app.post("/task_heartbeat")
async def task_heartbeat(heartbeat: TaskHeartbeat):
    if heartbeat.worker_id not in WORKER_URLS:
        raise HTTPException(status_code=403, detail="unregistered worker")
    if not current_job or heartbeat.job_id != current_job.job_id:
        return {"ok": True, "accepted": False}

    task = current_job.tasks.get(heartbeat.task_id)
    if not task or (
        task.state != TaskState.RUNNING
        or task.attempt != heartbeat.attempt
        or task.assigned_worker != heartbeat.worker_id
    ):
        return {"ok": True, "accepted": False}

    task.last_heartbeat_at = time.time()
    return {"ok": True, "accepted": True}


@app.get("/")
async def root():
    return {
        "workers": WORKER_URLS,
        "job_active": current_job is not None,
        "job_complete": current_job.is_complete() if current_job else None,
    }


async def timeout_checker():
    while True:
        await asyncio.sleep(5)
        if not current_job:
            continue
        for task in current_job.tasks.values():
            if task.state == TaskState.RUNNING and task.started_at:
                last_seen = task.last_heartbeat_at or task.started_at
                if time.time() - last_seen > TASK_TIMEOUT_SECONDS:
                    if task.attempt >= MAX_RETRIES:
                        task.state = TaskState.FAILED
                    else:
                        task.state = TaskState.READY
                    task.assigned_worker = None
                    task.started_at = None
                    task.last_heartbeat_at = None


@app.on_event("startup")
async def startup():
    asyncio.create_task(timeout_checker())
