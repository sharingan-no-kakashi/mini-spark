import asyncio
import json
import os
import re
import time

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

from . import operations
from .config import load_config

app = FastAPI(title="MinSpark Worker")

CONFIG = load_config()

WORKER_ID = os.environ.get("WORKER_ID", "worker")
COORDINATOR_URL = CONFIG.worker.coordinator_url
TASK_DELAY_SECONDS = CONFIG.worker.task_delay_seconds
HEARTBEAT_INTERVAL_SECONDS = CONFIG.worker.heartbeat_interval_seconds
SAFE_ID = re.compile(r"^[A-Za-z0-9_-]+$")

operations.TASK_DIR = CONFIG.worker.task_dir


def execute_task(spec: dict) -> operations.ExecutionResult:
    task_type = spec["task_type"]
    task_id = spec["id"]

    if TASK_DELAY_SECONDS > 0:
        time.sleep(TASK_DELAY_SECONDS)

    match task_type:
        case "map_count":
            return operations.map_count(
                input_file=spec["input_file"],
                start_row=spec["start_row"],
                end_row=spec["end_row"],
                num_reduce_partitions=spec["num_reduce_partitions"],
                job_id=spec["job_id"],
                task_id=task_id,
                attempt=spec["attempt"],
            )
        case "reduce_sum":
            return operations.reduce_sum(
                fetch_from=spec["fetch_from"],
                job_id=spec["job_id"],
                task_id=task_id,
                attempt=spec["attempt"],
            )
        case "write_result":
            return operations.write_result(
                fetch_from=spec["fetch_from"],
                output_file=spec["output_file"],
                job_id=spec["job_id"],
                task_id=task_id,
                attempt=spec["attempt"],
            )
        case _:
            return operations.ExecutionResult(
                success=False, error=f"unknown task type: {task_type}"
            )


async def execute_with_heartbeats(client: httpx.AsyncClient, spec: dict):
    execution = asyncio.create_task(asyncio.to_thread(execute_task, spec))
    while True:
        done, _ = await asyncio.wait(
            {execution}, timeout=HEARTBEAT_INTERVAL_SECONDS
        )
        if done:
            return execution.result()

        try:
            await client.post(
                f"{COORDINATOR_URL}/task_heartbeat",
                json={
                    "job_id": spec["job_id"],
                    "task_id": spec["id"],
                    "attempt": spec["attempt"],
                    "worker_id": WORKER_ID,
                },
            )
        except httpx.HTTPError as exc:
            print(f"[{WORKER_ID}] heartbeat failed: {exc}")


async def worker_loop():
    await asyncio.sleep(2)
    while True:
        try:
            async with httpx.AsyncClient(timeout=30.0) as client:
                response = await client.post(
                    f"{COORDINATOR_URL}/task_request",
                    json={"worker_id": WORKER_ID},
                )
                data = response.json()
                task_spec = data.get("task")

                if task_spec:
                    print(f"[{WORKER_ID}] executing task {task_spec['id']}")
                    result = await execute_with_heartbeats(client, task_spec)
                    print(
                        f"[{WORKER_ID}] task {task_spec['id']} -> {result.success}"
                    )

                    await client.post(
                        f"{COORDINATOR_URL}/task_result",
                        json={
                            "job_id": task_spec["job_id"],
                            "task_id": task_spec["id"],
                            "attempt": task_spec["attempt"],
                            "worker_id": WORKER_ID,
                            "success": result.success,
                            "error": result.error,
                            "failed_upstream_task_id": result.failed_upstream_task_id,
                            "failed_upstream_attempt": result.failed_upstream_attempt,
                            "output_path": result.output_path,
                        },
                    )
                else:
                    await asyncio.sleep(1)
        except Exception as e:
            print(f"[{WORKER_ID}] worker loop error: {e}")
            await asyncio.sleep(2)


@app.get("/block/{job_id}/{task_id}/{attempt}/{block_id}")
async def get_block(job_id: str, task_id: str, attempt: int, block_id: str):
    if not SAFE_ID.fullmatch(job_id) or not SAFE_ID.fullmatch(task_id):
        raise HTTPException(status_code=400, detail="invalid job or task id")
    if attempt <= 0 or (block_id != "result" and not block_id.isdigit()):
        raise HTTPException(status_code=400, detail="invalid attempt or block id")

    task_dir = operations.task_output_dir(job_id, task_id, attempt)
    if block_id == "result":
        path = os.path.join(task_dir, "result.json")
    else:
        path = os.path.join(task_dir, f"block_{block_id}.json")

    if not os.path.exists(path):
        raise HTTPException(status_code=404, detail="block not found")

    with open(path) as f:
        return JSONResponse(content=json.load(f))


@app.get("/health")
async def health():
    return {"status": "ok", "worker_id": WORKER_ID}


@app.on_event("startup")
async def startup():
    asyncio.create_task(worker_loop())
