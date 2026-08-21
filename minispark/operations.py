import csv
import hashlib
from itertools import islice
import json
import os
import tempfile
from dataclasses import dataclass

import httpx

TASK_DIR = os.environ.get("TASK_DIR", "/tmp/minispark/tasks")


@dataclass(frozen=True)
class ExecutionResult:
    success: bool
    error: str | None = None
    failed_upstream_task_id: str | None = None
    failed_upstream_attempt: int | None = None
    output_path: str | None = None


def task_output_dir(job_id: str, task_id: str, attempt: int) -> str:
    return os.path.join(TASK_DIR, job_id, task_id, f"attempt_{attempt}")


def output_candidate_path(
    output_file: str, job_id: str, task_id: str, attempt: int
) -> str:
    output_dir = os.path.dirname(output_file) or "."
    output_name = os.path.basename(output_file)
    return os.path.join(
        output_dir, f".{output_name}.{job_id}.{task_id}.attempt_{attempt}"
    )


def _write_json_atomic(path: str, value: dict) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd, temporary_path = tempfile.mkstemp(
        dir=os.path.dirname(path), prefix=".tmp-", suffix=".json"
    )
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(value, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temporary_path, path)
    except Exception:
        if os.path.exists(temporary_path):
            os.unlink(temporary_path)
        raise


def hash_partition(key: str, num_partitions: int) -> int:
    h = int(hashlib.md5(key.encode()).hexdigest(), 16)
    return h % num_partitions


def map_count(
    input_file: str,
    start_row: int,
    end_row: int,
    num_reduce_partitions: int,
    job_id: str,
    task_id: str,
    attempt: int,
) -> ExecutionResult:
    try:
        with open(input_file, "r") as f:
            reader = csv.reader(f)
            try:
                next(reader)
            except StopIteration as exc:
                raise ValueError("input CSV must contain a header row") from exc

            counts: dict[str, int] = {}
            for row in islice(reader, start_row, end_row):
                if len(row) < 2:
                    continue
                pizza_type = row[1].strip()
                counts[pizza_type] = counts.get(pizza_type, 0) + 1

        blocks: list[dict[str, int]] = [{} for _ in range(num_reduce_partitions)]
        for pizza_type, count in counts.items():
            pid = hash_partition(pizza_type, num_reduce_partitions)
            blocks[pid][pizza_type] = blocks[pid].get(pizza_type, 0) + count

        task_dir = task_output_dir(job_id, task_id, attempt)
        for i, block in enumerate(blocks):
            _write_json_atomic(os.path.join(task_dir, f"block_{i}.json"), block)

        return ExecutionResult(success=True)
    except Exception as e:
        print(f"map_count error: {e}")
        return ExecutionResult(success=False, error=str(e))


def reduce_sum(
    fetch_from: list[dict], job_id: str, task_id: str, attempt: int
) -> ExecutionResult:
    try:
        merged: dict[str, int] = {}

        for source in fetch_from:
            try:
                url = (
                    f"{source['worker_url']}/block/{source['job_id']}/"
                    f"{source['task_id']}/{source['attempt']}/{source['block_id']}"
                )
                response = httpx.get(url, timeout=10.0)
                response.raise_for_status()
                block = response.json()
            except Exception as exc:
                return ExecutionResult(
                    success=False,
                    error=str(exc),
                    failed_upstream_task_id=source["task_id"],
                    failed_upstream_attempt=source["attempt"],
                )

            for pizza_type, count in block.items():
                merged[pizza_type] = merged.get(pizza_type, 0) + count

        task_dir = task_output_dir(job_id, task_id, attempt)
        _write_json_atomic(os.path.join(task_dir, "result.json"), merged)

        return ExecutionResult(success=True)
    except Exception as e:
        print(f"reduce_sum error: {e}")
        return ExecutionResult(success=False, error=str(e))


def write_result(
    fetch_from: list[dict],
    output_file: str,
    job_id: str,
    task_id: str,
    attempt: int,
) -> ExecutionResult:
    try:
        merged: dict[str, int] = {}

        for source in fetch_from:
            try:
                url = (
                    f"{source['worker_url']}/block/{source['job_id']}/"
                    f"{source['task_id']}/{source['attempt']}/result"
                )
                response = httpx.get(url, timeout=10.0)
                response.raise_for_status()
                block = response.json()
            except Exception as exc:
                return ExecutionResult(
                    success=False,
                    error=str(exc),
                    failed_upstream_task_id=source["task_id"],
                    failed_upstream_attempt=source["attempt"],
                )

            for pizza_type, count in block.items():
                merged[pizza_type] = merged.get(pizza_type, 0) + count

        output_dir = os.path.dirname(output_file) or "."
        os.makedirs(output_dir, exist_ok=True)
        candidate_path = output_candidate_path(
            output_file, job_id, task_id, attempt
        )
        fd, temporary_path = tempfile.mkstemp(
            dir=output_dir, prefix=".minspark-", suffix=".csv"
        )
        try:
            with os.fdopen(fd, "w", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(["PizzaType", "Count"])
                for pizza_type, count in sorted(merged.items()):
                    writer.writerow([pizza_type, count])
                f.flush()
                os.fsync(f.fileno())
            os.replace(temporary_path, candidate_path)
        except Exception:
            if os.path.exists(temporary_path):
                os.unlink(temporary_path)
            raise

        return ExecutionResult(success=True, output_path=candidate_path)
    except Exception as e:
        print(f"write_result error: {e}")
        return ExecutionResult(success=False, error=str(e))
