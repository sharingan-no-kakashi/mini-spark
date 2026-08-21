from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field


class TaskType(str, Enum):
    MAP_COUNT = "map_count"
    REDUCE_SUM = "reduce_sum"
    WRITE_RESULT = "write_result"


class TaskState(str, Enum):
    PENDING = "pending"
    READY = "ready"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class Task(BaseModel):
    id: str
    task_type: TaskType
    dependencies: list[str] = Field(default_factory=list)
    state: TaskState = TaskState.PENDING
    attempt: int = 0
    assigned_worker: Optional[str] = None
    started_at: Optional[float] = None
    last_heartbeat_at: Optional[float] = None
    output_worker_url: Optional[str] = None

    input_file: Optional[str] = None
    start_row: Optional[int] = None
    end_row: Optional[int] = None
    num_reduce_partitions: Optional[int] = None

    reduce_partition_id: Optional[int] = None
    upstream_task_ids: list[str] = Field(default_factory=list)

    output_file: Optional[str] = None


class FetchSource(BaseModel):
    worker_url: str
    job_id: str
    task_id: str
    attempt: int
    block_id: Optional[int] = None


class TaskSpec(BaseModel):
    job_id: str
    id: str
    attempt: int
    task_type: TaskType

    input_file: Optional[str] = None
    start_row: Optional[int] = None
    end_row: Optional[int] = None
    num_reduce_partitions: Optional[int] = None

    reduce_partition_id: Optional[int] = None
    fetch_from: list[FetchSource] = Field(default_factory=list)

    output_file: Optional[str] = None


class TaskRequest(BaseModel):
    worker_id: str


class TaskResult(BaseModel):
    job_id: str
    task_id: str
    attempt: int
    worker_id: str
    success: bool
    error: Optional[str] = None
    failed_upstream_task_id: Optional[str] = None
    failed_upstream_attempt: Optional[int] = None
    output_path: Optional[str] = None


class TaskHeartbeat(BaseModel):
    job_id: str
    task_id: str
    attempt: int
    worker_id: str
