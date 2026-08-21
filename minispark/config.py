import os
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent.parent / "config.toml"


@dataclass(frozen=True)
class CoordinatorConfig:
    host: str = "0.0.0.0"
    port: int = 8000
    max_retries: int = 3
    task_timeout_seconds: float = 60.0
    num_partitions: int = 3
    num_reduce_partitions: int = 3
    input_file: str = "/data/orders.csv"
    output_file: str = "/data/result.csv"
    partitioned_output: bool = False
    output_dir: str = "/data/result"
    workers: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class WorkerConfig:
    host: str = "0.0.0.0"
    port: int = 5000
    coordinator_url: str = "http://coordinator:8000"
    task_dir: str = "/tmp/minispark/tasks"
    task_delay_seconds: float = 0.0
    heartbeat_interval_seconds: float = 5.0


@dataclass(frozen=True)
class Config:
    coordinator: CoordinatorConfig = field(default_factory=CoordinatorConfig)
    worker: WorkerConfig = field(default_factory=WorkerConfig)


def _section(data: dict, cls: type, name: str):
    known = cls.__dataclass_fields__
    values = {k: v for k, v in data.get(name, {}).items() if k in known}
    return cls(**values)


def load_config(path: str | os.PathLike | None = None) -> Config:
    config_path = Path(
        path if path is not None else os.environ.get("MINISPARK_CONFIG", DEFAULT_CONFIG_PATH)
    )
    if not config_path.exists():
        return Config()
    with open(config_path, "rb") as f:
        data = tomllib.load(f)
    return Config(
        coordinator=_section(data, CoordinatorConfig, "coordinator"),
        worker=_section(data, WorkerConfig, "worker"),
    )
