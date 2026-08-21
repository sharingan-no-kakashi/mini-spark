import csv
from pathlib import Path

from .models import Task, TaskType


def count_rows(input_file: str) -> int:
    with open(input_file, "r") as f:
        reader = csv.reader(f)
        try:
            next(reader)
        except StopIteration as exc:
            raise ValueError("input CSV must contain a header row") from exc
        return sum(1 for _ in reader)


def CountPizza(
    input_file: str,
    num_partitions: int,
    num_reduce_partitions: int,
    output_file: str,
    partitioned_output: bool = False,
    output_dir: str | None = None,
) -> list[Task]:
    if num_partitions <= 0:
        raise ValueError("num_partitions must be greater than zero")
    if num_reduce_partitions <= 0:
        raise ValueError("num_reduce_partitions must be greater than zero")

    total_rows = count_rows(input_file)
    base_size, remainder = divmod(total_rows, num_partitions)

    tasks: list[Task] = []

    start = 0
    for i in range(num_partitions):
        partition_size = base_size + (1 if i < remainder else 0)
        end = start + partition_size

        tasks.append(
            Task(
                id=f"map_{i}",
                task_type=TaskType.MAP_COUNT,
                dependencies=[],
                input_file=input_file,
                start_row=start,
                end_row=end,
                num_reduce_partitions=num_reduce_partitions,
            )
        )
        start = end

    map_task_ids = [t.id for t in tasks]

    for i in range(num_reduce_partitions):
        tasks.append(
            Task(
                id=f"reduce_{i}",
                task_type=TaskType.REDUCE_SUM,
                dependencies=map_task_ids,
                reduce_partition_id=i,
                upstream_task_ids=map_task_ids,
            )
        )

    reduce_task_ids = [f"reduce_{i}" for i in range(num_reduce_partitions)]
    if partitioned_output:
        destination = Path(output_dir or output_file)
        for i, reduce_task_id in enumerate(reduce_task_ids):
            tasks.append(
                Task(
                    id=f"write_{i}",
                    task_type=TaskType.WRITE_RESULT,
                    dependencies=[reduce_task_id],
                    upstream_task_ids=[reduce_task_id],
                    output_file=str(destination / f"part-{i:05d}.csv"),
                )
            )
    else:
        tasks.append(
            Task(
                id="write_0",
                task_type=TaskType.WRITE_RESULT,
                dependencies=reduce_task_ids,
                upstream_task_ids=reduce_task_ids,
                output_file=output_file,
            )
        )

    return tasks
