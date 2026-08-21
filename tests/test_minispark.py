import csv
import json
import tempfile
import time
import unittest
from pathlib import Path

from fastapi import HTTPException

from minispark import coordinator, operations
from minispark.config import load_config
from minispark.dag import CountPizza
from minispark.models import (
    Task,
    TaskHeartbeat,
    TaskRequest,
    TaskResult,
    TaskState,
    TaskType,
)


def map_task() -> Task:
    return Task(
        id="map_0",
        task_type=TaskType.MAP_COUNT,
        input_file="/data/orders.csv",
        start_row=0,
        end_row=1,
        num_reduce_partitions=1,
    )


class CoordinatorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        coordinator.WORKER_URLS.clear()
        coordinator.WORKER_URLS.update(
            {
                "worker1": "http://worker1:5000",
                "worker2": "http://worker2:5000",
            }
        )
        coordinator.current_job = None

    def tearDown(self):
        coordinator.current_job = None

    async def test_stale_attempt_result_is_ignored(self):
        task = map_task()
        write = Task(
            id="write_0",
            task_type=TaskType.WRITE_RESULT,
            dependencies=[task.id],
        )
        coordinator.current_job = coordinator.Job("job_a", [task, write])

        await coordinator.task_request(TaskRequest(worker_id="worker1"))
        task.state = TaskState.READY  # simulate an expired lease
        task.assigned_worker = None
        await coordinator.task_request(TaskRequest(worker_id="worker2"))

        response = await coordinator.task_result(
            TaskResult(
                job_id="job_a",
                task_id=task.id,
                attempt=1,
                worker_id="worker1",
                success=True,
            )
        )

        self.assertFalse(response["accepted"])
        self.assertEqual(task.state, TaskState.RUNNING)
        self.assertEqual(task.attempt, 2)
        self.assertEqual(task.assigned_worker, "worker2")
        self.assertIsNone(task.output_worker_url)

    async def test_unregistered_worker_cannot_take_a_task(self):
        task = map_task()
        write = Task(
            id="write_0",
            task_type=TaskType.WRITE_RESULT,
            dependencies=[task.id],
        )
        coordinator.current_job = coordinator.Job("job_a", [task, write])

        with self.assertRaises(HTTPException) as raised:
            await coordinator.task_request(TaskRequest(worker_id="intruder"))

        self.assertEqual(raised.exception.status_code, 403)
        self.assertEqual(task.state, TaskState.PENDING)

    async def test_missing_block_recomputes_matching_upstream_attempt(self):
        producer = map_task()
        producer.state = TaskState.COMPLETED
        producer.attempt = 1
        producer.output_worker_url = "http://worker1:5000"
        consumer = Task(
            id="reduce_0",
            task_type=TaskType.REDUCE_SUM,
            dependencies=[producer.id],
            upstream_task_ids=[producer.id],
            reduce_partition_id=0,
            state=TaskState.RUNNING,
            attempt=1,
            assigned_worker="worker2",
            started_at=time.time(),
        )
        write = Task(
            id="write_0",
            task_type=TaskType.WRITE_RESULT,
            dependencies=[consumer.id],
        )
        coordinator.current_job = coordinator.Job(
            "job_a", [producer, consumer, write]
        )

        response = await coordinator.task_result(
            TaskResult(
                job_id="job_a",
                task_id=consumer.id,
                attempt=1,
                worker_id="worker2",
                success=False,
                failed_upstream_task_id=producer.id,
                failed_upstream_attempt=1,
            )
        )

        self.assertTrue(response["accepted"])
        self.assertEqual(producer.state, TaskState.READY)
        self.assertIsNone(producer.output_worker_url)
        self.assertEqual(consumer.state, TaskState.PENDING)

    async def test_heartbeat_renews_only_current_lease(self):
        task = map_task()
        task.state = TaskState.RUNNING
        task.attempt = 2
        task.assigned_worker = "worker1"
        task.last_heartbeat_at = 1.0
        write = Task(
            id="write_0",
            task_type=TaskType.WRITE_RESULT,
            dependencies=[task.id],
        )
        coordinator.current_job = coordinator.Job("job_a", [task, write])

        response = await coordinator.task_heartbeat(
            TaskHeartbeat(
                job_id="job_a",
                task_id=task.id,
                attempt=2,
                worker_id="worker1",
            )
        )

        self.assertTrue(response["accepted"])
        self.assertGreater(task.last_heartbeat_at, 1.0)

    async def test_only_accepted_write_attempt_publishes_output(self):
        with tempfile.TemporaryDirectory() as directory:
            output_file = str(Path(directory) / "result.csv")
            write = Task(
                id="write_0",
                task_type=TaskType.WRITE_RESULT,
                state=TaskState.RUNNING,
                attempt=2,
                assigned_worker="worker1",
                output_file=output_file,
            )
            coordinator.current_job = coordinator.Job("job_a", [write])
            candidate = operations.output_candidate_path(
                output_file, "job_a", write.id, write.attempt
            )
            Path(candidate).write_text("PizzaType,Count\nCheese,2\n")

            response = await coordinator.task_result(
                TaskResult(
                    job_id="job_a",
                    task_id=write.id,
                    attempt=2,
                    worker_id="worker1",
                    success=True,
                    output_path=candidate,
                )
            )

            self.assertTrue(response["accepted"])
            self.assertEqual(
                Path(output_file).read_text(), "PizzaType,Count\nCheese,2\n"
            )
            self.assertFalse(Path(candidate).exists())

    def test_preparing_partitioned_output_removes_only_old_part_files(self):
        with tempfile.TemporaryDirectory() as directory:
            output_dir = Path(directory) / "result"
            output_dir.mkdir()
            old_part = output_dir / "part-00009.csv"
            unrelated = output_dir / "notes.txt"
            old_part.write_text("old")
            unrelated.write_text("keep")

            coordinator.prepare_partitioned_output(str(output_dir))

            self.assertFalse(old_part.exists())
            self.assertEqual(unrelated.read_text(), "keep")


class DataPlaneTests(unittest.TestCase):
    def test_partitions_are_balanced_and_cover_each_row_once(self):
        with tempfile.TemporaryDirectory() as directory:
            input_file = Path(directory) / "orders.csv"
            with input_file.open("w", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(["Name", "PizzaType"])
                for i in range(5):
                    writer.writerow([f"person-{i}", "Cheese"])

            tasks = CountPizza(str(input_file), 3, 2, str(Path(directory) / "out.csv"))
            ranges = [
                (task.start_row, task.end_row)
                for task in tasks
                if task.task_type == TaskType.MAP_COUNT
            ]

        self.assertEqual(ranges, [(0, 2), (2, 4), (4, 5)])

    def test_map_output_is_scoped_by_job_and_attempt(self):
        with tempfile.TemporaryDirectory() as directory:
            input_file = Path(directory) / "orders.csv"
            input_file.write_text(
                "Name,PizzaType\nAda,Cheese\nGrace,Mushrooms\nLinus,Cheese\n"
            )
            original_task_dir = operations.TASK_DIR
            operations.TASK_DIR = str(Path(directory) / "tasks")
            try:
                result = operations.map_count(
                    input_file=str(input_file),
                    start_row=0,
                    end_row=2,
                    num_reduce_partitions=2,
                    job_id="job_a",
                    task_id="map_0",
                    attempt=3,
                )
                output_dir = Path(
                    operations.task_output_dir("job_a", "map_0", 3)
                )
                blocks = [
                    json.loads((output_dir / f"block_{i}.json").read_text())
                    for i in range(2)
                ]
            finally:
                operations.TASK_DIR = original_task_dir

        self.assertTrue(result.success)
        self.assertEqual(sum(map(len, blocks)), 2)
        self.assertEqual(sum(block.get("Cheese", 0) for block in blocks), 1)
        self.assertEqual(sum(block.get("Mushrooms", 0) for block in blocks), 1)

    def test_partitioned_output_creates_one_writer_per_reduce_partition(self):
        with tempfile.TemporaryDirectory() as directory:
            input_file = Path(directory) / "orders.csv"
            input_file.write_text("Name,PizzaType\nAda,Cheese\n")
            output_dir = Path(directory) / "result"

            tasks = CountPizza(
                str(input_file),
                num_partitions=1,
                num_reduce_partitions=3,
                output_file=str(Path(directory) / "result.csv"),
                partitioned_output=True,
                output_dir=str(output_dir),
            )
            writers = [
                task for task in tasks if task.task_type == TaskType.WRITE_RESULT
            ]

        self.assertEqual([task.id for task in writers], ["write_0", "write_1", "write_2"])
        self.assertEqual(
            [task.dependencies for task in writers],
            [["reduce_0"], ["reduce_1"], ["reduce_2"]],
        )
        self.assertEqual(
            [task.output_file for task in writers],
            [
                str(output_dir / "part-00000.csv"),
                str(output_dir / "part-00001.csv"),
                str(output_dir / "part-00002.csv"),
            ],
        )


class ConfigTests(unittest.TestCase):
    def test_load_config_reads_toml_and_ignores_unknown_keys(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "config.toml"
            path.write_text(
                "[coordinator]\n"
                "max_retries = 5\n"
                "partitioned_output = true\n"
                'output_dir = "/data/parts"\n'
                "unknown_key = 1\n"
                "[coordinator.workers]\n"
                'worker1 = "http://worker1:5000"\n'
                "[worker]\n"
                "port = 6000\n"
            )
            config = load_config(path)

        self.assertEqual(config.coordinator.max_retries, 5)
        self.assertTrue(config.coordinator.partitioned_output)
        self.assertEqual(config.coordinator.output_dir, "/data/parts")
        self.assertEqual(
            config.coordinator.workers, {"worker1": "http://worker1:5000"}
        )
        self.assertEqual(config.worker.port, 6000)

    def test_missing_file_falls_back_to_defaults(self):
        config = load_config(Path("/nonexistent") / "config.toml")

        self.assertEqual(config.coordinator.max_retries, 3)
        self.assertEqual(config.worker.port, 5000)


if __name__ == "__main__":
    unittest.main()
