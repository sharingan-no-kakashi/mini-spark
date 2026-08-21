# Mini Spark

Mini Spark is a tiny distributed MapReduce-style engine written in Python.

It counts pizza orders across a coordinator and three workers, shuffles partial results over HTTP, and retries work when a worker disappears. It is intentionally small and educational—not a replacement for Apache Spark.

This is the first part of a larger experiment. Right now the pizza-counting job is fixed. The next step is to add logical plans, better input partitioning and shuffling, arbitrary Python pipelines, and inner joins.

## Run it

You need Docker and Docker Compose.

The project expects a `config.toml` file in the repository root. A minimal configuration is:

```toml
[coordinator]
num_partitions = 3
num_reduce_partitions = 3
input_file = "/data/orders.csv"
output_file = "/data/result.csv"
max_retries = 3
task_timeout_seconds = 10

[coordinator.workers]
worker1 = "http://worker1:5000"
worker2 = "http://worker2:5000"
worker3 = "http://worker3:5000"
```

Start the coordinator and workers:

```bash
docker compose up --build -d
```

Submit the pizza-counting job:

```bash
curl -X POST http://localhost:8000/jobs
```

The response contains a job ID. Use it to check progress:

```bash
curl http://localhost:8000/jobs/<job-id>
```

When the job finishes, the result is written to `data/result.csv`.

To watch the cluster work:

```bash
docker compose logs -f
```

To stop everything:

```bash
docker compose down
```

## Try breaking it

Submit a job and stop a worker:

```bash
docker compose stop worker1
```

After its lease expires, another worker should retry the abandoned task. Start it again with:

```bash
docker compose start worker1
```

## Run the tests

If you have [`uv`](https://docs.astral.sh/uv/) installed:

```bash
uv run python -m unittest discover -s tests
```

## What is simplified?

Quite a lot. The coordinator keeps its state in memory, CSV partitioning is inefficient, and shuffle data is buffered in JSON dictionaries. There is no logical planner or general user-defined execution graph yet. Those limitations are part of the point: the project starts with the basic mechanics and builds from there.
