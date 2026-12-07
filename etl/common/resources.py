"""Sizes Spark from the CPUs and memory that Docker gives the containers.

No container has its own limit, so every container sees the same Docker VM (on Windows and macOS, Docker Desktop's
VM, not the whole machine). Every Spark command (conf/spark-env.sh, which also sizes the worker) and the Airflow Spark
tasks (airflow_tasks.py) use settings(): a value set in .env wins, and 'auto' (or no value) takes the plan below.

Run it to see the plan: python etl/common/resources.py
"""
import math
import os
import sys

PARALLEL_TASKS = 3  # Spark tasks that may run at the same time (the Divvy DAGs run up to 3)
OTHER_SERVICES_CORES = 2  # Airflow, Postgres, Kafka, Superset, Jupyter
CONNECT_EXECUTOR_CORES, CONNECT_EXECUTOR_GB = 1, 1  # kept free for the Spark Connect server (entrypoint.sh connect)


def detect() -> tuple[int, float]:
    """CPUs and memory in GB visible to this container (a cgroup memory limit, if any, counts)."""
    with open('/proc/meminfo') as f:
        mem = next(int(line.split()[1]) * 1024 for line in f if line.startswith('MemTotal'))
    try:
        with open('/sys/fs/cgroup/memory.max') as f:
            mem = min(mem, int(f.read()))
    except (OSError, ValueError):  # no cgroup v2, or 'max'
        pass
    return os.cpu_count() or 1, mem / 1024 ** 3


def plan(cpus: int, mem_gb: float) -> dict[str, str]:
    """Worker = what the other services and the Spark drivers leave; each task gets a third of it."""
    reserved_gb = max(4, math.ceil(mem_gb * 0.2))  # at least 20% for the other services
    driver_gb = 2 if mem_gb >= 24 else 1
    worker_cores = max(2, cpus - OTHER_SERVICES_CORES)
    worker_gb = max(2, int(mem_gb - reserved_gb - PARALLEL_TASKS * driver_gb))
    return {
        'SPARK_WORKER_CORES': str(worker_cores),
        'SPARK_WORKER_MEMORY': f'{worker_gb}g',
        'SPARK_EXECUTOR_CORES': str(max(1, min(5, (worker_cores - CONNECT_EXECUTOR_CORES) // PARALLEL_TASKS))),
        'SPARK_EXECUTOR_MEMORY': f'{max(1, (worker_gb - CONNECT_EXECUTOR_GB) // PARALLEL_TASKS)}g',
        'SPARK_DRIVER_MEMORY': f'{driver_gb}g',
    }


def settings(env=os.environ, machine: tuple[int, float] | None = None) -> dict[str, str]:
    """The plan for this machine, with every value set in env (other than 'auto') taking precedence."""
    auto = plan(*(machine or detect()))
    return {key: env[key] if env.get(key, 'auto') not in ('', 'auto') else value for key, value in auto.items()}


if __name__ == '__main__':
    cpus, mem_gb = detect()
    print(f'Resources: {cpus} CPUs, {mem_gb:.1f} GB', file=sys.stderr)
    for key, value in settings().items():  # shell lines for: eval "$(python3 resources.py)"
        print(f'export {key}={value}')
