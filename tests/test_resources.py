from common.resources import CONNECT_EXECUTOR_CORES, CONNECT_EXECUTOR_GB, PARALLEL_TASKS, plan, settings


def gb(value: str) -> int:
    return int(value.removesuffix('g'))


def test_plan_for_docker_with_32_and_16_gb():
    assert plan(16, 31.3) == {'SPARK_WORKER_CORES': '14', 'SPARK_WORKER_MEMORY': '18g', 'SPARK_EXECUTOR_CORES': '4',
                              'SPARK_EXECUTOR_MEMORY': '5g', 'SPARK_DRIVER_MEMORY': '2g'}
    assert plan(16, 15.6) == {'SPARK_WORKER_CORES': '14', 'SPARK_WORKER_MEMORY': '8g', 'SPARK_EXECUTOR_CORES': '4',
                              'SPARK_EXECUTOR_MEMORY': '2g', 'SPARK_DRIVER_MEMORY': '1g'}


def test_parallel_tasks_and_connect_server_fit_the_worker_and_the_machine():
    for cpus in (6, 8, 16, 32):
        for mem_gb in (16, 24, 32, 64):
            p = plan(cpus, mem_gb)
            assert PARALLEL_TASKS * int(p['SPARK_EXECUTOR_CORES']) + CONNECT_EXECUTOR_CORES <= int(p['SPARK_WORKER_CORES'])
            assert PARALLEL_TASKS * gb(p['SPARK_EXECUTOR_MEMORY']) + CONNECT_EXECUTOR_GB <= gb(p['SPARK_WORKER_MEMORY'])
            assert gb(p['SPARK_WORKER_MEMORY']) + PARALLEL_TASKS * gb(p['SPARK_DRIVER_MEMORY']) <= mem_gb * 0.8


def test_small_machine_still_gets_a_usable_plan():
    p = plan(2, 4)
    assert int(p['SPARK_WORKER_CORES']) >= 1 and gb(p['SPARK_EXECUTOR_MEMORY']) >= 1


def test_values_set_in_env_win_and_auto_or_empty_take_the_plan():
    env = {'SPARK_WORKER_CORES': '6', 'SPARK_EXECUTOR_MEMORY': 'auto', 'SPARK_DRIVER_MEMORY': ''}
    s = settings(env, machine=(16, 31.3))
    assert (s['SPARK_WORKER_CORES'], s['SPARK_EXECUTOR_MEMORY'], s['SPARK_DRIVER_MEMORY']) == ('6', '5g', '2g')
