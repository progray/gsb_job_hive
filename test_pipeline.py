"""
分布式 Pipeline 功能测试脚本（顺序执行版）
"""
from job_hive.queue import RedisQueue
from job_hive import HiveWork, Job, Pipeline

# 创建 HiveWork 实例
work = HiveWork(queue=RedisQueue(name="pipeline_test", host='192.168.11.157', password='yunhai'))


@work.delay_task()
def add_one(x):
    """给输入值加1"""
    print(f'[Worker] add_one: input={x}, type={type(x)}')
    result = x + 1
    print(f'[Worker] add_one: output={result}')
    return result


@work.delay_task()
def multiply_by_two(x):
    """将输入值乘以2"""
    print(f'[Worker] multiply_by_two: input={x}, type={type(x)}')
    result = x * 2
    print(f'[Worker] multiply_by_two: output={result}')
    return result


@work.delay_task()
def to_string(x):
    """将输入值转换为字符串"""
    print(f'[Worker] to_string: input={x}, type={type(x)}')
    result = f"result: {x}"
    print(f'[Worker] to_string: output={result}')
    return result


if __name__ == '__main__':
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == 'worker':
        # 启动 worker 模式
        print("=" * 50)
        print("启动 Worker 处理任务")
        print("=" * 50)
        work.work(result_ttl=300)
    else:
        # 提交 pipeline 任务
        print("=" * 50)
        print("测试分布式 Pipeline（顺序执行版）")
        print("=" * 50)
        
        # 创建 pipeline
        pipeline = Pipeline(
            add_one(0),         # 第一个任务
            multiply_by_two(0), # 第二个任务
            to_string(0),       # 第三个任务
        )
        
        print(f"Pipeline 创建成功: {pipeline}")
        print(f"Pipeline ID: {pipeline.pipeline_id}")
        print(f"Pipeline 中的任务数量: {len(pipeline)}")
        
        # 打印每个任务的元数据
        for i, job in enumerate(pipeline.jobs):
            print(f"  Job {i}: {job.job_id}")
            print(f"    - pipeline_index: {job._pipeline_index}")
            print(f"    - total_jobs: {job._total_jobs}")
        
        # 提交 pipeline，初始输入为 5
        # 预期执行流程: 5 -> add_one(5) = 6 -> multiply_by_two(6) = 12 -> to_string(12) = "result: 12"
        print("\n" + "=" * 50)
        print("提交 Pipeline")
        print("=" * 50)
        work.pipeline_commit(pipeline, initial_input=5)
        print(f"Pipeline 提交成功，初始输入: 5")
        print(f"预期执行流程: 5 -> +1 = 6 -> *2 = 12 -> to_string = 'result: 12'")
        print(f"\n注意：只有第一个任务已入队，后续任务将在前一个完成后自动入队")
        
        print("\n请运行: python test_pipeline.py worker")
