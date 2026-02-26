import time
import traceback
from concurrent.futures import ProcessPoolExecutor
from functools import wraps
from typing import TYPE_CHECKING, Optional, Any

from job_hive.core import Status
from job_hive.job import Job
from job_hive.logger import LiveLogger
from job_hive.utils import get_now
from job_hive.pipeline import PipelineManager

if TYPE_CHECKING:
    from job_hive.queue import RedisQueue
    from job_hive import Group
    from job_hive import Pipeline


class HiveWork:
    def __init__(self, queue: 'RedisQueue'):
        self.logger: Optional[LiveLogger] = None
        self._queue = queue
        self._process_pool: Optional[ProcessPoolExecutor] = None

    def push(self, func, *args, **kwargs) -> str:
        job = Job(func, *args, **kwargs)
        self._queue.enqueue(job)
        return job.job_id

    def pop(self) -> Optional['Job']:
        return self._queue.dequeue()

    def work(self, prefetching: int = 1, waiting: int = 3, concurrent: int = 1, result_ttl: int = 24 * 60 * 60):
        self.logger = LiveLogger()
        self.logger.info(r"""
   $$$$$\  $$$$$$\  $$$$$$$\          $$\   $$\ $$$$$$\ $$\    $$\ $$$$$$$$\ 
   \__$$ |$$  __$$\ $$  __$$\         $$ |  $$ |\_$$  _|$$ |   $$ |$$  _____|
      $$ |$$ /  $$ |$$ |  $$ |        $$ |  $$ |  $$ |  $$ |   $$ |$$ |      
      $$ |$$ |  $$ |$$$$$$$\ |$$$$$$\ $$$$$$$$ |  $$ |  \$$\  $$  |$$$$$\    
$$\   $$ |$$ |  $$ |$$  __$$\ \______|$$  __$$ |  $$ |   \$$\$$  / $$  __|   
$$ |  $$ |$$ |  $$ |$$ |  $$ |        $$ |  $$ |  $$ |    \$$$  /  $$ |      
\$$$$$$  | $$$$$$  |$$$$$$$  |        $$ |  $$ |$$$$$$\    \$  /   $$$$$$$$\ 
 \______/  \______/ \_______/         \__|  \__|\______|    \_/    \________|

prefetching: {}
waiting: {}
concurrent: {}
result ttl: {}
Started work...
""".format(prefetching, waiting, concurrent, result_ttl))
        self._process_pool = ProcessPoolExecutor(max_workers=concurrent)
        pipeline_manager = PipelineManager(self._queue.conn, ttl=result_ttl)
        run_jobs = {}
        while True:
            if len(run_jobs) >= prefetching:
                flush_jobs = {}
                for job_id, (future, job) in run_jobs.items():
                    if not future.done():
                        flush_jobs[job_id] = (future, job)
                        continue
                    job.query["ended_at"] = get_now()
                    try:
                        result = future.result()
                        job.query["result"] = str(result)
                        job.query["status"] = Status.SUCCESS.value
                        self.logger.info(f"Successes job: {job.job_id}")
                        self._queue.ttl(job.job_id, result_ttl)

                        # 处理 pipeline 任务：存储结果并入队下一个
                        if getattr(job, '_is_pipeline_job', False):
                            self._handle_pipeline_job_success(job, result, pipeline_manager)

                    except Exception as e:
                        job.query["error"] = "{}\n{}".format(e, traceback.format_exc())
                        job.query["status"] = Status.FAILURE.value
                        self.logger.error(f"Failures job: {job.job_id}")

                        # 处理 pipeline 任务失败
                        if getattr(job, '_is_pipeline_job', False):
                            self._handle_pipeline_job_failure(job, pipeline_manager)

                    finally:
                        self._queue.update_status(job)
                run_jobs = flush_jobs
            else:
                job = self.pop()
                if job is None:
                    time.sleep(waiting)
                    continue

                self.logger.info(f"Started job: {job.job_id}")
                
                # 对于 pipeline 任务，获取输入数据
                if getattr(job, '_is_pipeline_job', False):
                    input_data = pipeline_manager.get_input_for_job(
                        job._pipeline_id, job._pipeline_index
                    )
                    future = self._process_pool.submit(job.execute_with_input, input_data)
                else:
                    future = self._process_pool.submit(job)
                    
                run_jobs[job.job_id] = (future, job)
                self._queue.update_status(job)

    def _handle_pipeline_job_success(self, job: 'Job', result: Any, pipeline_manager: PipelineManager):
        """
        处理 pipeline 任务成功：存储结果并入队下一个任务
        """
        # 存储当前任务结果
        pipeline_manager.store_result(job._pipeline_id, job._pipeline_index, result)
        
        # 检查是否还有下一个任务
        next_index = job._pipeline_index + 1
        if next_index < job._total_jobs:
            # 入队下一个任务
            next_job = self._get_pipeline_job(job._pipeline_id, next_index)
            if next_job:
                self._queue.enqueue(next_job)
                self.logger.info(f"Enqueued next pipeline job: {next_job.job_id} (index {next_index})")
        else:
            # 最后一个任务完成
            pipeline_manager.complete_pipeline(job._pipeline_id, result)
            self.logger.info(f"Pipeline {job._pipeline_id} completed successfully")

    def _handle_pipeline_job_failure(self, job: 'Job', pipeline_manager: PipelineManager):
        """
        处理 pipeline 任务失败
        """
        pipeline_manager.fail_pipeline(job._pipeline_id)
        self.logger.error(f"Pipeline {job._pipeline_id} failed at job index {job._pipeline_index}")

    def _get_pipeline_job(self, pipeline_id: str, index: int) -> Optional['Job']:
        """
        从 Redis 获取 pipeline 中的指定 job
        """
        # 从 pipeline 存储中获取 job 数据
        job_key = f"hive:pipeline:job:{pipeline_id}:{index}"
        job_data = self._queue.conn.get(job_key)
        if job_data:
            import pickle
            return pickle.loads(job_data)
        return None

    def get_job(self, job_id: str) -> Optional['Job']:
        return self._queue.get_job(job_id)

    def wait(self, job_id: str) -> Optional['Job']:
        while True:
            job: Job = self.get_job(job_id)
            if job is None: return None
            if job.status in (Status.SUCCESS, Status.FAILURE):
                return job
            time.sleep(5)

    def task(self):
        def decorator(func):
            @wraps(func)
            def wrapper(*args, **kwargs) -> str:
                return self.push(func, *args, **kwargs)

            return wrapper

        return decorator

    def delay_task(self):
        def decorator(func):
            @wraps(func)
            def wrapper(*args, **kwargs) -> 'Job':
                job = Job(func, *args, **kwargs)
                return job

            return wrapper

        return decorator

    def group_commit(self, group: 'Group'):
        """
        Commit a group of jobs to the queue.
        """
        with group:
            self._queue.enqueue(*group.jobs)
        return group

    def pipeline_commit(self, pipeline: 'Pipeline', initial_input: Any = None, result_ttl: int = None):
        """
        Commit a pipeline of jobs to the queue.
        Only the first job is enqueued initially. Subsequent jobs are enqueued
        after the previous job completes successfully.

        Args:
            pipeline: The pipeline containing jobs to execute
            initial_input: The initial input for the first job in the pipeline
            result_ttl: TTL for pipeline results in seconds
        """
        with pipeline:
            pipeline.initial_input = initial_input

            # 创建 PipelineManager
            pipeline_manager = PipelineManager(self._queue.conn, ttl=result_ttl)

            # 初始化 pipeline 状态
            pipeline_manager.create_pipeline(pipeline)

            # 将所有 jobs 序列化存储到 Redis（但不入队）
            import pickle
            for i, job in enumerate(pipeline.jobs):
                job_key = f"hive:pipeline:job:{pipeline.pipeline_id}:{i}"
                self._queue.conn.setex(
                    job_key, 
                    result_ttl or PipelineManager.DEFAULT_TTL,
                    pickle.dumps(job)
                )

            # 只入队第一个任务
            if pipeline.jobs:
                first_job = pipeline.jobs[0]
                self._queue.enqueue(first_job)
                self.logger.info(f"Pipeline {pipeline.pipeline_id} started, first job enqueued")

        return pipeline

    def __len__(self) -> int:
        return self._queue.size

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._process_pool is None:
            return
        self._process_pool.shutdown()

    def __enter__(self):
        return self

    def __del__(self):
        if self._process_pool is None:
            return
        self._process_pool.shutdown()

    def __repr__(self):
        return f"<HiveWork queue={self._queue}>"
