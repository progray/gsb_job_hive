import pickle
import uuid
from typing import TYPE_CHECKING, List, Optional, Any, Tuple

from job_hive.utils import as_string

if TYPE_CHECKING:
    from job_hive import Job
    from job_hive.queue import RedisQueue


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    Jobs are executed sequentially, with each job receiving the result of the previous job as its argument.
    """

    def __init__(self, *args: 'Job') -> None:
        self.pipeline_id = str(uuid.uuid4())
        self._jobs: List['Job'] = list(args)
        self._locked = False
        self._initial_args: Tuple = ()
        self._initial_kwargs: dict = {}
        for i, job in enumerate(self._jobs):
            job.query['pipeline_id'] = self.pipeline_id
            job.query['pipeline_position'] = i
            job.query['pipeline_total'] = len(self._jobs)

    def set_initial_input(self, *args, **kwargs):
        """
        Set the initial input for the first job in the pipeline.
        """
        self._initial_args = args
        self._initial_kwargs = kwargs
        if self._jobs:
            self._jobs[0]._args = args
            self._jobs[0]._kwargs = kwargs

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        position = len(self._jobs)
        self._jobs.append(delay_job)
        delay_job.query['pipeline_id'] = self.pipeline_id
        delay_job.query['pipeline_position'] = position
        delay_job.query['pipeline_total'] = len(self._jobs)
        for job in self._jobs:
            job.query['pipeline_total'] = len(self._jobs)

    @property
    def jobs(self):
        return self._jobs

    @property
    def first_job(self) -> Optional['Job']:
        if self._jobs:
            return self._jobs[0]
        return None

    @property
    def last_job(self) -> Optional['Job']:
        if self._jobs:
            return self._jobs[-1]
        return None

    @property
    def lock(self):
        return self._locked

    def get_job_by_position(self, position: int) -> Optional['Job']:
        """
        Returns the job at the given position.
        """
        if 0 <= position < len(self._jobs):
            return self._jobs[position]
        return None

    def get_next_job_index(self, job: 'Job') -> Optional[int]:
        position = job.query.get('pipeline_position', 0)
        if position + 1 < len(self._jobs):
            return position + 1
        return None

    def is_last_job(self, job: 'Job') -> bool:
        position = job.query.get('pipeline_position', 0)
        return position == len(self._jobs) - 1

    def prepare_next_job(self, current_job: 'Job', result: Any) -> Optional['Job']:
        """
        Prepares the next job in the pipeline with the result of the current job.
        Returns the next job if there is one, None otherwise.
        """
        next_index = self.get_next_job_index(current_job)
        if next_index is None:
            return None
        
        next_job = self._jobs[next_index]
        next_job._args = (result,)
        next_job._kwargs = {}
        return next_job

    def apply_result_to_next_job(self, current_job: 'Job', result: Any, queue: 'RedisQueue') -> bool:
        """
        For distributed execution: Apply the result of the current job to the next job
        and enqueue it. This method handles the Redis-based pipeline execution.
        """
        next_index = self.get_next_job_index(current_job)
        if next_index is None:
            return False
        
        next_job = self._jobs[next_index]
        next_job._args = (result,)
        next_job._kwargs = {}
        
        job_key = f"hive:job:{next_job.job_id}"
        queue.conn.hset(
            job_key,
            mapping={
                "args": pickle.dumps(next_job._args),
                "kwargs": pickle.dumps(next_job._kwargs),
            }
        )
        queue.conn.rpush(queue._queue_name, next_job.job_id)
        return True

    def store_jobs(self, queue: 'RedisQueue') -> None:
        """
        Store all jobs in the pipeline to the queue for distributed execution.
        Only the first job is enqueued; subsequent jobs will be enqueued after previous completes.
        """
        pipeline_key = f"hive:pipeline:{self.pipeline_id}"
        for i, job in enumerate(self._jobs):
            job.query['created_at'] = job.created_at
            queue.conn.hset(
                name=f"hive:job:{job.job_id}",
                mapping=job.dumps()
            )
            queue.conn.hset(pipeline_key, f"job_{i}", job.job_id)
        queue.enqueue(self.first_job)

    def execute(self, initial_result: Any = None) -> Any:
        """
        Execute the pipeline synchronously (for testing or non-distributed use).
        Passes the result of each job to the next job.
        Returns the result of the last job.
        """
        result = initial_result
        for i, job in enumerate(self._jobs):
            if i == 0 and result is None:
                result = job()
            else:
                job._args = (result,)
                job._kwargs = {}
                result = job()
        return result

    def __enter__(self):
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self):
        return len(self._jobs)

    def __repr__(self):
        return f"Pipeline(pipeline_id={self.pipeline_id}, jobs={self._jobs})"

    @staticmethod
    def enqueue_next_from_redis(pipeline_id: str, next_position: int, result: Any, queue: 'RedisQueue') -> bool:
        """
        Static method for distributed execution: Enqueue the next job in a pipeline
        using only the pipeline_id stored in Redis.
        
        This is called from worker processes that only have access to job.pipeline_id.
        
        Args:
            pipeline_id: The pipeline identifier
            next_position: The position of the next job to execute
            result: The result from the previous job to pass as argument
            queue: The RedisQueue instance
            
        Returns:
            True if a job was enqueued, False otherwise
        """
        pipeline_key = f"hive:pipeline:{pipeline_id}"
        next_job_id = queue.conn.hget(pipeline_key, f"job_{next_position}")
        if not next_job_id:
            return False
        
        next_job_id = as_string(next_job_id)
        next_job_key = f"hive:job:{next_job_id}"
        
        queue.conn.hset(
            next_job_key,
            mapping={
                "args": pickle.dumps((result,)),
                "kwargs": pickle.dumps({}),
            }
        )
        queue.conn.rpush(queue._queue_name, next_job_id)
        return True
