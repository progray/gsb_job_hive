import pickle
import uuid
from typing import TYPE_CHECKING, Any, Optional, List

from job_hive.core import Status
from job_hive.utils import get_now

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    Jobs are enqueued one by one after the previous job completes.
    """

    def __init__(self, *args: 'Job') -> None:
        self._pipeline_id = str(uuid.uuid4())
        self._jobs: List['Job'] = list(args)
        self._locked = False
        self._initial_input: Any = None
        
        # 为每个 job 设置 pipeline 相关的元数据
        for i, job in enumerate(self._jobs):
            job._pipeline_id = self._pipeline_id
            job._pipeline_index = i
            job._is_pipeline_job = True
            job._total_jobs = len(self._jobs)

    def add_task(self, job: 'Job'):
        """Adds a job to the pipeline."""
        job._pipeline_id = self._pipeline_id
        job._pipeline_index = len(self._jobs)
        job._is_pipeline_job = True
        job._total_jobs = len(self._jobs) + 1
        # 更新所有任务的 total_jobs
        for j in self._jobs:
            j._total_jobs = job._total_jobs
        self._jobs.append(job)

    @property
    def jobs(self) -> List['Job']:
        return self._jobs

    @property
    def pipeline_id(self) -> str:
        return self._pipeline_id

    @property
    def lock(self) -> bool:
        return self._locked

    @property
    def initial_input(self) -> Any:
        return self._initial_input

    @initial_input.setter
    def initial_input(self, value: Any):
        self._initial_input = value

    def get_job_at(self, index: int) -> Optional['Job']:
        """Get job at specific index."""
        if 0 <= index < len(self._jobs):
            return self._jobs[index]
        return None

    def __enter__(self):
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self) -> int:
        return len(self._jobs)

    def __repr__(self):
        return f"Pipeline(id={self._pipeline_id}, jobs={len(self._jobs)})"


class PipelineManager:
    """
    Simplified pipeline state management with TTL support.
    """
    
    PIPELINE_KEY_PREFIX = "hive:pipeline"
    PIPELINE_RESULT_PREFIX = "hive:pipeline:result"
    DEFAULT_TTL = 24 * 60 * 60  # 24 hours
    
    def __init__(self, redis_conn, ttl: int = None):
        self._conn = redis_conn
        self._ttl = ttl or self.DEFAULT_TTL
    
    def _get_pipeline_key(self, pipeline_id: str) -> str:
        return f"{self.PIPELINE_KEY_PREFIX}:{pipeline_id}"
    
    def _get_result_key(self, pipeline_id: str, job_index: int) -> str:
        return f"{self.PIPELINE_RESULT_PREFIX}:{pipeline_id}:{job_index}"
    
    def create_pipeline(self, pipeline: Pipeline):
        """Initialize pipeline state in Redis."""
        pipeline_key = self._get_pipeline_key(pipeline.pipeline_id)
        # Simple state: current_index and initial_input
        self._conn.hset(pipeline_key, "current_index", "0")
        self._conn.hset(pipeline_key, "total_jobs", str(len(pipeline.jobs)))
        self._conn.hset(pipeline_key, "status", Status.PENDING.value)
        self._conn.hset(pipeline_key, "created_at", get_now())
        
        # Store initial input
        result_key = self._get_result_key(pipeline.pipeline_id, -1)
        self._conn.setex(result_key, self._ttl, pickle.dumps(pipeline.initial_input))
        
        # Set TTL on pipeline key
        self._conn.expire(pipeline_key, self._ttl)
    
    def get_current_index(self, pipeline_id: str) -> int:
        """Get the index of the next job to execute."""
        pipeline_key = self._get_pipeline_key(pipeline_id)
        index = self._conn.hget(pipeline_key, "current_index")
        return int(index) if index else 0
    
    def increment_index(self, pipeline_id: str) -> int:
        """Increment current index and return new value."""
        pipeline_key = self._get_pipeline_key(pipeline_id)
        return self._conn.hincrby(pipeline_key, "current_index", 1)
    
    def get_input_for_job(self, pipeline_id: str, job_index: int) -> Any:
        """Get input data for a job (result of previous job or initial input)."""
        result_key = self._get_result_key(pipeline_id, job_index - 1)
        data = self._conn.get(result_key)
        if data is None:
            return None
        return pickle.loads(data)
    
    def store_result(self, pipeline_id: str, job_index: int, result: Any):
        """Store job result with TTL."""
        result_key = self._get_result_key(pipeline_id, job_index)
        self._conn.setex(result_key, self._ttl, pickle.dumps(result))
    
    def complete_pipeline(self, pipeline_id: str, final_result: Any):
        """Mark pipeline as completed."""
        pipeline_key = self._get_pipeline_key(pipeline_id)
        self._conn.hset(pipeline_key, "status", Status.SUCCESS.value)
        self._conn.hset(pipeline_key, "ended_at", get_now())
        # Store final result reference
        result_key = self._get_result_key(pipeline_id, "final")
        self._conn.setex(result_key, self._ttl, pickle.dumps(final_result))
    
    def fail_pipeline(self, pipeline_id: str):
        """Mark pipeline as failed."""
        pipeline_key = self._get_pipeline_key(pipeline_id)
        self._conn.hset(pipeline_key, "status", Status.FAILURE.value)
        self._conn.hset(pipeline_key, "ended_at", get_now())
    
    def get_pipeline_status(self, pipeline_id: str) -> Optional[str]:
        """Get pipeline status."""
        pipeline_key = self._get_pipeline_key(pipeline_id)
        status = self._conn.hget(pipeline_key, "status")
        return status.decode() if status else None
    
    def cleanup_pipeline(self, pipeline_id: str):
        """Clean up all pipeline data."""
        pipeline_key = self._get_pipeline_key(pipeline_id)
        total_jobs = self._conn.hget(pipeline_key, "total_jobs")
        
        # Delete all result keys
        if total_jobs:
            for i in range(-1, int(total_jobs) + 1):
                self._conn.delete(self._get_result_key(pipeline_id, i))
            self._conn.delete(self._get_result_key(pipeline_id, "final"))
        
        # Delete pipeline key
        self._conn.delete(pipeline_key)
