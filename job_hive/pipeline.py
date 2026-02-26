import uuid
from typing import TYPE_CHECKING, Any, Optional

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    Each job's output becomes the input of the next job.
    """

    def __init__(self, *args: 'Job') -> None:
        if len(args) < 1:
            raise ValueError("Pipeline requires at least one job")
        self._jobs = list(args)
        self._locked = False
        self._result: Any = None
        self._pipeline_id: str = str(uuid.uuid4())
        self._setup_jobs()

    def _setup_jobs(self):
        """
        Setup pipeline metadata for each job.
        """
        for index, job in enumerate(self._jobs):
            job._pipeline_id = self._pipeline_id
            job._pipeline_step = index

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        delay_job._pipeline_id = self._pipeline_id
        delay_job._pipeline_step = len(self._jobs)
        self._jobs.append(delay_job)

    @property
    def jobs(self):
        return self._jobs

    @property
    def lock(self):
        return self._locked

    @property
    def result(self) -> Any:
        return self._result

    @result.setter
    def result(self, value: Any):
        self._result = value

    @property
    def pipeline_id(self) -> str:
        return self._pipeline_id

    def get_next_job(self, current_step: int) -> Optional['Job']:
        """
        Get the next job in the pipeline after the given step.
        Returns None if there is no next job.
        """
        next_step = current_step + 1
        if next_step >= len(self._jobs):
            return None
        return self._jobs[next_step]

    def is_last_step(self, step: int) -> bool:
        """
        Check if the given step is the last step in the pipeline.
        """
        return step == len(self._jobs) - 1

    def set_initial_input(self, *args, **kwargs):
        """
        Set the initial input for the first job in the pipeline.
        """
        if len(self._jobs) > 0:
            self._jobs[0]._args = args
            self._jobs[0]._kwargs = kwargs
        return self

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
        return f"Pipeline(id={self._pipeline_id}, jobs={self._jobs})"
