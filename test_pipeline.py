import sys
import importlib.util

def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module

core = load_module('job_hive.core', 'job_hive/core.py')
job_module = load_module('job_hive.job', 'job_hive/job.py')
pipeline_module = load_module('job_hive.pipeline', 'job_hive/pipeline.py')

Job = job_module.Job
Pipeline = pipeline_module.Pipeline

def add_one(x):
    return x + 1

def double(x):
    return x * 2

def to_str(x):
    return f'Result: {x}'

print("=== Test 1: Basic pipeline with initial args ===")
job1 = Job(add_one, 5)
job2 = Job(double)
job3 = Job(to_str)

pipeline = Pipeline(job1, job2, job3)
result = pipeline.execute()
print(f'Result: {result}')
print(f'Expected: Result: 12')
assert result == 'Result: 12', f"Test 1 failed: {result}"
print()

print("=== Test 2: Pipeline with execute initial_result ===")
pipeline2 = Pipeline(Job(double), Job(to_str))
result2 = pipeline2.execute(10)
print(f'Result: {result2}')
print(f'Expected: Result: 20')
assert result2 == 'Result: 20', f"Test 2 failed: {result2}"
print()

print("=== Test 3: set_initial_input ===")
job_a = Job(add_one)
job_b = Job(double)
job_c = Job(to_str)

pipeline3 = Pipeline(job_a, job_b, job_c)
pipeline3.set_initial_input(100)
result3 = pipeline3.execute()
print(f'Result: {result3}')
print(f'Expected: Result: 202')
assert result3 == 'Result: 202', f"Test 3 failed: {result3}"
print()

print("=== Test 4: Pipeline helper methods ===")
print(f'first_job: {pipeline.first_job}')
print(f'last_job: {pipeline.last_job}')
print(f'len: {len(pipeline)}')
print(f'jobs: {pipeline.jobs}')
print()

print("=== Test 5: prepare_next_job and is_last_job ===")
test_job = Job(add_one)
test_pipeline = Pipeline(test_job, Job(double), Job(to_str))
print(f'is_last_job(test_job): {test_pipeline.is_last_job(test_job)}')
assert test_pipeline.is_last_job(test_job) == False
next_job = test_pipeline.prepare_next_job(test_job, 10)
print(f'prepare_next_job result: {next_job}')
assert next_job is not None
print(f'next_job._args: {next_job._args}')
assert next_job._args == (10,)
print()

print("=== Test 6: Pipeline meta data ===")
print(f'pipeline_id: {pipeline.pipeline_id}')
for i, job in enumerate(pipeline.jobs):
    print(f'  job[{i}] pipeline_position: {job.query.get("pipeline_position")}')
print()

print("=== All tests passed! ===")
