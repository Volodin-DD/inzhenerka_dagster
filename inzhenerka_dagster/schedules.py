from dagster import build_schedule_from_partitioned_job
from inzhenerka_dagster.jobs import pipeline_job

pipeline_schedule = build_schedule_from_partitioned_job(
    name='pipeline_schedule',
    job=pipeline_job,
    minute_of_hour=0,
    hour_of_day=1
)
