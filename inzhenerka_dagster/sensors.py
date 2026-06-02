from dagster import sensor, SensorEvaluationContext, RunRequest
from requests import get
import os

from inzhenerka_dagster.jobs import users_job


@sensor(
    job=users_job,
    minimum_interval_seconds=60
)
def users_sensor(context: SensorEvaluationContext):
    response = get(
        'https://inzhenerka-scooters-rest-api.fly.dev/users',
        headers={'token': os.environ['SCOOTERS_API_KEY']}
    )
    users = response.json()
    latest_id = max(user['id'] for user in users)

    cursor = int(context.cursor) if context.cursor else 0

    if latest_id > cursor:
        context.update_cursor(str(latest_id))
        yield RunRequest(run_key=str(latest_id))
