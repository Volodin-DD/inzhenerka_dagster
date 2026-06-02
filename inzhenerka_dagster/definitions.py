from dagster import Definitions, load_assets_from_modules, load_asset_checks_from_modules, EnvVar
from inzhenerka_dagster import assets
from inzhenerka_dagster.resources import ScootersResource, PostgresResource, TelegramResource
from inzhenerka_dagster.iomanagers import PostgresqPandasIOManager
from inzhenerka_dagster.jobs import pipeline_job, users_job
from inzhenerka_dagster.schedules import pipeline_schedule
from inzhenerka_dagster.sensors import users_sensor
from inzhenerka_dagster.graph import user_cleanup_job

all_assets = load_assets_from_modules([assets])
all_checks = load_asset_checks_from_modules([assets])

resources = {
    'scooters_api': ScootersResource(api_key=EnvVar('SCOOTERS_API_KEY')),
    'postgres_pandas_io_manager': PostgresqPandasIOManager(
        host=EnvVar('POSTGRES_HOST'),
        port=int(EnvVar('POSTGRES_PORT').get_value()),
        user=EnvVar('POSTGRES_USER'),
        password=EnvVar('POSTGRES_PASSWORD'),
        dbname=EnvVar('POSTGRES_DBNAME')
    ),
    'postgres': PostgresResource(
        host=EnvVar('POSTGRES_HOST'),
        port=int(EnvVar('POSTGRES_PORT').get_value()),
        user=EnvVar('POSTGRES_USER'),
        password=EnvVar('POSTGRES_PASSWORD'),
        dbname=EnvVar('POSTGRES_DBNAME')
    ),
    'telegram': TelegramResource(
        token=EnvVar('TELEGRAM_BOT_TOKEN'),
        chat_id=EnvVar('TELEGRAM_CHAT_ID')
    )
}

try:
    from dagster_dbt import DbtCliResource
    resources['dbt'] = DbtCliResource(
        project_dir='dbt-scooters',
        profiles_dir='dbt-scooters'
    )
except ImportError:
    pass

definitions = Definitions(
    assets=all_assets,
    asset_checks=all_checks,
    jobs=[pipeline_job, users_job, user_cleanup_job],
    schedules=[pipeline_schedule],
    sensors=[users_sensor],
    resources=resources
)
