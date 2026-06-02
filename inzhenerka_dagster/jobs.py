from dagster import define_asset_job
from inzhenerka_dagster.assets import events, trips, users, DBT_ASSETS, DAILY_PARTITIONS

pipeline_job = define_asset_job(
    name='pipeline_job',
    selection=[events, trips, *DBT_ASSETS],
    partitions_def=DAILY_PARTITIONS
)

users_job = define_asset_job(
    name='users_job',
    selection=[users]
)
