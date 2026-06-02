from dagster import asset, AssetExecutionContext, MetadataValue, AssetCheckResult, Output, AssetCheckSpec, DailyPartitionsDefinition, BackfillPolicy
from pandas import DataFrame
from datetime import datetime
from inzhenerka_dagster.resources import ScootersResource

DAILY_PARTITIONS = DailyPartitionsDefinition(start_date='2023-06-01', end_date='2023-08-30')


@asset(
    io_manager_key='postgres_pandas_io_manager',
    metadata={
        'partition_expr': 'timestamp::date',
        'columns': {
            'user_id': 'INT',
            'timestamp': 'TIMESTAMP',
            'type_id': 'INT'
        }
    },
    partitions_def=DAILY_PARTITIONS,
    backfill_policy=BackfillPolicy.single_run(),
    check_specs=[AssetCheckSpec(name='events_null_check', asset='events')]
)
def events(context: AssetExecutionContext, scooters_api: ScootersResource):
    context.log.info('Materializing events')
    df = scooters_api.get_events(context)
    context.log.info(f'Materialized {len(df)} rows of raw events data.')
    context.add_output_metadata(metadata={'rows': MetadataValue.int(len(df))}, output_name='result')
    agg_df = df.groupby('type_id').agg(len).reset_index()
    context.add_output_metadata(metadata={'aggregated': MetadataValue.md(agg_df.to_markdown())}, output_name='result')
    yield Output(value=df)

    null_rows = df['user_id'].isna().sum()
    yield AssetCheckResult(passed=bool(null_rows == 0))


@asset(
    io_manager_key='postgres_pandas_io_manager',
    metadata={
        'columns': {
            'id': 'INT PRIMARY KEY',
            'first_name': 'TEXT',
            'last_name': 'TEXT',
            'phone': 'TEXT',
            'sex': 'TEXT',
            'birth_date': 'DATE'
        }
    }
)
def users(context: AssetExecutionContext, scooters_api: ScootersResource):
    context.log.info('Materializing users')
    df = scooters_api.get_users(context)
    context.log.info(f'Materialized {len(df)} rows of users data.')
    context.add_output_metadata(metadata={'rows': MetadataValue.int(len(df))}, output_name='result')
    yield Output(value=df)


@asset(
    io_manager_key='postgres_pandas_io_manager',
    metadata={
        'partition_expr': 'started_at::date',
        'columns': {
            'id': 'INT PRIMARY KEY',
            'user_id': 'INT',
            'scooter_hw_id': 'TEXT',
            'started_at': 'TIMESTAMP WITH TIME ZONE',
            'finished_at': 'TIMESTAMP WITH TIME ZONE',
            'start_lat': 'FLOAT',
            'start_lon': 'FLOAT',
            'finish_lat': 'FLOAT',
            'finish_lon': 'FLOAT',
            'distance': 'FLOAT',
            'price': 'INT'
        }
    },
    partitions_def=DAILY_PARTITIONS,
    backfill_policy=BackfillPolicy.single_run()
)
def trips(context: AssetExecutionContext, scooters_api: ScootersResource):
    context.log.info('Materializing trips')
    df = scooters_api.get_trips(context)
    context.log.info(f'Materialized {len(df)} rows of trips data.')
    context.add_output_metadata(metadata={'rows': MetadataValue.int(len(df))}, output_name='result')
    yield Output(value=df)


try:
    from dagster_dbt import dbt_assets, DbtCliResource
    from json import dumps

    dbt_resource = DbtCliResource(project_dir='dbt-scooters', profiles_dir='dbt-scooters')
    dbt_parse_invocation = dbt_resource.cli(["parse"]).wait()
    dbt_manifest_path = dbt_parse_invocation.target_path.joinpath("manifest.json")

    @dbt_assets(
        manifest=dbt_manifest_path,
        exclude='events_clean'
    )
    def dbt_regular_models(context: AssetExecutionContext, dbt: DbtCliResource):
        yield from dbt.cli(['build'], context=context).stream()

    @dbt_assets(
        manifest=dbt_manifest_path,
        select='events_clean',
        partitions_def=DAILY_PARTITIONS,
    )
    def dbt_partitioned_models(context: AssetExecutionContext, dbt: DbtCliResource):
        partition_key = context.partition_key
        yield from dbt.cli(['build', '--vars', dumps({'date': partition_key})], context=context).stream()

    DBT_ASSETS = [dbt_regular_models, dbt_partitioned_models]

except ImportError:
    DBT_ASSETS = []
