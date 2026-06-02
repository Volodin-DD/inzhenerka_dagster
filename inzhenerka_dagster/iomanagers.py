from dagster import ConfigurableIOManager, OutputContext, InputContext
from pandas import DataFrame, read_sql_query
from sqlalchemy import create_engine, Engine, inspect, text


class PostgresqPandasIOManager(ConfigurableIOManager):
    host: str
    port: int
    user: str
    password: str
    dbname: str

    def _get_engine(self, context: OutputContext | InputContext) -> Engine:
        context.log.debug(f"Getting engine for postgresql://{self.user}:[SUPASECRET]@{self.host}:{self.port}/{self.dbname}")
        return create_engine(
            f'postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.dbname}'
        )

    def handle_output(self, context: OutputContext, obj: DataFrame):
        table_name = '_'.join(context.asset_key.path)
        context.log.info(f"Handling output for table {table_name}")
        inspector = inspect(self._get_engine(context))

        with self._get_engine(context).begin() as conn:
            if inspector.has_table(table_name):
                if context.has_asset_partitions:
                    assert 'partition_expr' in context.definition_metadata, context.log.error("No partition_expr in metadata")
                    partition_expr = context.definition_metadata.get('partition_expr')
                    delete_query = text(f"DELETE FROM {table_name} WHERE {partition_expr} = '{context.partition_key}'")
                    context.log.info(f"Deleting rows from {table_name} where {partition_expr} = {context.partition_key}")
                    conn.execute(delete_query)
                else:
                    drop_query = text(f"DROP TABLE IF EXISTS {table_name}")
                    context.log.info(f"Dropping table {table_name}")
                    conn.execute(drop_query)
            if not inspector.has_table(table_name):
                assert 'columns' in context.definition_metadata, context.log.error("No columns in metadata")
                columns = context.definition_metadata.get('columns')
                create_query = text(f"CREATE TABLE {table_name} ({', '.join([f'{name} {type}' for name, type in columns.items()])})")
                context.log.info(f"Creating table {table_name}")
                conn.execute(create_query)

        context.log.info(f"Inserting data into table {table_name}")
        obj.to_sql(table_name, self._get_engine(context), if_exists='append', index=False)

    def load_input(self, context: InputContext) -> DataFrame:
        table_name = '_'.join(context.asset_key.path)
        context.log.info(f"Loading input from table {table_name}")
        inspector = inspect(self._get_engine(context))

        if not inspector.has_table(table_name):
            context.log.error(f"Table {table_name} does not exist")
            raise ValueError(f"Table {table_name} does not exist")

        if context.has_asset_partitions:
            partition_expr = context.upstream_output.definition_metadata.get('partition_expr')
            context.log.info(f"Loading partition {context.partition_key} from {table_name} on {partition_expr}")
            query = text(f"SELECT * FROM {table_name} WHERE {partition_expr} = '{context.partition_key}'")
        else:
            context.log.info(f"Loading all data from {table_name}")
            query = text(f"SELECT * FROM {table_name}")

        return read_sql_query(query, self._get_engine(context))
