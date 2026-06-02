### Что такое dbt?

Если вы не знает, что такое dbt (data build tool), то советую обратить внимание на [курс](https://inzhenerka.tech/dbt) Инженерки. Возвращайтесь к этому уроку после прохождения курса.

Коротко: dbt де факто в современном мире работы с данными уже стндарт декларирования преобразований внутри хранилища данных. То есть это буква T в ELT (extract, load, transform). Ключевое здесь в том, что dbt работает внутри одного хранилища данных и не отвечает за работу с данынми вне его.

Интегрируя dbt проект в dagster вы получаете data pipeline полного цикла. От загрузки в харинилще извне, до создания витрин. С lineage, тестами и алёртами.

При этом dbt интегрируется в dagster достаточно легко и библиотек поддерживается командой dagster. То есть последние изменения в dagster скорее всего не поломают эту интеграцию.

У нас есть готовый [dbt проект](https://github.com/Inzhenerka/dbt-scooters) с того же курса от Инженерки, давайте его и загрузим. Но для начала небольшой рекап по всему нашему прошлому проекту. Я опишу каждый файл и напомню, что там происходит.

### Рекап

Итак, наш проект выглядит примерно следующим образом

```
inzhenerka_dagster/
├── inzhenerka_dagster/
│   ├── __init__.py
│   ├── assets.py
│   ├── resources.py
│   ├── iomanagers.py
│   ├── jobs.py
│   ├── hooks.py
│   ├── ops.py
│   ├── graphs.py
│   ├── schedules.py
├── pyproject.toml
├── requirements.txt
├── setup.cfg
└── setup.py
```

Многие из этих файлов созданы автоматически при инициализации dagster проекта. Но я опишу здесь все 13 файлов. Начнём с корневых.

`requirements.txt` - файл с описанием необходимых пакетов для запуска. Нужен для того, чтобы установить отдельно все необходимые зависимости без сборки основного пакета inzhenerka\_dagster командой `pip install -r requirements.txt`

```python
dagster
pandas
fastparquet
pyarrow
psycopg2-binary
sqlalchemy
dagster-webserver
python-dotenv
```

Также настоятельно своетую сделать виртуальное окружение. Делается это командой `python -m venv venv`. Может понадобиться явно указать версию питона (`python3.12 -m venv venv`). На машинах с Windows советую использовать windows subsystem for linux (wsl). После этого можно выполнить команду `source /venv/bin/activate` в корне проекта и у вас создастся виртуальное окружение. Определить это можно по измененённой пригласительной строке в терминале. Вместо `name@host:/path/to/project` будет `(venv)name@host:/path/to/project`. Все устанваливаемые далее пакеты теперь будут работать внутри этой папки и не конфликтовать с глобальными пакетами python.

`pyproject.toml` - сгенерирован автоматически при инициализации проекта, здесь лучше добавлить зависимости. А также указать в пути tool.dagster.module\_name как inzhenerka\_dagster, а не inzhenerka\_dagster.definitions, как было изначально. Ведь мы изменили немного структуру проекта.

```ini
[project]
name = "inzhenerka_dagster"
version = "0.1.0"
description = "Add your description here"
readme = "README.md"
requires-python = ">=3.9,<3.13"
dependencies = [
    "dagster",
    "pandas",
    "fastparquet",
    "pyarrow",
    "psycopg2-binary",
    "sqlalchemy"
]

[project.optional-dependencies]
dev = [
    "dagster-webserver", 
    "pytest",
]

[build-system]
requires = ["setuptools"]
build-backend = "setuptools.build_meta"

[tool.dagster]
module_name = "inzhenerka_dagster"
project_name = "inzhenerka_dagster"

[tool.setuptools.packages.find]
exclude=["inzhenerka_dagster_tests"]
```

`setup.cfg` - можно вообще не трогать.

```ini
[metadata]
name = inzhenerka_dagster
```

`setup.py` - тоже создаётся автоматически, тут надо в первую очередь указать зависимости для нашего пакета, как и в `pyproject.toml`

```python
from setuptools import find_packages, setup

setup(
    name="inzhenerka_dagster",
    packages=find_packages(exclude=["inzhenerka_dagster_tests"]),
    install_requires=[
        "dagster",
        "pandas",
        "fastparquet",
        "pyarrow",
        "psycopg2-binary",
        "sqlalchemy",
		"python-dotenv"
    ],
    extras_require={"dev": ["dagster-webserver", "pytest"]},

)
```

На этом с утилитарными вещами покончено, перейдём к логике нашего проекта, заложенной в файлах в папке `inzhenerka_dagster`. Первым на очереди будет `resources.py`. Напоминаю, что раскладывание логики по папками и файлам - это всецело ваша прихоть. Мне удобно раскладывать по файлам, содержащим определённые компоненты. А если проект большой и сложный, я делаю, например, папку `resources` и там создаю отдельные файлы под разные ресурсы. Похожий принцип я предлагаю и в курсе, но вообще решайте сами.

```python
from dagster import ConfigurableResource, AssetExecutionContext
from requests import request
from pandas import DataFrame
from datetime import datetime
import psycopg2

def is_iso_date(date_string: str) -> bool:
    try:
        datetime.fromisoformat(date_string)
        return True
    except ValueError:
        return False

class ScootersResource(ConfigurableResource):
    api_key: str
    host: str = 'https://inzhenerka-scooters-rest-api.fly.dev'

    def get_users(self, context: AssetExecutionContext) -> DataFrame:
        context.log.info(f"Getting users from {self.host}")
        response = request(
            method='GET',
            url=f'{self.host}/users',
            headers={'token': self.api_key}
        )
        assert response.status_code == 200, context.log.error(f"Failed to get users: {response.text}")
        return DataFrame(response.json())
        
    def get_events(self, context: AssetExecutionContext) -> DataFrame:
        context.log.info(f"Getting events from {self.host}")
        if context.has_partition_key_range:
            context.log.info(f"Materialization has partition key range")
            assert is_iso_date(context.partition_key_range.start), context.log.error(f"Start date is not a valid ISO date: {context.partition_key_range.start}")
            assert is_iso_date(context.partition_key_range.end), context.log.error(f"End date is not a valid ISO date: {context.partition_key_range.end}")
            start_date = context.partition_key_range.start
            end_date = context.partition_key_range.end
        elif context.has_partition_key:
            context.log.info(f"Materialization has partition key")
            assert is_iso_date(context.partition_key), context.log.error(f"Partition key is not a valid ISO date: {context.partition_key}")
            start_date = context.partition_key
            end_date = context.partition_key
        else:
            context.log.info(f"Materialization has no partition key")
            start_date = datetime.now().date().isoformat()
            end_date = datetime.now().date().isoformat()
        response = request(
            method='GET',
            url=f'{self.host}/events',
            params={'startDate': start_date, 'endDate': end_date},
            headers={'token': self.api_key}
        )
        assert response.status_code == 200, context.log.error(f"Failed to get events: {response.text}")
        return DataFrame(response.json())
    

    def get_trips(self, context: AssetExecutionContext) -> DataFrame:
        context.log.info(f"Getting trips from {self.host}")
        if context.has_partition_key_range:
            context.log.info(f"Materialization has partition key range")
            assert is_iso_date(context.partition_key_range.start), context.log.error(f"Start date is not a valid ISO date: {context.partition_key_range.start}")
            assert is_iso_date(context.partition_key_range.end), context.log.error(f"End date is not a valid ISO date: {context.partition_key_range.end}")
            start_date = context.partition_key_range.start
            end_date = context.partition_key_range.end
        elif context.has_partition_key:
            context.log.info(f"Materialization has partition key")
            assert is_iso_date(context.partition_key), context.log.error(f"Partition key is not a valid ISO date: {context.partition_key}")
            start_date = context.partition_key
            end_date = context.partition_key
        else:
            context.log.info(f"Materialization has no partition key")
            start_date = datetime.now().date().isoformat()
            end_date = datetime.now().date().isoformat()
        response = request(
            method='GET',
            url=f'{self.host}/trips',
            params={'startDate': start_date, 'endDate': end_date},
            headers={'token': self.api_key}
        )
        assert response.status_code == 200, context.log.error(f"Failed to get events: {response.text}")
        return DataFrame(response.json())

class PostgresResource(ConfigurableResource):
    host: str
    port: int
    user: str
    password: str
    dbname: str

    def execute(self, query: str):
        with psycopg2.connect(
            host=self.host,
            port=self.port,
            user=self.user,
            password=self.password,
            dbname=self.dbname
        ) as conn:
            with conn.cursor() as cursor:
                cursor.execute(query)
                conn.commit()

class TelegramResource(ConfigurableResource):
    token: str
    chat_id: str
    
    def send_message(self, message: str):
        url = f"https://api.telegram.org/bot{self.token}/sendMessage"
        data = {"chat_id": self.chat_id, "text": message}
        request(method='POST', url=url, data=data)
```

Далее `iomanagers.py`. Тут единственный наш менеджер ввода-вывода для загрузки данных в базу данных на постгрес и чтения оттуда. Менджер - вещь абстрактная и универсальная. Он не описывает логику загрузки в конкретный постгрес конкретных данных. Он описывает логику загрузки любого pandas DataFrame в бд на постгресе. Конкретное подключение указывается в Definitions и его название используется в ассетах.

```python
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

    def handle_output(self, context: OutputContext, obj: DataFrame) -> None:
        table_name = '_'.join(context.asset_key.path)
        context.log.info(f"Handling output for table {table_name}")
        inspector = inspect(self._get_engine(context))

        with self._get_engine(context).begin() as conn:
            if inspector.has_table(table_name):
                if context.has_asset_partitions:
                    # удаляем строки, которые уже есть
                    assert 'partition_expr' in context.definition_metadata, context.log.error("No partition expr in metadata")
                    partition_expr = context.definition_metadata.get('partition_expr')
                    delete_query = text(f"DELETE FROM {table_name} WHERE {partition_expr} = '{context.partition_key}'")
                    context.log.info(f"Deleting rows from {table_name} where {partition_expr} = {context.partition_key}")
                    context.log.debug(f"Delete query: {delete_query}")
                    conn.execute(delete_query)

                else:
                    # удаляем таблицу
                    drop_query = text(f"DROP TABLE IF EXISTS {table_name}")
                    context.log.info(f"Dropping table {table_name}")
                    context.log.debug(f"Drop query: {drop_query}")
                    conn.execute(drop_query)
            if not inspector.has_table(table_name):
                # создаём таблицу
                assert 'columns' in context.definition_metadata, context.log.error("No columns in metadata")
                columns = context.definition_metadata.get('columns')
                create_query = text(f"CREATE TABLE {table_name} ({', '.join([f'{name} {type}' for name, type in columns.items()])})")
                context.log.info(f"Creating table {table_name}")
                context.log.debug(f"Create query: {create_query}")
                conn.execute(create_query)
        context.log.info(f"Inserting data into table {table_name}")
        obj.to_sql(table_name, self._get_engine(context), if_exists='append', index=False)

    def load_input(self, context: InputContext) -> DataFrame:
        table_name = '_'.join(context.asset_key.path)
        context.log.info(f"Loading input for table {table_name}")
        inspector = inspect(self._get_engine(context))
        
        if inspector.has_table(table_name):
            if context.has_asset_partitions:
                context.log.info(f"Has partition key {context.partition_key}. Partition expr: {context.upstream_output.definition_metadata.get('partition_expr')}")
                partition_expr = context.upstream_output.definition_metadata.get('partition_expr')
                query = text(f"SELECT * FROM {table_name} WHERE {partition_expr} = '{context.partition_key}'")
                context.log.info(f"Loading data from {table_name} where {partition_expr} = {context.partition_key}")
                context.log.debug(f"Query: {query}")
                return read_sql_query(query, self._get_engine(context))
            else:
                context.log.info(f"Has partition key {context.partition_key}")
                context.log.info(f"Loading data from {table_name}")
                query = text(f"SELECT * FROM {table_name}")
                context.log.info(f"Loading data from {table_name}")
                context.log.debug(f"Query: {query}")
                return read_sql_query(query, self._get_engine(context))
        else:
            context.log.error(f"Table {table_name} does not exist")
            raise ValueError(f"Table {table_name} does not exist")
```

Перейдём к `assets.py`. Здес я решил описать все SDA и их проверки (AssetCheck). В финальной версии уберём ассеты для очистки events. Это перейдёт в dbt.

```python
from dagster import asset, AssetExecutionContext, MetadataValue, AssetCheckResult, Output, AssetCheckSpec, DailyPartitionsDefinition
from .resources import ScootersResource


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
    partitions_def=DailyPartitionsDefinition(start_date='2023-06-01', end_date='2023-08-30'),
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
        'partition_expr': 'timestamp::date',
        'columns': {
            'id': 'INT',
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
        'columns': {
            'id': 'INT',
            'user_id': 'INT',
            'scooter_hw_id': 'TEXT',
            'started_at': 'TIMESTAMP',
            'finished_at': 'TIMESTAMP',
            'start_lat': 'FLOAT',
            'start_lon': 'FLOAT',
            'finish_lat': 'FLOAT',
            'finish_lon': 'FLOAT',
            'distance': 'FLOAT',
            'price': 'INT'
        }
    },
    partitions_def=DailyPartitionsDefinition(start_date='2023-06-01', end_date='2023-08-30'),
)
def trips(context: AssetExecutionContext, scooters_api: ScootersResource):
    context.log.info('Materializing trips')
    df = scooters_api.get_trips(context)
    context.log.info(f'Materialized {len(df)} rows of trips data.')
    context.add_output_metadata(metadata={'rows': MetadataValue.int(len(df))}, output_name='result')
    yield Output(value=df)

```

Теперь перейдём к `ops.py, graphs.py, hooks.py, jobs.py, schedules.py`

`ops.py` Тут определяем опы, минимальные единицы работы, составляющие джоб.

```
from dagster import op, OpExecutionContext


@op(
    required_resource_keys={'postgres'}
)
def delete_user(context: OpExecutionContext, user_id: int):
    context.resources.postgres.execute(f"DELETE FROM users WHERE id = {user_id}")
    context.log.info(f"User with id {user_id} deleted.")

@op(
    required_resource_keys={'postgres'}
)
def update_user(context: OpExecutionContext, user_id: int, new_data: dict):
    set_clause = ', '.join([f"{key} = '{value}'" for key, value in new_data.items()])
    context.resources.postgres.execute(f"UPDATE users SET {set_clause} WHERE id = {user_id}")
    context.log.info(f"User with id {user_id} updated with {new_data}.")

@op(
    required_resource_keys={'postgres'}
)
def delete_user_stats(context: OpExecutionContext, user_id: int):
    context.resources.postgres.execute(f"DELETE FROM events_clean WHERE user_id = {user_id}")
    context.log.info(f"Statistics for user with id {user_id} deleted.")
```

Далее `graphs.py`, где мы можем объединить несколько опов в граф, который потом можно превратить в джобу. Также граф можно включить как часть джобы, вместе с другими графами и опами.

```python
from dagster import graph
from .ops import delete_user, delete_user_stats
from .hooks import notify_success, notify_failure

@graph
def user_cleanup_graph(user_id: int):
    delete_user(user_id)
    delete_user_stats(user_id)
    
user_cleanup_job = user_cleanup_graph.to_job(hooks={notify_success, notify_failure})
```

Затем определим логику, которая будет применяться при успешном запуске джобы или материализации ассета. И не успешном. В нашем случае это сообщения в телеграм в `hooks.py`

```python
from dagster import HookContext, success_hook, failure_hook
from .resources import TelegramResource

@success_hook(required_resource_keys={'telegram'})
def notify_success(context: HookContext):
    context.resources.telegram.send_message(f"Operation {context.op.name} succeeded.")

@failure_hook(required_resource_keys={'telegram'})
def notify_failure(context: HookContext):
    context.resources.telegram.send_message(f"Operation {context.op.name} failed.")
```

Теперь можно перейти к джобам. Определим джобу, которая будем материализовать наши ассеты разом. Так как ассеты партиционированы, укажем это явно, определив в `define_asset_job` аргумент `partitions_def`. Кстати, не смотря на то, что у нас есть не партиционированный ассет, повлиять это не должно. Я его специально добавил, чтобы обратить на это внимание. Хотя хорошей практикой явдяется разделение партиционированных и не партиционированных ассетов.

`jobs.py`

```python
from dagster import asset, AssetExecutionContext, MetadataValue, AssetCheckResult, Output, AssetCheckSpec, DailyPartitionsDefinition
from .resources import ScootersResource
from dagster_dbt import dbt_assets, DbtCliResource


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
    partitions_def=DailyPartitionsDefinition(start_date='2023-06-01', end_date='2023-08-30'),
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
        'partition_expr': 'timestamp::date',
        'columns': {
            'id': 'INT',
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
        'columns': {
            'id': 'INT',
            'user_id': 'INT',
            'scooter_hw_id': 'TEXT',
            'started_at': 'TIMESTAMP',
            'finished_at': 'TIMESTAMP',
            'start_lat': 'FLOAT',
            'start_lon': 'FLOAT',
            'finish_lat': 'FLOAT',
            'finish_lon': 'FLOAT',
            'distance': 'FLOAT',
            'price': 'INT'
        }
    },
    partitions_def=DailyPartitionsDefinition(start_date='2023-06-01', end_date='2023-08-30'),
)
def trips(context: AssetExecutionContext, scooters_api: ScootersResource):
    context.log.info('Materializing trips')
    df = scooters_api.get_trips(context)
    context.log.info(f'Materialized {len(df)} rows of trips data.')
    context.add_output_metadata(metadata={'rows': MetadataValue.int(len(df))}, output_name='result')
    yield Output(value=df)

```

Если обращать тут внимание, то на всё. А для этого были предыдущие уроки. Напомню только, что важно в метаданные добавить описание схемы целевой таблицы в нашей БД.

Теперь перейдём к расписанию. `schedules.py`. Тут всё просто, мы создаём расписание из партиционированной джобы.

```python
from dagster import build_schedule_from_partitioned_job, sensor, SensorEvaluationContext
from .jobs import pipeline_job


pipeline_schedule = build_schedule_from_partitioned_job(
    name='pipeline_schedule',
    job=pipeline_job,
    minute_of_hour=0,
    hour_of_day=1
)
```

Отмечу только, что создавать расписания через декоратор `@schedule` можно более гибкие. Например я его использую для создания расписания, где при каждом тике обновляется не только свежая партиция, но и три перед ней, потому что в источнике данные могли поменяться.

И остаётся последнее. То, что соединяет всё вместе и определяет, какие части проекта включены, какие нет, и какие конкретно ресурсы и менеджеры будут использованы. `__init__.py`

```
from dagster import Definitions, EnvVar
from dagster_dbt import DbtCliResource
from .assets import events, users, trips, dbt_models
from .iomanagers import PostgresqPandasIOManager
from .resources import ScootersResource, TelegramResource, PostgresResource
from .jobs import pipeline_job
from .graphs import user_cleanup_job
from .schedules import pipeline_schedule
from dotenv import load_dotenv

load_dotenv()

definitions = Definitions(
    assets=[events, users, trips, dbt_models],
    jobs=[pipeline_job, user_cleanup_job],
    schedules=[pipeline_schedule],
    resources={
        'scooters_api': ScootersResource(api_key=EnvVar('SCOOTERS_API_KEY')),
        'postgres_pandas_io_manager': PostgresqPandasIOManager(
            host=EnvVar('POSTGRES_HOST'),
            port=int(EnvVar('POSTGRES_PORT').get_value()),
            user=EnvVar('POSTGRES_USER'),
            password=EnvVar('POSTGRES_PASSWORD'),
            dbname=EnvVar('POSTGRES_DBNAME')
        ),
        'telegram': TelegramResource(
            token=EnvVar('TG_TOKEN'),
            chat_id=EnvVar('TG_CHAT_ID')
        ),
        'postgres': PostgresResource(
            host=EnvVar('POSTGRES_HOST'),
            port=int(EnvVar('POSTGRES_PORT').get_value()),
            user=EnvVar('POSTGRES_USER'),
            password=EnvVar('POSTGRES_PASSWORD'),
            dbname=EnvVar('POSTGRES_DBNAME'),
        )
    }
)


```

Здесь оброащу внимание на dotenv пакет. Создайте в корне файл .env, и поместите туда в формате KEY=VALUE значения ваших секретов. Типа такого.

```
SCOOTERS_API_KEY=SECRET
POSTGRES_HOST=SECRET
POSTGRES_PORT=SECRET
POSTGRES_USER=SECRET
POSTGRES_PASSWORD=SECRET
POSTGRES_DBNAME=SECRET
TG_TOKEN=SECRET
TG_CHAT_ID=SECRET
```

Теперь при каждом запуске дагстера локально у вас будут все нужные вам переменные окружения благодаря функции `load_dotenv` из соответствуюещего пакета.

&nbsp;

Теперь мы окончательно готовы к интеграции dbt. Далее я в формате инструкции с пояснениями проведу вас за ручку от загрузки dbt проекта, до запуска всего пайплайна (сырые данные из API и их преобразование в хранилище).

## DBT

### Шаг 1. dbt проект.

Нам нужен сам проект. Я предлагаю использовать вполне готовый от inzhenerka.tech, ссылку давал в начале этого урока.

У dagster есть два подхода к получению dbt кода: удалённый репозиторий с отдельным dbt проектом и папка с dbt проектом рядом с основным кодом dagster. Мы будем использовать второй подход, потому что первый - его расширение. По факту вам просто надо настроить CI/CD на изменение в проекте dagster (а желательно и в dbt), чтобы при сборке вашего dagster кода репозиторий с dbt клонировался рядом. Более интересным варинтом выглядит отдельный code location (мы поговорим об этом на последнем занятии) с dbt проектом и отдельный для загрузки сырых данных.

Для получения репозитория выполните команду `git clone https://github.com/Inzhenerka/dbt-scooters.git` находясь в корне вашего проекта. Так мы получим dbt проект рядом с нашим dagster проектом. Но его надо будет немного подготовить.

### Шаг 2. Подключение к БД в dbt.

Наша цель - создать файл `profiles.yml` уже в папке с dbt проектом (`dbt-scooters`). Давайте удалим `profiles.example.yml` и создадим новый.

```yaml
dbt_scooters:
  outputs:
    prod:
      dbname: "{{ env_var('POSTGRES_DBNAME') }}"
      host: "{{ env_var('POSTGRES_HOST') }}"
      pass: "{{ env_var('POSTGRES_PASSWORD') }}"
      port: "{{ env_var('POSTGRES_PORT') }}"
      schema: dbt
      threads: 4
      type: postgres
      user: "{{ env_var('POSTGRES_USER') }}"
  target: prod
```

Так как мы будем использовать ту же БД, что и для IOManager, можем использовать те же переменные окружения. Обратите внимание, что схема здесь другая. Это сделано для логического разделения сырого и трансформированного слоёв.

### Шаг 3. Добавить зависимости в БД.

Об этом написано прямо в README dbt проекта. Просто выполните `create extension postgis schema public;` в консоли вашей БД. В Supabase есть прямо отдельная SQL консоль в браузере для выполнения команд.

### Шаг 4. Установка пакетов.

Так как dbt сам по себе python пакет, давайте его установим, он нам понадобится. Предлагаю прямо сразу добавить его в список зависимостей везде.

`pyproject.toml`

```ini
[project]
name = "inzhenerka_dagster"
version = "0.1.0"
description = "Add your description here"
readme = "README.md"
requires-python = ">=3.9,<3.13"
dependencies = [
    "dagster",
    "pandas",
    "fastparquet",
    "pyarrow",
    "psycopg2-binary",
    "sqlalchemy",
    "dbt-core",
    "dbt-postgres",
    "dagster-dbt"
]

[project.optional-dependencies]
dev = [
    "dagster-webserver", 
    "pytest",
]

[build-system]
requires = ["setuptools"]
build-backend = "setuptools.build_meta"

[tool.dagster]
module_name = "inzhenerka_dagster"
project_name = "inzhenerka_dagster"

[tool.setuptools.packages.find]
exclude=["inzhenerka_dagster_tests"]
```

`setup.py`

```python
from setuptools import find_packages, setup

setup(
    name="inzhenerka_dagster",
    packages=find_packages(exclude=["inzhenerka_dagster_tests"]),
    install_requires=[
        "dagster",
        "pandas",
        "fastparquet",
        "pyarrow",
        "psycopg2-binary",
        "sqlalchemy",
        "dbt-core",
        "dbt-postgres",
        "dagster-dbt"
    ],
    extras_require={"dev": ["dagster-webserver", "pytest"]},

)
```

`requirements.txt`

```
dagster
pandas
fastparquet
pyarrow
psycopg2-binary
sqlalchemy
python-dotenv
dbt-core
dbt-postgres
dagster-dbt
dagster-webserver
```

Коротко о пакетах:

`dbt-core` - кор пакет для работы с dbt. Там же CLI dbt.

`dbt-postgres` - адаптер dbt для работы в PoistgreSQL.

`dagster-dbt` - интеграция dagster и dbt.

Теперь нам остаётся выполнить команду `pip install -r requirements.txt` и всё готово.

Кроме того, что у dbt тоже есть пакеты и их надо установить. Задекларированы они в `dbt-scooters/dependencies.yml`. А устанавливаются командой `dbt deps`. Все dbt команды необходимо выполнять внутри `dbt-scooters` папки. Или же явно указывать пути к проекту и профилям.

### Шаг 4. Sources.

У dbt есть две основные сущности:

* sources - данные, которые уже есть в хранилище. За них dbt не несёт никакой ответсвенности, но использует их в трансформациях. В нашем случае это те данные, которые dagster записывает менеджером ввода-вывода.

* models - как раз изменяемые данные. Те таблицы и представления, которыми управляет dbt проект.

Нам нужно связать sources в dbt с assets в dagster. Для этого в конфигах dbt есть волшебное поле meta, куда можно добавлять практически всё, что угодно. В том числе по определённм дагстером правилам можно указать asset\_key. Так как он может быть составным (несколько code location, например), нужно указать список.

Изменим только sources в файле `dbt-scooters/models/properties.yml`, всё остальное менять не надо.

```yaml
version: 2

sources:
  - name: "scooters_raw"
    database: "postgres"
    schema: "public"
    description: "Raw data provided by scooters service"
    loader: "dagster"
    tables:
      - name: "trips"
        description: "Scooter trips"
        loaded_at_field: "finished_at"
        meta:
          dagster:
            asset_key: ['trips']
        freshness:
          warn_after:
            count: 1
            period: "day"
          error_after:
            count: 3650
            period: "day"
        columns:
          - name: "user_id"
            description: "User identifier"
            data_tests:
              - not_null
              - relationships:
                  name: "every_trip_has_user"
                  to: "source('scooters_raw', 'users')"
                  field: "id"

      - name: "users"
        description: "Users of scooter service"
        meta:
          dagster:
            asset_key: ['users']
        columns:
          - name: "sex"
            description: "User gender"
            data_tests:
              - accepted_values:
                  values: [ "M", "F" ]
              - not_null:
                  config:
                    severity: "warn"

      - name: "events"
        description: "Raw user events with duplicates"
        meta:
          dagster:
            asset_key: ['events']
```

Здесь обратите внимание на loader, а также то, что схему и базу я указал явно. Ну и ключевое кроется внутри конфигов каждой таблицы. Под ключом `meta.dagster.asset_key` указываем списком название ассета в нашем dagster проекте. Теперь дагстер будет знать, что с чем связано и может предупреждать, если, например, нет свежей партиции в источнике данных для dbt моделей.

### Шаг 5. Подготовка манифеста.

Dagster использует `manifest.json` из папки `target`. Проблема в том, что он там не возникает сам собой и обычно эта папка вообще в gitignore находится. Он создаётся на основе текущего кода, потому при каждом значительном изменении его надо создать. Самый простой способ - `dbt parse`. Давайте его и выполним, правда перед этим давайте ещё выполним `dbt run-operation create_role --args "name: finance"`. Эта команда создаст необходимые для некоторых моделей роли в нашей БД.

И ещё советую заранее выполнить `dbt seeds`

### Шаг 6. Переход в Dagster.

Мы наконеч закончили готовить dbt проект, теперь можно заняться его интеграцией в dagster. Давайте создадим ассеты. Добавим следующий код в `assets.py`

```python
from dagster_dbt import dbt_assets, DbtCliResource

@dbt_assets(
    manifest='dbt-scooters/target/manifest.json'
)
def dbt_models(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(['build'], context=context).stream()
```

Основные моменты:

* В декораторе dbt\_assets указывается путь к манифесту из прошлого шага. Если манифест не будет найден, то дагстер проект не запустится. Как автоматически готовить манифест я расскажу чуть далее.

* В аргументах функции указываем dbt ресурс. Так как сама декорировнная функция по сути собирает мета информацию о моделях и просто с помощью манифеста создаёт ассеты, ассет чеки (из дбт тестов) и связи между ними, то материализацией будет заниматься конкретный dbt ресурс, то есть dbt CLI внутри запущенного процесса.

* Основной метод dbt ресурса - cli. Ему можно передать список всех аргумент dbt команды. То есть в нашем случае это `dbt build`, чтобы модели материализовались вместе с тестами сразу.

* метод `stream()` позволяет захватить некоторые результаты материализации моделей (например количество строк) и записать их в метаданные ассета.

* Не смотря на то, что задекларировали мы сразу все dbt модели, в UI дагстера мы увидим их все по отдельности. И материализовать мы их сможем по отдельности. Тогда просто к нашей команде будет добавляться select: `dbt build --select <my_model>`

Последнее интересно ещё и с то стороны, что select и exclude есть в качестве аргмуентов декоратора `@dbt_assets`. Они принимают строку в том виде, в котором вы бы передавали её в CLI. Но важно то, что задав селектор на уровне декоратора, в дагстер загрузятся только те модели, которые подходят под условия. Это позволяет сделать несколько dbt\_assets, с разной логикой внутри. Какие-то партиционированы, какие-то нет. Какие-то имеют одно расписание, какие-то другое. И всё в таком духе.

### Шаг 7. Последний. Добавляем в Definitions.

После этого шага можно делать `pip install -e . && dagster dev -m inzhenerka_dagster` и наслаждаться вашим пайплайном полного цикла. Но давайте сначала код.

`__init__.py`

```python
from dagster import Definitions, EnvVar
from dagster_dbt import DbtCliResource
from .assets import events, users, trips, dbt_models
from .iomanagers import PostgresqPandasIOManager
from .resources import ScootersResource, TelegramResource, PostgresResource
from .jobs import pipeline_job
from .graphs import user_cleanup_job
from .schedules import pipeline_schedule
from dotenv import load_dotenv

load_dotenv()

definitions = Definitions(
    assets=[events, users, trips, dbt_models],
    jobs=[pipeline_job, user_cleanup_job],
    schedules=[pipeline_schedule],
    resources={
        'scooters_api': ScootersResource(api_key=EnvVar('SCOOTERS_API_KEY')),
        'postgres_pandas_io_manager': PostgresqPandasIOManager(
            host=EnvVar('POSTGRES_HOST'),
            port=int(EnvVar('POSTGRES_PORT').get_value()),
            user=EnvVar('POSTGRES_USER'),
            password=EnvVar('POSTGRES_PASSWORD'),
            dbname=EnvVar('POSTGRES_DBNAME')
        ),

        'telegram': TelegramResource(
            token=EnvVar('TG_TOKEN'),
            chat_id=EnvVar('TG_CHAT_ID')
        ),
        'postgres': PostgresResource(
            host=EnvVar('POSTGRES_HOST'),
            port=int(EnvVar('POSTGRES_PORT').get_value()),
            user=EnvVar('POSTGRES_USER'),
            password=EnvVar('POSTGRES_PASSWORD'),
            dbname=EnvVar('POSTGRES_DBNAME'),
        ),
        'dbt': DbtCliResource(
            project_dir='dbt-scooters',
            profiles_dir='dbt-scooters'
        )
    }
)
```

Здесь мы добавили наши новые ассеты и ресурс `DbtCliResource` с именем `dbt`. В последнем явно указываем директорию проекта с моделями и профилем для подключения. Так как манифест самодостаточен для определения ассетов из моделей, их запуск всё же опирается на подключение и конкретный код.

Давайте посмотрим, как теперь это всё выглядит в UI. Перейдя по ссылке \`[http://localhost:3000/asset-groups?open-nodes\[\]=inzhenerka\_dagster&open-nodes\[\]=inzhenerka\_dagster%3Adefault](http://localhost:3000/asset-groups?open-nodes%5B%5D=inzhenerka_dagster&open-nodes%5B%5D=inzhenerka_dagster%3Adefault)\` можно насладиться прекрасными пайплайном.

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/integracija-s-dbt/.files/image.png =1235x600)

Обратите внимание, как наш обычный ассет events, который мы загружаем из API связался с моделями dbt, которые опираются на данные из него. Также обратите внимание, что в карточке дбт ассета есть и тесты как ассет чеки.

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/integracija-s-dbt/.files/image-1.png =1493x600)

Не забудьте добавить ваши новые ассеты в джобы, чтобы они оказались в расписании.

## Фишечки.

**Что делать, если нет возможности создавать manifest.json руками?**

А даже скорее вопрос в том, что создавать его руками - непременно приведёт к ошибкам. Надо уметь создавать этот файл при каждом запуске dagster. К счастью, это возможно. DbtCliResource имеет метод `cli`. И в нём мы можем сделать parse. Главное делать это вне ассетов, тогда этот код будет выполняться при загрузке инстанса дагстера, а не при материализации ассетов. Что нам и надо.

```python
from dagster_dbt import dbt_assets, DbtCliResource

dbt_resource = DbtCliResource(project_dir='dbt-scooters', profiles_dir='dbt-scooters')
dbt_parse_invocation = dbt_resource.cli(["parse"]).wait()
dbt_manifest_path = dbt_parse_invocation.target_path.joinpath("manifest.json")

@dbt_assets(
    manifest=dbt_manifest_path
)
def dbt_models(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(['build'], context=context).stream()
```

Здесь важно после parse сделать wait, чтобы поулчить все артефакты. Далее мы просто берём путь к создаваемому манифесту и отдаём его декоратору.

**Как добавить партиционировние.**

Давайте обратимся к модели `dbt-scooters/models/events_clean.sql`

```sql
{% set date = var("date", none) %}
select distinct
    user_id,
    "timestamp",
    type_id,
    {{ updated_at() }},
    "date"
from
    {{ ref("events_prep") }}
where
    {% if is_incremental() %}
        {% if date %}
        date("timestamp") = date '{{ date }}'
    {% else %}
            "timestamp" > (select max(e."timestamp") from {{ this }} as e)
        {% endif %}
    {% else %}
    "timestamp" < timestamp '2023-08-01'
{% endif %}
```

Обратите внимание на то, что у нас используется переменная `date`. Давайте ориентироваться на неё. Сделаем с помощью селекторов отдельный ассет для этой модели. Надо только не забыть исключить её из функции остальных моделей.

`assets.py`

```python
# imports
from dagster_dbt import dbt_assets, DbtCliResource
from json import dumps


# .. other assets ..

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
    partitions_def=DailyPartitionsDefinition(start_date='2023-06-01', end_date='2023-08-30'),
)
def dbt_partitioned_models(context: AssetExecutionContext, dbt: DbtCliResource):
    partition_key = context.partition_key
    yield from dbt.cli(['build', '--vars', dumps({'date': partition_key})], context=context).stream()

```

Теперь у нас есть две декорированные функции. В первой мы исключили events\_clean. Во второй наоборот только её и включили. И в декораторе определили партиционирование. Теперь оно будет проявляться в контексте вызова материализации ассетов из этой функции (одного только в нашем случае из-за селекта). А раз так, мы можем использовать это значение в аргументе vars dbt CLI.

Не забудьте только то, что теперь у вас две декорированные функции и их обеих надо добавлять в джобы и Definitions.

**Полезная ссылка про full refresh.**

Вот [тут](https://docs.dagster.io/api/python-api/libraries/dagster-dbt#assets-dbt-core) есть информация, как использовать конфиги для того, чтобы, например, по умолчанию все материализации dbt ассетов были обычными, но при изменении настроек запуска в launchpad дагстер UI можно было сделать full refresh какой-то или всех моделей.