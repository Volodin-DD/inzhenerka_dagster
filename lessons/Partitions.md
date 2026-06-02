### Партиции

Представьте, что у вас есть интеграция с каким-то API или внешней базой данных. Вы сделали ассеты и запускаете их материализацию, но в некоторых при этом получаете ошибку либо о нехватке ресурсов на стороне сервера, который отдаёт данные, либо вам просто явно отправляют ошибку, что надо снизить аппетиты и запрашивать срезы данных помельче.

Или, например, вам не надо каждый день материализовать всю статистику по поездкам на скутерах. А только вчерашний день.

А ещё может быть такой вариант, что как только появляется новый бизнес-пользователь, ему надо выслать какие-то отчёты о перформансе его ноовго менеджерского портфеля. То есть выгрузить данные по какому-то фильтру и составить отчёт из них с отправкой менеджеру.

В каждом примере есть одно ключевое и объединяющее: нам нужны одни и те же метаданные, то есть схема данных нашего ассета не меняется. Но нам нужны разные срезы (по дате или по менеджеру, например). Всё это укладывается в концепцию партиций в дагстере.

Партиционированный ассет состоит как бы из ячеек, что отражается даже в UI.

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/partitions/.files/image.png =3400x444)

Вот партиционированный ассет events. Каждая ячейка - отдельная дата. То есть наш ассет состоит из множества отдельных ассетов с одинаковой структурой (метаданными), каждый из которых отражает данные за один день.

Материализовать мы можем не все партиции сразу, а только их часть. Это крайне удобно для бэкфилов (когда надо пересчитать статистику за какой-то период).

### Партиции сами по себе

Партиции бывают нескольких видов. Самые очевидные и простые партиции - по времени. Например по дням или по часам. Не менее простые - статичные. Их мы рассмотрим наглядно.

Но есть три более сложные концепции:

* Многомерные партиции (по факту максимум двумерные). То есть когда ассет состоит из партиций двух видов. Считайте, что мы фильтруем по значениям из двух полей. Это мы рассмотрим в этом уроке.

* Динамические партиции. Когда состав партиций заранее не известен и нужно проводить дополнительные манипуляции, чтобы обновлять список партиций. Это мы рассмотрим в уроке по автоматизации (следующий).

* TimeWindowPartition. Более плавующие временные интервалы. Просто приведу пример в этом уроке и всё.

Давайте рассмотрим самый простой пример - дневные партиции.

```python
from dagster import asset, AssetExecutionContext, DailyPartitionsDefinition
from .resources import ScootersResource

@asset(
        partitions_def=DailyPartitionsDefinition(start_date='2023-06-01', end_date='2023-08-30')
)
def events(context: AssetExecutionContext, scooters_api: ScootersResource) -> DataFrame:
    df = scooters_api.get_events(context)
    return df
```

Вот такой у нас минималистичный пример. Нам просто надо передать в аргумент декоратора asset partitions\_def объект класса DailyPartitionsDefinition. Обязательным у него является только поле start\_date, в котором можно указать строку в ISO формате с датой первой партиции. Также можно использовать стандартный тип date для питона.

Конечную дату можно оставлять открытой и тогда набор партиций будет каждый день инкрементально увеличиваться на одну партицию. Но и этим тоже можно управлять, например иметь некий лаг или лид (типа с наступлением нового дня появится партиция за позавчера, не позже). Этим управляет аргумент end\_offset в DailyPartitionsDefinition. Чем он больше, тем больше лаг. Также интересен аргумент fmt. Это то, в каком строковом формате будет представлена дата внутри дагстера. И вот здесь подробнее, где дата партиции используется и как.

### Партиции в ассете

```python
from dagster import asset, AssetExecutionContext, DailyPartitionsDefinition
from .resources import ScootersResource

@asset(
        partitions_def=DailyPartitionsDefinition(start_date='2023-06-01', end_date='2023-08-30')
)
def events(context: AssetExecutionContext, scooters_api: ScootersResource) -> DataFrame:
    context.has_partition_key # булево значение, казывающее, есть ли в материализации ассета ключ партиционирования (то есть партиционирован ли он)
    context.has_partition_key_range # тоже, что и предыдущее значение, но возвращает True, если выбрано сразу несколько партиций
    context.partition_key # Непосредственно значение материализуемой партиции
    context.partition_key_range # Границы партиций, если выбран их диапазон
    context.partition_keys # Полный список всех материализуемых партиций
    df = scooters_api.get_events(context)
    return df
```

И тут мы опять возвращаемся к контексту. Это универсальное хранилище значений и методов для управления материализацией. И тут мы могли бы создать в ресрусе ScootersResource метод для получения ивентов за конкретный период и передавать аргументы startDate и endDate прямо.

```python
from dagster import ConfigurableResource, AssetExecutionContext
from requests import request
from pandas import DataFrame, concat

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

    def get_events(self, context: AssetExecutionContext, start_date: str, end_date: str) -> DataFrame:
        context.log.info(f"Getting events from {self.host} for {start_date} to {end_date}")
        response = request(
            method='GET',
            url=f'{self.host}/events',
            params={'startDate': start_date, 'endDate': end_date},
            headers={'token': self.api_key}
        )
        assert response.status_code == 200, context.log.error(f"Failed to get events: {response.text}")
        return DataFrame(response.json())
```

Обратите внимание на метод `get_events`. У него появилось два аргумента для указания границ периода запрашиваемых логов по событиям в нашем приложении. Теперь мы можем это использовать в определении нашего ассета events

```python
from dagster import asset, AssetKey, AssetExecutionContext, MetadataValue, asset_check, AssetCheckResult, Output, AssetCheckSpec, DailyPartitionsDefinition, BackfillPolicy
from pandas import DataFrame
from datetime import datetime
from inzhenerka_dagster.resources import ScootersResource

@asset(
        metadata={'purpose': 'learning', 'from': 's3', 'school': 'inzhenerka'},
        partitions_def=DailyPartitionsDefinition(start_date='2023-06-01', end_date='2023-08-30'),
        backfill_policy=BackfillPolicy.single_run()
)
def events(context: AssetExecutionContext, scooters_api: ScootersResource) -> DataFrame:
    context.log.info('Materializing events')
    if context.has_partition_key_range:
        df = scooters_api.get_events(context, start_date=context.partition_key_range.start, end_date=context.partition_key_range.end)
    else:
        df = scooters_api.get_events(context, start_date=context.partition_key, end_date=context.partition_key)
    context.log.info(f'Materialized {len(df)} rows of raw events data.')
    context.add_output_metadata(metadata={'rows': MetadataValue.int(len(df))})
    agg_df = df.groupby('type_id').agg(len).reset_index()
    context.add_output_metadata(metadata={'aggregated': MetadataValue.md(agg_df.to_markdown())})
    return df
```

Ключевой момент - проверка на то, есть ли тут диапазон партиций или партиция одна. По хорошему надо бы ещё добавить assert для проверки наличия партиций в принципе. Но это не так важно, потому что в целом это не очень dagster way. Хочу напомнить, что мы контекст вполне можем (и даже должны) использовать непосредственно в ресурсах и менеджерах. Потому приведу исправленный пример:

### Партиции в ресурсе

Всю логику работы с партициями лучше засунуть в ресурс. И все проверки тоже. Покажу хрестоматийный пример с ивентами.

```python
from dagster import ConfigurableResource, AssetExecutionContext
from requests import request
from pandas import DataFrame
from datetime import datetime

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

```

Самое важное здесь - метод `get_events`. Также стоит обратить внимание на хелпер-функцию `is_iso_date`. Теперь всю логику работы с партициями мы перекладываем на ресурс. Хотя бы просто потому что, у него есть доступ к контексту материализации ассета. И в этом контексте хранится вся нужная нам информация. Текстом алгоритм получения данных по ивентам выглядит так:

* проверяем, есть диапазон партиций. Если есть, проверяем, что границы диапазона - даты в ISO формате. Если да, то задаём их значениями значения переменных start\_date и end\_date. Если границы не в ISO формате, метод выдаёт исключение.

* если у нас не диапазон значений, а одна партиция - то её значение (после проверки форматирования) становится значением переменных start\_date и end\_date.

* если партиций нет в принципе, берём текущую дату.

* с использованием переменных start\_date и end\_date получаем данные из партнерского API.

Теперь определение нашего ассета выглядит крайне минималистично:

```python
from dagster import asset, AssetKey, AssetExecutionContext, MetadataValue, asset_check, AssetCheckResult, Output, AssetCheckSpec, DailyPartitionsDefinition, BackfillPolicy
from pandas import DataFrame
from datetime import datetime
from inzhenerka_dagster.resources import ScootersResource

@asset(
        metadata={'purpose': 'learning', 'from': 's3', 'school': 'inzhenerka'},
        partitions_def=DailyPartitionsDefinition(start_date='2023-06-01', end_date='2023-08-30'),
        backfill_policy=BackfillPolicy.single_run()
)
def events(context: AssetExecutionContext, scooters_api: ScootersResource) -> DataFrame:
    context.log.info('Materializing events')
    df = scooters_api.get_events(context)
    context.log.info(f'Materialized {len(df)} rows of raw events data.')
    context.add_output_metadata(metadata={'rows': MetadataValue.int(len(df))})
    agg_df = df.groupby('type_id').agg(len).reset_index()
    context.add_output_metadata(metadata={'aggregated': MetadataValue.md(agg_df.to_markdown())})
    return df
```

То есть мы всё нужное передаём через универсальный объект context. Казалось бы всё, но нам нужно научить ещё и IO менеджер работать с партициями. Иначе он просто будет перезатирать старые данные новыми.

Кстати, я игнорировал всё это время аргумент `backfill_policy` в декораторе. А ведь он имеет непосредственное отношение к партиционированию ассетов.

Если выбрать диапазон (как на картинке 1) и запустить материализацию, обычно будет запущено по одному рану под каждую партицию. Но если ресурс и менеджер позволяет (а у нас ресурс позволяет), то можно указать явно, чтобы весь бэкфил уместился в один ран.

Также есть большой вопрос с чеками, особенно с отдельными. Если коротко, то всё очень зависит от менеджера. И отдельные чеки (которые создаются декоратором `asset_check` будут проверять все партиции сразу, что может создать дополнительную нагрузку на инфраструктуру вашего IO менеджера. Или вообще могут падать с ошибкой, потому что необходимые партиции невозможно прочитать.

Вот так будет выглядеть ассет events с чеком `events_null_check` прямо в теле декорированной функции:

```python
from dagster import asset, AssetKey, AssetExecutionContext, MetadataValue, AssetCheckResult, Output, AssetCheckSpec, DailyPartitionsDefinition
from pandas import DataFrame
from datetime import datetime
from inzhenerka_dagster.resources import ScootersResource

@asset(
        metadata={'purpose': 'learning', 'from': 's3', 'school': 'inzhenerka'},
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
```

Обратите внимание, что метаданные я теперь прикрепляю к конкретному аутпуту (result). И теперь чек будет происходить прямо при материализации конкретной партиции (или при материализации диапазона партиций)

### Партиции в менеджерах

В целом тут идея такая же: вся нужная нам информация заложена в объектах `context`.

Три самых важных атрибута в контексте:

* `has_partition_key` - указывает, что у текущей материализации есть ключ партиционирования (или нет).

* `partition_key` - мы рассмотрим только его, сложные случаи с диапазонами партиций или списком партиций я оставлю нашему орогому студенту.

* `definition_metadata` - это именно те метаданные, которые мы указываем на уровне ассета в декораторе `asset` в аргументе `metadata`

Вооружившись этими знаниями, давайте перепишем метод `handle_output` нашего IOManager'a `PostgresqPandasIOManager`.

Для начала составим простой алгоритм. Если раньше мы просто проверяли, существует ли таблица с именем материализуемого ассета и если она существует, мы её дропали и создавали заново, то теперь алгоритм сложнее. Нам всё также надо проверять, существует ли таблица. Но теперь мы будем её дропать только в том случае, если ассет не партиционирован. А вот если он партиционирован, то надо удалить строки подходящей партиции. В остальном всё также: если таблицы нет, то создаём её и в каждом случае в самом конце вставляем наш пандас датафрейм в созданную (или уже существующую) таблицу.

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

    def handle_output(self, context: OutputContext, obj: DataFrame):
        table_name = '_'.join(context.asset_key.path)
        context.log.info(f"Handling output for table {table_name}")
        inspector = inspect(self._get_engine(context))

        with self._get_engine(context).begin() as conn:
            if inspector.has_table(table_name):
                if context.has_partition_key:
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
```

Давайте разберём парочку ключевых моментов. Мы всё также реализуем все запросы (кроме вставки) в рамках одной транзакции. Но теперь у нас есть несколько проверок:

* мы проверяем, есть ли у ассета партиции.

* мы проверяем, в случае если ассет партиционирован, есть ли в метаданных ключ `partition_expr`

Я вообще крайне рекомендую пользоваться `assert` в дагстере в частности и в питоне в целом.

`partition_expr` нам нужен для того, чтобы в запросе чётко сформировать, какая колонка у нас хранит в себе партиции. Чтобы по фильтру по ней удалять строки и читать в методе `load_input`. Также в ассете нам нужно указать схему данных для таблицы.

```python
@asset(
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
```

Здесь изменения произошли только в аргументе `metadata`.

### Резюме

Спрятавшись за огромным слоем абстракций (ресурсы и менеджеры), вы делаете свой код универсальным и функциональным. Аналитику-инженеру остаётся сосредоточиться только на теле ассета, то есть непосредственно на бизнес логике, вы же, как дата инженер, взяли на себя всё, что касается чтения и записи, обработки партиций и остальных более низких вещей. Я понимаю, что чаще всего аналитик-инженер и дата инженер - это один и тот же человек, но стоит всё равно немного раздваиваться и писать сразу удобный код.

Уверен, что с текущими знаниями вы точно допишете метод `load_input` в `PostgresqPandasIOManager`. Он необходим для того, чтобы ассеты (или их партиции) читались дальше в пайплайне без труда и ничего не нарушалось. Ну и также на вас остаётся партиционировать ассет `trips`. А также напомню, что чтобы партиционированные ассеты были друг с другом связаны именно в рамках партиций, у них должно совпадать определение партиций.