# Менеджеры

До этого темы менеджеров мы касались один раз, когда сохраняли материализацию ассета в памяти, а не на диске. Давайте поговорим подробнее про это. Input/Output менеджеры управляют результатами материализации ассетов. На этом в принципе определение и заканчивается, но пока не очень понятно, что же именно происходит.

Если ресурсы - это окно во внешний мир и абстракция над внешними системами, происходящее внутри которых вас мало интересует, то менеджеры - это абстракция для управления данными как раз в ваших системах, в тех, где вы непосредственно работаете. Самый простой пример (как раз наш): REST API - требует ресурса, потому что мы получили оттуда данные и всё, а наша PostgreSQL база, куда мы складываем данные, где мы их преобразовываем - требует менеджера. Потому что менеджер закрывает две важных задачи: запись данных в систему и чтение этих данных оттуда. А у нас как раз такая история

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/iomanager/.files/image.png =1744x600)

events\_clean явно зависит от events. То есть мы events прочитаем, положим в базу данных, а потом уже будем использовать в качестве основы для других ассетов (в нашем случае events\_clean).

## И опять душная теория

Есть большой вопрос, а стои ли прямо сырые данные записывать в хранилище, а потом их переиспользовать. И вопрос этот как всегда зависит от каждого уникального случая. Я в целом считаю, что сырьё лучше сохранять. Потому что это один из главных источников истины и когда возникнут вопросы в правильности данных в ваших витринах, вы всегда можете обратиться к сырым данным чтобы урегулировать любые разночтения (при этом ошибки в записи никто не отменял, конечно, за этим надо следить). То есть казалось бы, зачем в нашем случае явно сохранять events в хранилище? Можно же использовать даже InMemoryIOManager и в пайплайне всё будет окей, events\_clean получит свои входные данные из памяти, преобразует и запишет уже в хранилище. И в каких-то случая это вполне справедливо. Но не отменяет вовсе того, что использование менеджеров удобно хотя бы по той же причине, что использование ресурсво - у вас есть одна абстракция и вы работаете с ней, а не занимаетесь такими мелочами, как чтение и запись в каждом ассете.

### Давайте сохранять

И так, у нас есть PostgreSQL. Почему? Потому что отличная бесплатная система управления базами данных (СУБД) с открытым исходным кодом. Для учебных целей вполне хватит. Вы можете по официальным гайдам установить её локально. А можете использовать, например, [Supabase](https://supabase.com/). Это облачное решение с бесплатным тиром (зарегистрироваться вы там можете с использованием своего гитзаб аккаунта). Кроме постгреса там много ещё чего, но нам нужна будет только база данных. Да и в целом курс предполагает, что вы знакомы как с питоном, так и с базами данных.

По аналогии с ресурсами, у дагстера есть класс-заготовка для менеджеров: ConfigurableIOManager. С этого и начнём.

```python
from dagster import ConfigurableIOManager, OutputContext, InputContext
from pandas import DataFrame

class MyAwesomeIOManager(ConfigurableIOManager):
    def handle_output(self, context: OutputContext, obj: DataFrame) -> None:
        context.log.info(f"Handling output for table {'_'.join(context.asset_key.path)}")
        save(obj)
    
    def load_input(self, context: InputContext) -> DataFrame:
        context.log.info(f"Loading input for table {'_'.join(context.asset_key.path)}")
        return read('_'.join(context.asset_key.path))
```

Расскажу про ключевые моменты здесь:

* handle\_output - обязательный метод класс для всех менеджеров. Именно с таким названием, так как дагстер будет искать именно его после материализации вашего ассета. Этот метод берёт полученный объект и записывает его. Как вы понимаете, чисто теоретически вы можете написать там что угодно, не обязательно сохранение объекта, это уже будет на вашей совести, но в подавляющем большинстве случаев это будет именно сохранение данных материализованного ассета в вашей системе.

* load\_input - тоже самое, что handle\_output, только наоборот. Этот метод читает данные, которые относятся к конкретной материализации конкретного ассета в вашей системе и сохраняет их в памяти для использования другими ассетами, если они того требуют. То есть, если посмотреть ещё раз на нашу картинку с пайплайном, events\_clean требует данных из events. По умолчанию дагстер использует внутреннее хранилище файловое с собственным файловым форматом. При запуске вы наверняка видели в рабочей директории временные директории. Там в том числе хранятся и материализации ассетов. Когда вы материализуете events (отдельно или вместе со всем пайплайном), данные сохраняются в файл. Когда вы материализуете events\_clean, он потребует материализованных данных ассета events. Если этот ассет не материализован, у вас появится предупреждение об этом. Вы всё ещё сможете запустить материализацию ассета, но скорее всего она вернётся с ошибкой.

В целом всё понятно: нужен абстрактный класс, у которого будут методы для сохранения объекта определённого типа где-то и как-то, но с важным условием, что потом это можно будет прочитать в тот же тип, что и был на входе. Осталось дело за малым - написать класс, который будет иметь методы для записи и чтения pandas датафреймов в PostgreSQL. Я начну, а вы продолжите.

```python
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
                context.log.info(f"Table {table_name} exists")
                context.log.info(f"Dropping table {table_name}")
                context.log.debug(f"Drop query: {text(f'DROP TABLE IF EXISTS {table_name}')}")
                conn.execute(text(f"DROP TABLE IF EXISTS {table_name}"))
	    assert 'columns' in context.definition_metadata, context.log.error("No columns in metadata")
            columns = context.definition_metadata.get('columns')
            create_query = text(f"CREATE TABLE {table_name} ({', '.join([f'{name} {type}' for name, type in columns.items()])})")
            context.log.info(f"Creating table {table_name}")
            context.log.debug(f"Create query: {create_query}")
            conn.execute(create_query)
            context.log.info(f"Table {table_name} created")
            conn.commit()
        context.log.info(f"Inserting data into table {table_name}")
        obj.to_sql(table_name, self._get_engine(context), if_exists='append', index=False)
```

Давайте коротко пройдёмся по методам.

Нам надо подключиться к базе Supabase. Перейдя по этой [ссылке](https://supabase.com/dashboard/projects), там надо создать новый проект и придумать пароль. Сохраните его, это пароль от базы.

 ![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/iomanager/.files/image-1.png =1100x600) 

Создайте новый проект и придумайте пароль.
 ![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/iomanager/.files/image-2.png =1106x600) 

Пароль сохраните.

 ![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/iomanager/.files/image-3.png =1099x600) 

После этого всего вы поадаете на главный экран проекта и вам тут нужна кнопка Connect.

Там вам нужны параметры из Transaction pooler. Пароль вводите сохранённый на этапе создания базы. В идеале, конечно, создать отдельного технического юзера для подключения из дагстера, это будет примером хорошего проектирования сервиса.

 ![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/iomanager/.files/image-4.png =1396x600) 

Давайте далее разберём метод handle\_output. По сути здесь самое важное - конструктор названия таблицы. Обратите внимение, откуда я беру идентификатор ассета: он хранится в переменной context класса OutputContext. В ней вообще масса всего интересного есть и я очень советую изучить этот класс: https://docs.dagster.io/_apidocs/io-managers#dagster.OutputContext .

Далее идёт проверка, существует таблица или нет и если она существует, то её надо удалить. И далее надо создать опять таблицу и залить в неё данные из pandas датафрейма. Вместо удаления таблицы можно сделать truncate. Также обращаю ваше внимание, что drop-create производится в рамках одной транзакции для надёжности.

Самое интересное здесь опять в переменной context. Мы извлекаем из неё словарь definition\_metadata. Это то, что мы добавляем в аргумент metadata в декораторе asset. При материализации в нашем случае метод handle\_output ожидает наличия записи в словаре metadata с ключом columns. Это будет словарь колонка-тип данных для указания схемы данных нашего ассета.

```python
@asset(
    io_manager_key='postgres_pandas_io_manager',
    metadata={
        'columns':{
            'id': 'INT PRIMARY KEY',
            'first_name': 'VARCHAR(255)',
            'last_name': 'VARCHAR(255)',
            'phone': 'VARCHAR(255)',
            'sex': 'VARCHAR(255)',
            'birth_date': 'DATE'
        }
    }
)
def users(context: AssetExecutionContext, scooters_api: ScootersResource) -> DataFrame:
    return scooters_api.get_users(context=context)
```

Теперь ваша очередь: напишите метод load\_input.

### Запускаем

В предыдущем блоке кода обратите внимение на аргумент io\_manager\_key. Туда мы передаём название нашего подключения к базе, то есть определяем как создаётся конкретный экземпляр класса IOManager.

```python
from dagster import Definitions, load_assets_from_modules, load_asset_checks_from_modules, EnvVar
from inzhenerka_dagster import assets
from inzhenerka_dagster.iomanagers import PostgresqPandasIOManager
from inzhenerka_dagster.resources import ScootersResource

all_assets = load_assets_from_modules([assets])
all_checks = load_asset_checks_from_modules([assets])

definitions = Definitions(
    assets=all_assets,
    asset_checks=all_checks,
    resources={
        'scooters_api': ScootersResource(api_key=EnvVar('SCOOTERS_API_KEY')),
        'postgres_pandas_io_manager': PostgresqPandasIOManager(
            host=EnvVar('POSTGRES_HOST'),
            port=int(EnvVar('POSTGRES_PORT').get_value()),
            user=EnvVar('POSTGRES_USER'),
            password=EnvVar('POSTGRES_PASSWORD'),
            dbname=EnvVar('POSTGRES_DBNAME')
        )
    }
)

```

Это init файл. Здесь самое важное - где мы определяем подключение для нашего менеджера. Он выступает отдельным ключом (с именем postgres\_pandas\_io\_manager) в словаре, который является значением аргумента resources. И там мы можем явно передать наше подключение (не советую). Или использовать EnvVar. Который всегда возвращает строковый тип, его надо будет явно преобразовать