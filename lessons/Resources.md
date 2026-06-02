# Ресурсы

Вообще для общения с внешним миром в дагстере надо создавать так называемые Resources. Ресурс в общем виде - это класс, наследуемый от класс ConfigurableResource. Методы этого класса как раз и позволяют работать с внешним миром. Что может быть ресурсовм:

* внешний API (rest, grpc, graphql)

* подключение к БД

* брокеры сообщений (кафка, рэббит)

* кэши

* всё что угодно

Ресурс - это не обязательно получение данных. Это может быть отправка запроса на удаление в БД. Или отправка сообщения в телеграм. Ресурсы могут быть использованы не только в SDA, но и  в Ops-Jobs, можно их использовать в сенсорах и в хуках на рассылку алёртов.

### Творческое задание

Я сейчас приведу очень абстрактный пример ресурса, а вы попытайтесь сделать собственный ресурс для отправки сообщений в телеграм. Это полезный ресурс, который мы будем использовать в уроке про Hooks. Сделав его сейчас - вы сократите себе время в будущем и потренеруетесь заодно.

Итак, в общем виде ресурс - это что-то такое.

```python
from dagster import ConfigurableResource, asset, AssetExecutionContext, Definitions, EnvVar

class DummyResource(ConfigurableResource):
    str_attr: str
    int_attr: int
    bool_attr: bool

    def dummy_method(self):
        return f'{self.str_attr} {self.int_attr} {self.bool_attr}'


@asset
def dummy_asset(context: AssetExecutionContext, dummy_resource: DummyResource):
    context.log.info(dummy_resource.dummy_method())
    return dummy_resource.dummy_method()

defs = Definitions(
    assets=[dummy_asset],
    resources={
        'dummy_resource': DummyResource(str_attr=EnvVar('STR_ATTR'), int_attr=int(EnvVar('INT_ATTR')), bool_attr=bool(EnvVar('BOOL_ATTR')))
    }
)

```

Выглядит всё очень просто. Но есть несколько важных моментов. Думаю, что с определением ресурса всё более-менее понятно, особенно для опытных питонистов. Пройдёмся по их использованию.

### Ресурс в ассетах

Обращаю особое внимание на такую деталь, как аргумент в декорированной функции dummy_asset. При объявлении мы указали, что ассет использует аргумент с именем dummy_resource класс DummyResource. Но при этом мы же функцию нигде явно не вызываем, это делает дагстер уже после деплоя. Как он поймёт, какой именно ресурс использовать? А по названию и поймёт.

Все ресурсы объявляются в Definitions. Прямо как если бы мы создавали экземпляр класса. Важно присвоить экземпляр класса правильному ключу в словаре ресурсов. То есть ключу с правильным названием. Пример: у нас в ассете аргумент называется dummy_resource. Значит дагстер будет искать в словаре дефиниций значение по этому ключу. Малейшая опечатка и всё, ресурс не найден, ассет не материализовать.

### Атрибуты

Наш ресурс использует три атрибуты, которые надо передать в Definitions. Но что если мы не хотим передавать их явно в коде, а хотим использвать переменные окружения системы?

Вообще у дагстера есть два подхода для работы с переменными окружения:

* Стандартный через os.environ\[‘MY_VARIABLE’\].

* Встроенный  класс EnvVar.

Классически os.environ подставляет значение один раз при загрузке в дагстер, то есть если использовать его в дефиниции ресурсов, мы сможем увидеть значения наших переменных окружения прямо в UI. Что не очень отвечает требованиям секретности. Для того, чтобы переменная окружения использовалась только в момент непосредственной инициализации ресурса (то есть создания экземпляра класса при материализации ассета), надо использовать EnvVar. Ну и важный момент, что если атрибут у вас не строкового типа, привести типы надо явно.

### Скутеры

![](https://c.tenor.com/zSNAopYTpREAAAAd/scrubs.gif)

*Ладно, у нас немного другие скутеры*

Я подготовил простой REST API для получения данных о скутерах. Документацию вы можете найте по адресу: https://inzhenerka-scooters-rest-api.fly.dev/docs

Теперь я добавлю код для получения данных о юзерах, а вам надо будет дописать код для получения статистики. Поработайте плотно с документацией. Плюс дебажить удобно в ноутбуке. Вы можете прямо объявить ресурс, создать экземпляр и использовать его методы. Но для начала создадим файл resources.py

 resources.py

```python
from dagster import ConfigurableResource, AssetExecutionContext
from requests import request
from pandas import DataFrame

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

```

В целом всё довольно просто. Мы объявили класс с атрибутами токен и хост (у которого есть дефолтное значение). В нём есть метод на получение списка юзеров по апи. Обращаю ваше внимание на аргумент context. Мы уже использовали его в прошлом уроке для того, чтобы выводить какие-то кастомные логи. Давйте закончим с использованием этого ресурса и потом немного поговорим о душных абстракциях.

Наш users SDA теперь можно переписать так:

```python
@asset
def users(context: AssetExecutionContext, scooters_api: ScootersResource) -> DataFrame:
    return scooters_api.get_users(context=context)
```

Мы уже говорили выше, как при материализации будет получаться экземпляр класс ScootersResource, давайте применим это знание в init.py

```python
from dagster import Definitions, load_assets_from_modules, load_asset_checks_from_modules, EnvVar
from inzhenerka_dagster import assets

from inzhenerka_dagster.resources import ScootersResource

all_assets = load_assets_from_modules([assets])
all_checks = load_asset_checks_from_modules([assets])

definitions = Definitions(
    assets=all_assets,
    asset_checks=all_checks,
    resources={
        'scooters_api': ScootersResource(api_key=EnvVar('SCOOTERS_API_KEY'))
    }
)
```

В целом на этом всё. Вы можете запускать `dagster dev -m <название вашего пакета>` и материализовать ассет users.

### Минутка духоты

В данном конкретном случае использование ресурса немного излишне. У нас всего один метод и один ассет. Применять изменения можно было бы прямо в нём. Однако всё в наших руках и мы можем написать методы под каждый эндпоинт и использовать их в ассетах. Тогда польза от ресурса будет гораздо выше. Это и есть ваше задание: добавить методы в ресурс ScootersResource (обратите внимение на документацию и параметры) и использовать эти методы в подходящих ассетах. Особое уважение тому, кто наоборот, оставит только один ультрауниверсальный метод, где будет заложена вся возможная логика получения данных из апи.