# Ops, Jobs, Hooks в Dagster

В этом уроке мы углубимся в использование Ops, Jobs и Hooks в Dagster. Мы обсудим, когда лучше использовать Ops вместо SDA, и создадим несколько примеров для работы с базой данных и Telegram API. Этот урок продолжает логику предыдущих уроков и использует доступные ресурсы и кодовую базу.

## Разница между Ops и SDA

В Dagster существуют два основных подхода для определения логики обработки данных: Ops и SDA (Software Defined Assets).

- **SDA**: Это декларативный подход, который позволяет определить, какие данные должны быть материализованы. SDA идеально подходит для задач, где важна зависимость данных и их материализация. SDA позволяет сосредоточиться на том, что нужно сделать, а не как это сделать.

- **Ops**: Это более императивный подход, который предоставляет больше контроля над выполнением операций. Ops лучше использовать для задач, которые требуют выполнения конкретных действий, таких как удаление или обновление данных в базе. Ops позволяют точно указать, как именно должна выполняться операция.

  Давай теперь рассмотрим кейсы, чтобы ты определил, что в них лучше использовать:

{% note warning "Компания "Data Insights" разрабатывает систему отчетности для финансового отдела, где данные о транзакциях и балансе должны быть агрегированы и обновлены ежедневно. Эти отчеты используются для принятия стратегических решений, поэтому важно, чтобы все зависимости между данными были учтены. Процесс обновления должен быть легко отслеживаемым и прозрачным для аналитиков, чтобы они могли быстро реагировать на любые изменения в данных. Учитывая критичность и сложность данных, необходимо обеспечить надежность и предсказуемость процесса." %}

Какой подход в Dagster следует использовать для этой задачи: SDA или Ops?

* **SDA**

  * **Правильный ответ.** SDA идеально подходит для этой задачи, так как позволяет декларативно определить зависимости данных и их материализацию. Это упрощает отслеживание и управление процессом, обеспечивая надежность и предсказуемость.

* **Ops**

  * **Неправильный ответ.** Ops более подходит для задач, требующих выполнения конкретных действий, а не для управления зависимостями данных.

{% endnote %}

{% note warning "Производственная компания "TechGear" внедряет систему управления запасами, где требуется обновлять записи в базе данных при поступлении новых товаров. Процесс должен быть гибким, чтобы разработчики могли быстро вносить изменения в логику обновления данных. Важно, чтобы система позволяла точно контролировать, как выполняются обновления, поскольку любые ошибки могут привести к недостачам или излишкам на складе, что критично для бизнес-процессов компании." %}

Какой подход в Dagster следует использовать для этой задачи: SDA или Ops?

* **SDA**

  * **Неправильный ответ.** SDA больше подходит для декларативного определения зависимостей данных, а не для управления конкретными действиями.

* **Ops**

  * **Правильный ответ.** Ops предоставляют необходимый контроль для выполнения конкретных действий, таких как обновление записей в базе данных, что критично для управления запасами.

{% endnote %}

{% note warning "Организация "EcoAnalytics" занимается сбором и анализом данных об экологических изменениях. Они хотят создать процесс, который автоматически пересчитывает агрегаты данных, такие как средние температуры и уровни загрязнения, при изменении исходных данных. Важно, чтобы процесс был устойчивым к изменениям в структуре данных, так как исследовательские методы и инструменты часто обновляются. Это позволит ученым сосредоточиться на анализе данных, не беспокоясь о технических деталях обработки." %}

SDA или Ops?

* **SDA**

  * **Правильный ответ.** SDA позволяет декларативно описывать зависимости и материализацию данных, что делает процесс устойчивым к изменениям в структуре данных, обеспечивая гибкость для исследователей.

* **Ops**

  * **Неправильный ответ.** Ops не предоставляют такого уровня управления зависимостями и устойчивости к изменениям в структуре данных.Заголовок примечания

{% endnote %}

{% note warning "Компания "CleanData Solutions" специализируется на управлении большими объемами данных для своих клиентов. Им необходимо настроить процесс ETL, который ежедневно удаляет устаревшие данные из хранилища, чтобы оптимизировать использование ресурсов и сократить затраты на хранение. Процесс должен быть максимально оптимизированным и управляемым, чтобы обеспечить бесперебойную работу системы и избежать ненужных задержек, которые могут повлиять на доступность данных для клиентов." %}

Ops или SDA, вот в чём вопрос?

* **SDA**

  * **Неправильный ответ.** SDA не предоставляет необходимого уровня контроля для выполнения таких специфических действий, как удаление данных.

* **Ops**

  * **Правильный ответ.** Ops обеспечивают необходимый контроль и позволяют оптимизировать выполнение конкретных действий, таких как удаление данных, что важно для эффективного управления ресурсами.

{% endnote %}

### Когда использовать Ops

Используйте Ops, когда вам нужно выполнить конкретные действия, которые не обязательно связаны с материализацией данных. Например, удаление или обновление записей в базе данных. Ops предоставляют гибкость и контроль, необходимые для выполнения таких задач.

## Пример: Оп на удаление записи о юзере из базы

Для начала создадим ресурс для работы с базой данных. В файле `resources.py`.

`resources.py`

```python
from dagster import ConfigurableResource
import psycopg2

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
```

Теперь создадим оп, который удаляет запись о пользователе из базы данных PostgreSQL. Например нам надо по запросу клиента удалять записи о нём.
Этот оп будет использовать ресурс для подключения к базе данных и выполнения SQL-запроса на удаление.

`ops.py`

```python
from dagster import op, OpExecutionContext


@op(
    required_resource_keys={'postgres'}
)
def delete_user(context: OpExecutionContext, user_id: int):
    context.resources.postgres.execute(f"DELETE FROM users WHERE id = {user_id}")
    context.log.info(f"User with id {user_id} deleted.")
```

Здесь обратите внимание на несколько вещей:
- Используемый ресурс обхявляется в декораторе, а не как аргумент декорированной функции. Оба варианта приемлемы для опов, но такой немного проще, потому что передать ресурс потом в джобе при варианте через аргумент декорированной функции сложнее.
- Ресурс используется через контекст, как и многое другое в целом в дагстере. Вы обращаетесь к контексту, находите там конкретный ресурс и используете необходимый метод. Как вы понимаете, ресурсов можно использовать несколько в одном опе.

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/ops-jobs-hooks/.files/image.png =1300x600) 

Здесь обратите внимание на Inputs. Оп ожидает, что ему будет передан аргумент user_id целочисленного типа. 

{% note warning "**Задание: Управление данными о продуктах в интернет-магазине**" %}

#### **Контекст:**

Вы работаете в команде разработчиков для интернет-магазина "ShopSmart". Ваша задача — автоматизировать обработку данных о продуктах в базе данных. В рамках этого задания вам нужно реализовать два ключевых процесса:

1. **Удаление устаревших продуктов:** Продукты, которые не были проданы в течение 365 дней, должны быть автоматически удалены из базы данных.

2. **Обновление цен на продукты:** Цены на продукты должны обновляться ежедневно в зависимости от курса валюты. Для этого необходимо использовать API для получения актуальных данных о курсе валют.

#### **Шаги выполнения:**

1. **Создание ресурса для работы с базой данных:**

   * Создайте ресурс **`PostgresResource`** для подключения к базе данных PostgreSQL, аналогично примеру, который вы привели.

2. **Оп для удаления устаревших продуктов:**

   * Реализуйте оп **`delete_old_products`**, который удаляет продукты, не продававшиеся в течение 365 дней. Используйте ресурс для выполнения SQL-запроса на удаление.

   ```python
   from dagster import op, OpExecutionContext
   from .resources import PostgresResource
   
   @op(required_resource_keys={'postgres'})
   def delete_old_products(context: OpExecutionContext):
       query = """
       DELETE FROM products
       WHERE last_sold_date < NOW() - INTERVAL '365 days'
       """
       context.resources.postgres.execute(query)
       context.log.info("Old products deleted.")
   ```

3. **Оп для обновления цен на продукты:**

   * Реализуйте оп **`update_product_prices`**, который обновляет цены на продукты на основе курса валют. Используйте API для получения актуального курса валют.

   ```python
   import requests
   from dagster import op, OpExecutionContext
   
   @op(required_resource_keys={'postgres'})
   def update_product_prices(context: OpExecutionContext, api_url: str):
       response = requests.get(api_url)
       exchange_rate = response.json().get('exchange_rate')
   
       if exchange_rate:
           query = f"""
           UPDATE products
           SET price = base_price * {exchange_rate}
           WHERE currency = 'USD'
           """
           context.resources.postgres.execute(query)
           context.log.info("Product prices updated based on exchange rate.")
       else:
           context.log.error("Failed to fetch exchange rate.")
   ```

4. **Оркестрация и тестирование:**

   * Создайте pipeline, который будет использовать оба опа для выполнения задач. Убедитесь, что все зависимости и ресурсы правильно настроены.

5. **Дополнительное задание (опционально):**

   * Реализуйте SDA для управления зависимостями данных о продуктах, чтобы обеспечить автоматическое обновление агрегатов данных, таких как средняя цена продукта, после выполнения опов.

{% endnote %}

&nbsp;

## Пример: Оп на изменение записи о юзере из базы

Теперь создадим оп, который изменяет запись о пользователе. Этот оп будет принимать идентификатор пользователя и новые данные для обновления.

`ops.py`

```python
@op(required_resource_keys={'postgres'})
def update_user(context: OpExecutionContext, user_id: int, new_data: dict):
    set_clause = ', '.join([f"{key} = '{value}'" for key, value in new_data.items()])
    context.resources.postgres.execute(f"UPDATE users SET {set_clause} WHERE id = {user_id}")
    context.log.info(f"User with id {user_id} updated with {new_data}.")
```

{% note warning "Заголовок примечания" %}

**Создайте оп, который извлекает и возвращает данные о пользователе по его идентификатору. Оп должен логировать информацию о пользователе.**

{% endnote %}

## Пример: Оп на удаление статистики юзера из базы

Создадим оп для удаления статистики пользователя. Этот оп будет использоваться для очистки данных, связанных с пользователем.

`ops.py`

```python
@op(required_resource_keys={'postgres'})
def delete_user_stats(context: OpExecutionContext, user_id: int):
    context.resources.postgres.execute(f"DELETE FROM user_stats WHERE user_id = {user_id}")
    context.log.info(f"Statistics for user with id {user_id} deleted.")
```

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/ops-jobs-hooks/.files/image-1.png =1293x600) 

{% note warning "Заголовок примечания" %}

Создайте оп, который массово обновляет статус всех пользователей, зарегистрированных до определенной даты. Оп должен принимать дату и новый статус.

{% endnote %}

А теперь небольшой тест)

{% note warning "Какой из следующих сниппетов кода правильно реализует оп для удаления пользователя из базы данных PostgreSQL?" %}

&nbsp;

**Вариант A:**

```python
@op(required_resource_keys={'postgres'})
def remove_user(context: OpExecutionContext, user_id: int):
    context.resources.postgres.execute(f"DELETE FROM users WHERE user_id = {user_id}")
    context.log.info(f"User with id {user_id} removed.")
```

* **Правильный ответ.** Этот сниппет правильно использует SQL-запрос **`DELETE FROM`** для удаления пользователя из таблицы **`users`** по **`user_id`**. Также корректно используется метод **`execute`** для выполнения запроса.

**Вариант B:**

```python
@op(required_resource_keys={'postgres'})
def remove_user(context: OpExecutionContext, user_id: int):
    context.resources.postgres.execute(f"DROP FROM users WHERE id = {user_id}")
    context.log.info(f"User with id {user_id} removed.")
```

* **Неправильный ответ.** В SQL нет команды **`DROP FROM`** для удаления записей. **`DROP`** используется для удаления таблиц или баз данных, а не записей. Для удаления записей следует использовать **`DELETE FROM`**.

**Вариант C:**

```python
@op(required_resource_keys={'postgres'})
def remove_user(context: OpExecutionContext, user_id: int):
    context.resources.postgres.execute(f"DELETE WHERE id = {user_id} FROM users")
    context.log.info(f"User with id {user_id} removed.")
```

* **Неправильный ответ.** В этом варианте неправильно сформирован SQL-запрос. Сначала должно идти **`DELETE FROM`**, а затем **`WHERE`** с условиями. Текущая структура запроса не соответствует синтаксису SQL.

**Вариант D:**

```python
@op(required_resource_keys={'postgres'})
def remove_user(context: OpExecutionContext, user_id: int):
    context.resources.postgres.execute(f"REMOVE FROM users WHERE id = {user_id}")
    context.log.info(f"User with id {user_id} removed.")
```

* **Неправильный ответ.** В SQL нет команды **`REMOVE FROM`** для удаления записей. Для удаления записей используется **`DELETE FROM`**.

{% endnote %}

{% note warning "Какой из следующих сниппетов кода правильно реализует оп для обновления данных о пользователе в базе данных?" %}

&nbsp;

&nbsp;

**Вариант A:**

```python
@op(required_resource_keys={'postgres'})
def update_user_data(context: OpExecutionContext, user_id: int, new_data: dict):
    set_clause = ', '.join([f"{key} = '{value}'" for key, value in new_data.items()])
    context.resources.postgres.execute(f"UPDATE users SET {set_clause} WHERE id = {user_id}")
    context.log.info(f"User with id {user_id} updated.")
```

* **Правильный ответ.** Этот сниппет правильно формирует строку **`SET`** для SQL-запроса, используя правильный синтаксис для обновления данных с учетом ключей и значений из словаря **`new_data`**.

**Вариант B:**

```python
@op(required_resource_keys={'postgres'})
def update_user_data(context: OpExecutionContext, user_id: int, new_data: dict):
    set_clause = ', '.join([f"{key} = {value}" for key, value in new_data.items()])
    context.resources.postgres.execute(f"UPDATE users SET {set_clause} WHERE id = {user_id}")
    context.log.info(f"User with id {user_id} updated.")
```

* **Неправильный ответ.** В этом варианте отсутствуют кавычки вокруг значений в **`SET`**-части запроса, что может привести к ошибкам при выполнении запроса, особенно если значения являются строками.

**Вариант C:**

```python
@op(required_resource_keys={'postgres'})
def update_user_data(context: OpExecutionContext, user_id: int, new_data: dict):
    set_clause = ' AND '.join([f"{key} = '{value}'" for key, value in new_data.items()])
    context.resources.postgres.execute(f"UPDATE users SET {set_clause} WHERE id = {user_id}")
    context.log.info(f"User with id {user_id} updated.")
```

* **Неправильный ответ.** В этом варианте используется **`AND`** вместо запятой для разделения ключ-значение пар в **`SET`**-части запроса. Это не соответствует синтаксису SQL для обновления нескольких столбцов.

**Вариант D:**

```python
@op(required_resource_keys={'postgres'})
def update_user_data(context: OpExecutionContext, user_id: int, new_data: dict):
    set_clause = ', '.join([f"{key} = '{value}'" for key, value in new_data.items()])
    context.resources.postgres.execute(f"MODIFY users SET {set_clause} WHERE id = {user_id}")
    context.log.info(f"User with id {user_id} updated.")
```

* **Неправильный ответ.** В SQL нет команды **`MODIFY`** для обновления записей. Для обновления записей используется **`UPDATE`**.

{% endnote %}

{% note warning "Какой из следующих сниппетов кода правильно реализует оп для извлечения данных о пользователе из базы данных?" %}

&nbsp;

**Вариант A:**

```python
@op(required_resource_keys={'postgres'})
def fetch_user(context: OpExecutionContext, user_id: int):
    query = f"SELECT FROM users WHERE id = {user_id}"
    with context.resources.postgres.execute(query) as cursor:
        user_data = cursor.fetchone()
    context.log.info(f"Fetched user data: {user_data}")
    return user_data
```

* **Неправильный ответ.** В этом варианте отсутствует **`*`** после **`SELECT`**, что делает запрос некорректным. Для извлечения всех столбцов необходимо использовать **`SELECT *`**.

**Вариант B:**

```python
@op(required_resource_keys={'postgres'})
def fetch_user(context: OpExecutionContext, user_id: int):
    query = f"SELECT * FROM users WHERE id = {user_id}"
    with context.resources.postgres.execute(query) as cursor:
        user_data = cursor.fetchone()
    context.log.info(f"Fetched user data: {user_data}")
    return user_data
```

* **Правильный ответ.** Этот сниппет правильно использует **`SELECT *`**, чтобы извлечь все данные о пользователе из таблицы **`users`**. Также корректно используется метод **`execute`** для выполнения запроса и **`fetchone`** для получения одной записи.

**Вариант C:**

```python
@op(required_resource_keys={'postgres'})
def fetch_user(context: OpExecutionContext, user_id: int):
    query = f"SELECT id, name FROM users WHERE user_id = {user_id}"
    with context.resources.postgres.execute(query) as cursor:
        user_data = cursor.fetchone()
    context.log.info(f"Fetched user data: {user_data}")
    return user_data
```

* **Неправильный ответ.** В этом варианте используется **`user_id`** в условии **`WHERE`**, но в запросе **`SELECT`** указаны только **`id`** и **`name`**. Если необходимо извлечь все данные, следует использовать **`SELECT *`**. Также важно убедиться, что условие **`WHERE`** соответствует полю, которое есть в таблице.

**Вариант D:**

```python
@op(required_resource_keys={'postgres'})
def fetch_user(context: OpExecutionContext, user_id: int):
    query = f"GET * FROM users WHERE id = {user_id}"
    with context.resources.postgres.execute(query) as cursor:
        user_data = cursor.fetchone()
    context.log.info(f"Fetched user data: {user_data}")
    return user_data
```

* **Неправильный ответ.** В SQL не существует команды **`GET *`**. Для извлечения данных используется команда **`SELECT *`**.

{% endnote %}

&nbsp;

## Графы и Джобы

Объединим наши опы в граф и создадим джобу. Графы позволяют объединять несколько опов в логическую последовательность, а джобы — это единицы выполнения, которые можно запускать.

`graph.py`

```python
from dagster import graph
from .ops import delete_user, delete_user_stats, update_user

@graph
def user_cleanup_graph(user_id: int):
    delete_user(user_id)
    delete_user_stats(user_id)
user_cleanup_job = user_cleanup_graph.to_job()
```

В целом тут всё просто. Отмечу только передачу user_id. Указав его как ургмент графа, вы сможете при запуске джобы, созданной из графа, передавать айди конкретного юзера для удаления.

На двух предыдущих скринах вы уже видели этот граф в составе джобы.

## Запуск в UI

После создания джобы, вы можете запустить её через UI Dagster. Перейдите в раздел Jobs, выберите `user_cleanup_job` и запустите её, указав необходимые параметры. Это позволяет визуально контролировать выполнение и отслеживать статус.

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/ops-jobs-hooks/.files/image-2.png =2540x358) 

Вот здесь выбираем user_cleanup_job

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/ops-jobs-hooks/.files/image-3.png =1254x600) 

Далее вкладку Launchpad.

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/ops-jobs-hooks/.files/image-4.png =1295x600) 

Мы видим страницу конфигурации будущего запуска. Конфигурация задаётся в формате yaml. Сразу уже заданы конфигурации ресурсов, потому что мы их задали на уровне кода. (Здесь есть ресурс для хуков, про них далее). Под редактором указаны текущие ошибки в конфигурации. Текстом слева и в качестве подсвеченных красным "чипсов" справа. Сейчас мы видим, что не хватает ключа inputs. Начнём его добавлять и увидим справа от редактора подсказки по названиям и типам данных.

Пока мы не устраним ошибки, кнопка Launch остаётся серой, то есть запустить не получится. Давайте укажем юзера, информацию о котором мы собираемся удалить.

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/ops-jobs-hooks/.files/image-5.png =1243x600)

Сейчас джоба существует в ручно режиме. У нас нет автоматизации на её выполнение. Но если мы захотим сделать сенсор (например, который реагирует на сообщение в канале поддержке о том, что юзера с таким-то айди надо удалить), там явно надо будет указать конфигурацию конкретного RunRequest 

## Хуки

Хуки в Dagster позволяют выполнять действия до или после выполнения опов. Это полезно для интеграции с внешними системами, такими как уведомления в Telegram.

### Отправка хука со статусом в Telegram

Создадим ресурс для работы с Telegram API и хук для отправки сообщений. Это позволит получать уведомления о статусе выполнения джоб. Инструкция по созданию бота в Telegram: https://core.telegram.org/bots/tutorial

Код создадим в файле `hooks.py`. Ресурс для работы с Telegram API будет создан в файле `resources.py`. Как найти чат айди в телеграме: https://stackoverflow.com/questions/32423837/telegram-bot-how-to-get-a-group-chat-id#32572159

`resources.py`

```
from dagster import ConfigurableResource
import requests

class TelegramResource:
    token: str
    chat_id: str
    
    def send_message(self, message: str):
        url = f"https://api.telegram.org/bot{self.token}/sendMessage"
        data = {"chat_id": self.chat_id, "text": message}
        requests.post(url, data=data)
```

`hooks.py`

```python
from dagster import HookContext, success_hook, failure_hook
from .resources import TelegramResource

@success_hook(required_resource_keys={'telegram'})
def notify_success(context: HookContext):
    context.resources.telegram.send_message(f"Op {context.op.name} succeeded.")

@failure_hook(required_resource_keys={'telegram'})
def notify_failure(context: HookContext):
    context.resources.telegram.send_message(f"Job {context.op.name} failed.")
```

Теперь мы можем добавлять хуки к существующим джобам таким образом. Запустите и проверьте получение уведомлений в Telegram.

```python
user_cleanup_job = user_cleanup_graph.to_job(hooks={notify_success, notify_failure})
```

Не забудьте добавить ресурсы и джобы в `__init__.py`

## Заключение

В этом уроке мы рассмотрели, как использовать Ops для выполнения конкретных действий, как объединять их в графы и джобы, и как использовать хуки для отправки уведомлений. Эти инструменты позволяют более гибко управлять вашими конвейерами данных в Dagster, обеспечивая как автоматизацию, так и контроль 