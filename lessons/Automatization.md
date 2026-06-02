Мы задекларировали несколько ассетов. Выстроили их в пайплайн. И классно можем запускать это руками из UI. Но думаю, что вряд ли и вы и ваши заказчики будут ждать, что вы просто по расписанию будете на кнопку нажимать. Надо это автоматизировать. И здесь есть несколько вариантов:

* Declarative automation. Довольно сложный и абстрактный способ автоматизировать. Зато самый гибкий. Тут вы можете прямо очень стройно и индивидуально выстроить автоматизацию внутри пайплайна.

* Schedules. Просто запуск по расписанию. На самом деле расписания работают только с джобами, так что ассеты придётся запаковать в джобы. Инструмент тоже довольно гибкий.

* Sensor. В целом иснтрумент для создания каких-то триггеров. Например он будет ходить в какой-то внешний ресурс и проверяет условие. Если оно выполнено - может запустить какую-то джобу. А может и нет. Главная фишка - хранит значение некого курсора, от которого можно отталкиваться. Например можно ходить в топик кафки и прочерять новые сообщения. И при накоплении какого-то количества - вычитать (а лучше запустить джобу на вычитку), записать новый курсор и продолжить опрашивать топик.

### Declarative automation

Чтобы автоматизировать материаилзацию ассета, достаточно в декораторе asset в аргумент automation\_condition передать AutomationCondition с каким-то из трёх методов:

* AutomationCondition.on\_cron(schedule='\<your schedule\>') - просто запуск по расписанию.

* AutomationCondition.on\_missing() - запускает материализацию, если все предыдущие ассеты в пайплайне обновились, а этот ещё нет. Яркий пример - партиции. Когда появилась новая партиция в ассете с такой автоматизацией, материализация этой партиции будет выполнена не сразу, а как только все зависимости материализуются.

* AutomationCondition.eager() - материализует ассет, если он ещё ни разу не был материализован или его зависимости изменились, а он ещё нет.

Самое важное, что нужно понять в декларативной автоматизации: она учитывает все зависимости ассета. И если надо что-то запускать без оглядки на ошибки в предыдущих ассетах - надо явно использовать кондиции. Вот [тут](https://docs.dagster.io/guides/automate/declarative-automation/customizing-automation-conditions/) можно почитать.

Также я не являюсь сторонником декларативной автоматизации. Потому даже примеры приводить не буду.

### Asset Jobs

Теперь давайте обсудим более классический подход: создание джоб и расписаний. Чтобы автоматизировать ассеты, нам надо их оформить в джобы. А даже лучше в одну джобу (чтобы запускать весь пайплайн). Давайте сделаем это. Создадим файл jobs.py

```python
from .assets import events, event_types, events_clean
from dagster import define_asset_job, DailyPartitionsDefinition

pipeline_job = define_asset_job(
    name='pipeline_job',
    selection=[events, event_types, events_clean],
    partitions_def=DailyPartitionsDefinition(start_date='2023-06-01', end_date='2023-08-30')
)


```

И не забудем соответствующим образом поменять init . py

```
from dagster import Definitions, EnvVar
from .assets import events, event_types, events_clean
from .iomanagers import PostgresqPandasIOManager
from .resources import ScootersResource
from .jobs import pipeline_job

definitions = Definitions(
    assets=[events, event_types, events_clean],
    jobs=[pipeline_job],
    resources={
        'scooters_api': ScootersResource(api_key=EnvVar('SCOOTERS_API_KEY')),
        'postgres_pandas_io_manager': PostgresqPandasIOManager(
            host=EnvVar('POSTGRES_HOST'),
            port=int(EnvVar('POSTGRES_PORT').get_value()),
            user=EnvVar('POSTGRES_USER'),
            password=EnvVar('POSTGRES_PASSWORD'),
            dbname=EnvVar('POSTGRES_DB')
        )

    }
)
```

Во вкладке **Jobs** теперь есть наша джоба. Давайте зайдём в неё и запустим. Нажав кнопку Materializa all, вы попадёте в окно выбора партиций. Выбрав какую-то дату, нажмите запуск.

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/avtomatizacija/.files/image-2.png =1215x600)

Давайте посмотрим на запущенный в итоге ран.

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/avtomatizacija/.files/image-1.png =1217x600)

На что обратить внимание: ассеты внутри джобы чётко уложены в пайплайн, все зависимости соблюдены. Также джоба явно партиционирована (хотя в целом это не обязательное условие), что позволяет проще работать с партиционированными ассетами.

### Schedule

Но всё равно это не очень похоже на автоматизацию. Давайте напишем расписание для нашей джобы. Тут у нас есть три пути.

Первый подход - через класс ScheduleDefinition. Он более прямой и не такой гибкий. Я бы не советовал его использовать.

Второй для партиционированных джоб - ровно такая же функция для создания расписания.

```python
from dagster import ScheduleDefinition, schedule, build_schedule_from_partitioned_job
from .jobs import pipeline_job

pipeline_schedule = build_schedule_from_partitioned_job(
    name='pipeline_schedule',
    job=pipeline_job,
    minute_of_hour=0,
    hour_of_day=1
)
```

Здесь важно отметить, когда запускается очередная джоба, когда материализуется очередная партиция. В функции явно указан час и минута запуска. Каждый новый день в это время и будет запускаться материализация новой партиции.

Третий вариант: тоже своего рода декларативный через декоратор schedule

```python
from dagster import schedule, RunRequest
from datetime import datetime, timedelta
from .jobs import pipeline_job


@schedule(
    job=pipeline_job,
    cron_schedule='0 0 * * *',
    execution_timezone='UTC'
)
def pipeline_schedule():
    for i in range(10):
        yield RunRequest(
            partition_key=(datetime.now().date() - timedelta(days=i)).strftime('%Y-%m-%d'),
            run_key=f'pipeline_schedule_{i}'
        )


```

Этот подход хорош тем, что мы можем реализовать почти любую логику для запуска ранов. Как видим в коде, здесь нам явно зайилдить RunRequest. Это объект явно вызывает раны джоб. Джобу мы указываем в самом декораторе. Данное конкретное расписание при каждом тике (обратите внимание на значение аргумента cron\_schedule в декораторе) будет запускать десять ранов. По одному на десять последних партиций начиная с сегодняшней.

Так как у нас партиции не продолжаются, а заканчиваются 30м августа 2023 года, то мы остановимся на варианте с build\_schedule\_from\_partitioned\_job.

Расписание в UI выглядит так

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/avtomatizacija/.files/image-3.png =1902x372)

Включить его можно тумблером. А вот внутри можно даже потестировать.

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/avtomatizacija/.files/image-4.png =1878x462)

В Preview tick result можно выбрать конкретный тик расписания и посмотреть, какого характера ран будет запрошен для джобы. И даже выполнить этот ран.

### Sensor

Сенсоры похожи на расписания. И декларируются они также (я опять же советую подход с декораторами). Вместо явного расписания там задаётся интервал срабаывания (**minimum\_interval\_seconds**). Но основное отличие заключается в том, что там есть курсор, зашитый в контекст (SensorEvaluationContext, его можно передавать в качестве аргумента декорированной функции). И этот курсор хранит некий последний стейт. Давайте я предложу пример, вы почитаете [документацию](https://docs.dagster.io/api/python-api/schedules-sensors#sensors) по контексту сенсоров (обратите внимание на атрибут cursor и метод update\_cursor()).

Создайте сенсор, который будет забирать юзеров из scooters api по мере их появления. То есть вам надо прочитать юзеров, посмотреть, какой айдишник последний, сравнить его с курсором (обязательно обработать случай, когда курсор ещё пустой) и запустить материализацию ассета users, если айдишник по факту выше, чем записанный в курсоре. Также важно иметь ввиду, что сенсор привязан к джобе и нужен также RunRequest для её запуска. Хотя в общем сенсор может быть и не привязан. Вы можете там вообще просто какую-то общую логику реализовать, если вам нужен курсор. В остальных случаях для общей императивной логики подойдут Ops-Jobs