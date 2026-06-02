Итак, мы написали код, протестировали локально, нас все устраивает, теперь надо его задеплоить. В этой статье я на примере деплоя в Docker расскажу о концепциях дагстера в разрезе инфраструктуры, какие есть полезные настройки и все такое. Важно понимать, что мы не девопсы и я не буду писать подробный гайд деплоя в Kubernetes. К тому же деплой в докере или в облаке на отдельных виртуальных машинах может быть ничуть не хуже.

## Четыре составляющие

Дагстер как сервис состоит из четырех компонентов:

* Code Location — сервис, который хранит в себе код, логику преобразований, проверок и всего такого. То есть именно ETL-код, который вы написали. Работает он как GRPC-сервер, который отдает ответ с кодом при запросе к нему. Точнее говоря, это не буквально ваш код, а уже преобразованные инструкции, удобные для обработки на стороне клиента.

* Daemon — это воркер, который проверяет тики расписаний и сенсоров, распределяет очереди запусков. В общем, не дает разводить хаос.

* Storage — это хранилище для логов, метаданных запусков и другой "исторической" информации. В качестве СУБД можно выбрать postgres, mysql или sqlite. На самом деле есть еще одно хранилище — файловое, для stdout и stderr, а также метаданных, которые не сохранить в БД, но про них поговорим отдельно.

* Webserver — это центральный компонент, который объединяет все части системы, предоставляет пользовательский интерфейс и служит точкой управления для всех ETL-процессов.

В этой архитектуре примечательно то, что Code Location в теории может отдавать Definitions не одному Webserver. И наоборот — один Webserver может опрашивать несколько серверов с Code Location. Первая опция не выглядит жизнеспособной, а вот вторая — вполне. Например, у вас есть команда, которая наполняет ваше хранилище данными (Data Engineers), есть команда, которая преобразует эти данные с помощью dbt (Analytics Engineers), и третья команда (ML Engineers) на конечных dbt-витринах тренирует модели машинного обучения и загружает их, например, в MLFlow. Можно для каждой из трех команды сделать отдельные репозитории, и они не будут друг другу мешать. Правда, важно понимать, что вторая и третья команда зависят от того, как называются ассеты у первой и второй, но тут уж вопрос договоренностей, ничего не попишешь. На уроке мы разберем похожий пример.

### Docker compose

Будем собирать наш сервис в Docker compose. Предполагается, что вы знакомы с этим инструментом и у вас уже установлены Docker, Docker Compose и Docker Desktop (если операционная система того требует). Итак, я пойду по пути дополнения, то есть на каждым этапе буду добавлять один-два сервиса в `docker-compose.yaml` и объяснять детали. Начнем с простого: storage и code location.

```xml
<iframe
src="https://pumproom.inzhenerka-cloud.com/?repo_name=Dagster-Pumping&task_name=9_deploy_1"
height="600px" class="it-pumproom"
allow="clipboard-write; fullscreen;"
></iframe>
```

```yaml
services:
  postgresql:
    image: postgres:11
    container_name: postgresql
    restart: always
    volumes:
      - postgresql_data:/var/lib/postgresql/data
    environment:
      POSTGRES_USER: "postgres_user"
      POSTGRES_PASSWORD: "postgres_password"
      POSTGRES_DB: "postgres_db"
    networks:
      - dagster_network

  code_location:
    build:
      context: .
      dockerfile: ./Dockerfile_code_location
    container_name: code_location
    image: code_location_image
    restart: always
    env_file: ".env"
    networks:
      - dagster_network
```

Итак, мы заявили два сервиса: postgresql (это и есть наш storage) с кредами к нему (которые будем использовать в webserver) и code\_location, который и является нашим сервисом, отдающим Definitions веб-серверу для запуска материализаций и всего такого. Обратите внимание: вместо image в этом сервисе указан build. Это значит, что при запуске `docker compose up` мы будем не пулить образ из внешнего реестра образов, а собирать на месте. Если у вас по флоу деплоя иначе (например, вы code location храните отдельно, там прописан CI для сборки образа и пуша его в какой-то реестр), то не забудьте поменять build на image и указать сам образ.

А мы пока давайте посмотрим, что за Dockerfile\_code\_location такой. Но для начала давайте еще раз пройдемся по структуре проекта:

```
inzhenerka_dagster/
├── inzhenerka_dagster/      # Dagster проект
│   └── ...                 
│
├── dbt-scooters/            # DBT проект для трансформации данных
│   └── ...                 
│
├── ...                      # Файлы для сборки python пакета inzhenerka_dagster
├── .env                     # Файл с парами ключ=значение для хранения секретов (подключение к БД и т. п.)
├── docker-compose.yaml      # Собственно конфиг нашего дагстера для запуске в докере
└── Dockerfile_code_location # Инструкция для докера по сборке образа сервиса с кодом
```

```xml
<iframe
src="https://pumproom.inzhenerka-cloud.com/?repo_name=Dagster-Pumping&task_name=9_deploy_2"
height="600px" class="it-pumproom"
allow="clipboard-write; fullscreen;"
></iframe>
```

```dockerfile
FROM python:3.12-slim

WORKDIR /opt/dagster/app

COPY . /opt/dagster/app

RUN pip install -r requirements.txt
RUN pip install .

EXPOSE 4000

CMD ["dagster", "api", "grpc", "-h", "0.0.0.0", "-p", "4000", "--package-name", "inzhenerka_dagster"]
```

В целом докерфайл довольно простой. В нем довольно стандартные действия: копирование файлов, установка пакетов (и пакета с нашим кодом), открытие порта. Последнее — это команда dagster CLI. Подробнее [здесь](https://docs.dagster.io/api/python-api/cli#dagster-api-grpc) ну или `dagster api grpc --help`. Важно понимать, что там мы можем указать хост и порт, а также использовать в качестве определения кода не пакет, а файл или директорию. По ссылке больше подробностей.

В целом по code location это все. Основные "настройки" работы нашего сервиса дальше, в webserver.

### Daemon и Webserver

Давайте добавим в наше `docker-compose.yaml` два недостающих сервиса.

```xml
<iframe
src="https://pumproom.inzhenerka-cloud.com/?repo_name=Dagster-Pumping&task_name=9_deploy_3"
height="600px" class="it-pumproom"
allow="clipboard-write; fullscreen;"
></iframe>
```

```yaml
services:
  postgresql:
    image: postgres:11
    container_name: postgresql
    restart: always
    volumes:
      - postgresql_data:/var/lib/postgresql/data
    environment:
      POSTGRES_USER: "postgres_user"
      POSTGRES_PASSWORD: "postgres_password"
      POSTGRES_DB: "postgres_db"
    networks:
      - dagster_network

  code_location:
    build:
      context: .
      dockerfile: ./Dockerfile_code_location
    container_name: code_location
    image: code_location_image
    restart: always
    env_file: ".env"
    networks:
      - dagster_network

  webserver:
    build:
      context: .
      dockerfile: ./Dockerfile_webserver
    entrypoint:
      - dagster-webserver
      - -h
      - "0.0.0.0"
      - -p
      - "3000"
      - -w
      - workspace.yaml
    container_name: webserver
    restart: always
    expose:
      - "3000"
    ports:
      - "127.0.0.1:3000:3000"
    env_file: ".env"
    volumes: 
      - /var/run/docker.sock:/var/run/docker.sock
      - /tmp/io_manager_storage:/tmp/io_manager_storage
      - /tmp/compute_logs:/tmp/compute_logs
      - /tmp/artifacts:/tmp/artifacts
    networks:
      - dagster_network
    depends_on:
      - postgresql
      - code_location

  daemon:
    build:
      context: .
      dockerfile: ./Dockerfile_webserver
    entrypoint:
      - dagster-daemon
      - run
    container_name: daemon
    restart: always
    env_file: ".env"
    volumes: 
      - /var/run/docker.sock:/var/run/docker.sock
      - /tmp/io_manager_storage:/tmp/io_manager_storage
      - /tmp/compute_logs:/tmp/compute_logs
      - /tmp/artifacts:/tmp/artifacts
    networks:
      - dagster_network
    depends_on:
      - postgresql
      - code_location

networks:
  dagster_network:
    driver: bridge
    name: dagster_network

volumes:
  postgresql_data:
    external: false
```

Окончательно наш compose выглядит так. Бросаются в глаза сразу две вещи: daemon и webserver имеют одинаковый образ (который в данном случае тоже собирается на месте). И мы делаем доступным им обоим клиент докер на хост машине (через volumes: /var/run/docker.sock:/var/run/docker.sock). Почему? Потому что для каждого рана хотим создавать отдельный контейнер, где он и будет выполняться. Давайте теперь посмотрим на файл `Dockerfile_webserver`.

```xml
<iframe
src="https://pumproom.inzhenerka-cloud.com/?repo_name=Dagster-Pumping&task_name=9_deploy_4"
height="600px" class="it-pumproom"
allow="clipboard-write; fullscreen;"
></iframe>
```

```dockerfile
FROM python:3.12-slim

RUN pip install \
    dagster \
    dagster-graphql \
    dagster-webserver \
    dagster-postgres \
    dagster-docker

ENV DAGSTER_HOME=/opt/dagster/dagster_home/

RUN mkdir -p $DAGSTER_HOME

COPY dagster.yaml workspace.yaml $DAGSTER_HOME

WORKDIR $DAGSTER_HOME
```

Важные отличия. У нас нет ни entrypoint, ни cmd. Что логично, мы этот образ используем в двух сервисах, у которых как раз отличаются только команды для запуска. У сервиса webserver в docker-compose.yaml прописан entrypoint `dagster-webserver -h "0.0.0.0" -p 3000 -w workspace.yaml`. Последний аргумент указывает на файл, содержащий ссылки на локации кода для этого инстанса Dagster (дальше будет подробнее). А команда для вебсервера — `dagster-daemon run`.

В целом докерфайл для веб-сервера и демона очень простой, даже типовой. Он мог бы называться универсальным, если бы не два файла, которые нам надо скопировать из проекта в образ: `dagster.yaml` и `workspace.yaml`. Давайте про них подробнее — это и есть настройки нашего инстанса. Ну и напоследок структура проекта:

```
inzhenerka_dagster/
├── inzhenerka_dagster/      # Dagster проект
│   └── ...                 
│
├── dbt-scooters/            # DBT проект для трансформации данных
│   └── ...                 
│
├── ...                      # Файлы для сборки python пакета inzhenerka_dagster
├── .env                     # Файл с парами ключ=значение для хранения секретов (подключение к БД и т. п.)
├── docker-compose.yaml      # Собственно конфиг нашего дагстера для запуске в докере
├── Dockerfile_code_location # Инструкция для докера по сборке образа сервиса с кодом
├── Dockerfile_webserver     # Инструкция для докера по сборке образа вебсервера и демона
├── dagster.yaml             # Общие конфиги дагстер инстанса
└── workspace.yaml           # Инструкция для вебсервера по поиску серверов с кодом
```

{% note warning "Заголовок примечания" %}

&[Вы собираете один и тот же Dockerfile для `webserver` и `daemon`. Все работает, но однажды вы замечаете, что `dagster-daemon` запускается и тут же падает с ошибкой unexpected arguments.](419907)

**Вопрос:**
Что, скорее всего, является причиной?

**Варианты ответов:**

1. Пропущен `dagster.yaml` внутри образа

2. В `entrypoint` для daemon указаны флаги от webserver

3. Образ несовместим с PostgreSQL 11

4. Отсутствует `dagster-postgres` в `requirements.txt`

**Правильный ответ:**
2\. В `entrypoint` для daemon указаны флаги от webserver

**Обратная связь:**

* ❌ 1. Без `dagster.yaml` сервис может запуститься, просто с дефолтными настройками.

* ✅ 2. Верно. Если в `entrypoint` осталась команда `dagster-webserver`, daemon упадет при запуске.

* ❌ 3. Не тот уровень проблемы — postgres не влияет на запуск CLI-команды.

* ❌ 4. Это может вызвать ошибки позже, но не на этапе запуска самого daemon.

{% endnote %}

### Workspace

Это довольно простой yaml-конфиг, который буквально говорит веб-серверу, где ему искать серверы с кодом. В нашем случае он выглядит так:

```xml
<iframe
src="https://pumproom.inzhenerka-cloud.com/?repo_name=Dagster-Pumping&task_name=9_deploy_5"
height="600px" class="it-pumproom"
allow="clipboard-write; fullscreen;"
></iframe>
```

```yaml
load_from:
  - grpc_server:
      host: code_location
      port: 4000
      location_name: "code_location"
```

Вместо grpc\_server можно использовать python\_module или python\_file. Но это плохой пример, потому что он требует наличия модуля или файла (иначе говоря — кода) прямо на вебсервере. А вот ключ grpc\_server как раз указывает, что искать надо удаленный сервер с кодом. Далее мы указываем атрибуты сервера — хост и порт, а также задаем имя, под которым этот `code_location` будет отображаться внутри нашего веб-сервера dagster.

В целом с workspace-конфигами это все.

{% note warning "Заголовок примечания" %}

&[Вы запустили webserver, но в UI не отображается job. В логах webserver есть ошибка: Cannot connect to code location.](419908)

**Вопрос:**
Что, скорее всего, вызывает эту проблему?

**Варианты ответов:**

1. В `workspace.yaml` указан `python_module` вместо `grpc_server`

2. В `workspace.yaml` указан неверный порт или хост

3. `code_location` не был добавлен в `depends_on` webserver

4. В `Dockerfile_webserver` не скопирован `workspace.yaml`

**Правильный ответ:**
2\. В `workspace.yaml` указан неверный порт или хост

**Обратная связь:**

* ❌ 1. Такое может вызвать ошибку загрузки, но она будет другой: Module not found.

* ✅ 2. Да, если порт или хост неверные, webserver не сможет достучаться до gRPC-сервера.

* ❌ 3. `depends_on` влияет только на порядок запуска, но не мешает webserver загрузиться.

* ❌ 4. `workspace.yaml` монтируется через volume, а не через COPY.

{% endnote %}

### Dagster.yaml

А теперь, наверное, самый главный файл для деплоя. В нем указываются:

* Принцип и адрес хранения всей истории.

* То, как именно запускаются раны.

* То, как они выстраиваются в очередь.

* Где и как хранятся артефакты и логи stdout/stderr.

Давайте на примерах и по порядку. Начнем со storage.

```xml
<iframe
src="https://pumproom.inzhenerka-cloud.com/?repo_name=Dagster-Pumping&task_name=9_deploy_6"
height="600px" class="it-pumproom"
allow="clipboard-write; fullscreen;"
></iframe>
```

```yaml
run_storage:
  module: dagster_postgres.run_storage
  class: PostgresRunStorage
  config:
    postgres_db:
      hostname: postgresql
      username:
        env: DAGSTER_POSTGRES_USER
      password:
        env: DAGSTER_POSTGRES_PASSWORD
      db_name:
        env: DAGSTER_POSTGRES_DB
      port: 5432

schedule_storage:
  module: dagster_postgres.schedule_storage
  class: PostgresScheduleStorage
  config:
    postgres_db:
      hostname: postgresql
      username:
        env: DAGSTER_POSTGRES_USER
      password:
        env: DAGSTER_POSTGRES_PASSWORD
      db_name:
        env: DAGSTER_POSTGRES_DB
      port: 5432

event_log_storage:
  module: dagster_postgres.event_log
  class: PostgresEventLogStorage
  config:
    postgres_db:
      hostname: postgresql
      username:
        env: DAGSTER_POSTGRES_USER
      password:
        env: DAGSTER_POSTGRES_PASSWORD
      db_name:
        env: DAGSTER_POSTGRES_DB
      port: 5432
```

Тут мы указываем, по сути, наш сервис postgreql из docker compose-файла. Самое важное — и этот принцип будет встречаться еще в этом конфиге — это указание на python-модуль, в котором реализована логика сохранения расписаний, логов, ранов и класс в этом модуле.

```yaml
  module: dagster_postgres.event_log
  class: PostgresEventLogStorage
```

Это наводит на мысль, что в целом можно написать на python свою логику сохранения истории и расписаний. Например, попробовать реализовать хранилище логов в ELK-стеке.

Далее тоже storage, но уже не очень подходящий для БД. Хранилище артефактов и stdout/stderr.

```yaml
local_artifact_storage:
  module: dagster.core.storage.root
  class: LocalArtifactStorage
  config:
    base_dir: /tmp/artifacts

compute_logs:
  module: dagster.core.storage.local_compute_log_manager
  class: LocalComputeLogManager
  config:
    base_dir: /tmp/compute_logs
```

И тут принцип сохраняется: мы указываем модуль и класс, а далее — конфиги для этого класса. В нашем случае мы предполагаем хранить все локально на диске хоста. Обратите внимание, что для этого надо сбиндить директории внутри контейнера и на хосте, как и сделано в `docker-compose.yaml`.

Есть еще несколько сервисов с похожим подходом — scheduler, run\_coordinator, run\_launcher.

```yaml
scheduler:
  module: dagster.core.scheduler
  class: DagsterDaemonScheduler
```

Особых опций у шедулера нет.

```yaml
run_coordinator:
 module: dagster.core.run_coordinator
 class: QueuedRunCoordinator
```

Занимается распределением очереди. Подробнее — в блоке про concurrency.

```yaml
run_launcher:
  module: dagster_docker
  class: DockerRunLauncher
  config:
    image: code_location_image
    env_vars:
      - DAGSTER_POSTGRES_USER
      - DAGSTER_POSTGRES_PASSWORD
      - DAGSTER_POSTGRES_DB
    network: dagster_network
    container_kwargs:
      auto_remove: true
      volumes:
        - /var/run/docker.sock:/var/run/docker.sock
        - /tmp/io_manager_storage:/tmp/io_manager_storage
```

А вот Run Launcher — очень интересный демон. Он управляет тем, как именно будут запускаться наши раны. Сейчас это DockerRunLauncher из модуля dagster\_docker. Также доступны базовый (RunLauncher), Kubernetes (K8sRunLauncher), AWS ECS (EcsRunLauncher), Celerey Kubernetes (CeleryK8sRunLauncher). Для каждого, конечно же, свои конфиги. У докера они, как правило, идут от основного пакета python docker и из метода Client.containers.run. В нашем случае важно указать образ, переменные окружения и сеть. Хотя такие параметры, как auto\_remove, тоже хорошо бы указать явно.

Еще мы можем указать параметры мониторинга ранов. Например, чтобы уничтожать зависшие раны. У вас может сложиться ситуация, когда код внутри рана бесконечно ждет ответа откуда-то извне и ран при этом не завершается, занимая очередь и ресурсы. Конечно, всегда можно его уничтожить руками, но не будешь же так делать постоянно. Мы же тут про автоматизацию. Для этого можно периодически проверять состояние ранов, и отвечает за это настройка run\_monitoring.

```yaml
run_monitoring: 
  enabled: true
  max_runtime_seconds: 10800
```

Важное отличие от предыдущих настроек, что теперь это не какой-то класс какого-то модуля, а просто настройка. В нашем случае мы ее явно включили (enabled: true) и указали, что максимальное время выполнения рана — 10800 секунд (3 часа). Это значит, что Dagster daemon будет обходить раны с некоторой периодичностью и завершать те, которые длятся больше трех часов. Остальные лимиты и таймауты в мониторинге не особо интересны и весьма утилитарны.

Ну а теперь самое интересное — конкурентность.

Мы можем задать конкурентность на уровне всего инстанса вообще для всех ранов или, например, для ранов с определенным тегом.

```yaml
concurrency:
  runs:
    max_concurrent_runs: 10
    tag_concurrency_limits:
      - key: 'materialize_type'
        value: 'schedule'
        limit: 1
```

Теперь у нас есть две настройки. По первой у нас не может быть единовременно запущенно более 10 ранов (все последующие встают в очередь), и при этом раны с тегом materialize\_type: schedule запускаются только последовательно. Самый главный тут вопрос — как задать теги? Есть несколько способов. На уровне ассетов, джоб и расписаний через аргумент tags, который принимает словарь, а также, например, через RunRequest.

```xml
<iframe
src="https://pumproom.inzhenerka-cloud.com/?repo_name=Dagster-Pumping&task_name=9_deploy_7"
height="600px" class="it-pumproom"
allow="clipboard-write; fullscreen;"
></iframe>
```

```python
from dagster import build_schedule_from_partitioned_job, sensor, SensorEvaluationContext, schedule, RunRequest, ScheduleEvaluationContext
from .jobs import pipeline_job
from datetime import datetime, timedelta


pipeline_schedule = build_schedule_from_partitioned_job(
    name='pipeline_schedule',
    job=pipeline_job,
    minute_of_hour=0,
    hour_of_day=1,
    tags={'materialize_type': 'schedule'}
)

@schedule(
    job=pipeline_job,
    cron_schedule='0 1 * * *',
    execution_timezone='UTC',
    tags={'materialize_type': 'schedule'}
)
def pipeline_schedule_2(context: ScheduleEvaluationContext):
    for i in range(10):
        yield RunRequest(
            run_key=f'pipeline_schedule_{i}',
            partition_key=(context.scheduled_execution_time.date() - timedelta(days=i)).isoformat(),
            tags={'materialize_type': 'schedule'}
        )

```

Здесь в примере как раз все варианты (для ассетов и джоб аналогично). Интересен вариант с RunRequest. По сути это то же самое, что просто вызвать запуск джобы из UI. Давайте как раз исследуем UI на предмет тегов. Перейдем в расписания (вкладка Automation).

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/deplojj/.files/image.png =1888x427)

Перейдем в pipeline\_schedule.

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/deplojj/.files/image-1.png =1902x531)

Там в правом верхнем углу есть кнопка Preview tick result. Если ее выбрать, можно посмотреть на джобу, которая сформируется при определенном тике расписания. Выбрать там можно любую дату, это не так важно, и нажать Continue.

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/deplojj/.files/image-2.png =1372x586)

Если в следующем окне нажать на две фигурные скобки под Actions, можно провалиться в настройки рана (которые как раз задаются в RunRequest). И там мы увидим:

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/deplojj/.files/image-3.png =803x600)

Как раз наш тег. Это означает, что конкурентность у ранов из этого расписания будет 1. Если у нас расписание с каждым тиком вызывает несколько ранов (по одному на последние несколько дней, например), они будут запускаться последовательно и не мешать друг другу. Это важно, например, для dbt в бестранзакционных СУБД. Не получится переиспользование \_dbt\_tmp-таблиц разными ранам с разными партициями.

А вот запустить джобу руками из UI с тегом можно следующим образом. Заходим в Jobs, выбираем pipeline\_job:

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/deplojj/.files/image-4.png =1906x441)

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/deplojj/.files/image-5.png =1428x600)

Тут выбираем Materialize All и в открывшемся окне раскрываем секцию Tags.

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/deplojj/.files/image-6.png =755x600)

Нажимаем кнопку Add tags и добавляем ключ-значение. И если оно подпадает под tag\_concurrency\_limits, то лимиты будут применены.

&nbsp;

### ⚠️ Типовые грабли и как их обойти

* **Webserver не видит code\_location?**

  * Проверьте `workspace.yaml`: правильный ли порт, точно ли сервис поднят?

  * Проверьте в `docker-compose`, чтобы не было конфликтов портов.

  * Проверьте логи самого code location. Там может быть какая-то банальная Python-ошибка.

* **GRPC ругается на `package-name`?**

  * Значит, Dagster не может найти модуль. Либо вы не собрали `.whl`, либо используете `-f` и не указали путь к файлу.

* **Ран завис и не завершился?**

  * Включите `run_monitoring` в `dagster.yaml` и задайте `max_runtime_seconds`.

* **Ассеты не отображаются в lineage?**

  * &[Убедитесь, что `asset_key` совпадает между ingestion и dbt. Dagster по ключу их склеивает.](419909) Но если ошибиться не в связывании dbt и обычных ассетов как сорсов в dbt, то вообще возникнет ошибка и code location не поднимется.

* **Ошибки прав в volume или переменных?**

  * Проверьте, что директории в volumes реально существуют. И не забывайте, что `env_file` должен быть доступен в момент сборки образа, если вы оттуда что-то используете в `RUN`.

&nbsp;

{% note warning "Заголовок примечания" %}

У вас настроен `DockerRunLauncher` и вы ожидаете, что каждый запуск job будет создавать отдельный контейнер. Но этого не происходит — раны идут внутри `webserver`.

**Вопрос:**
Что вы забыли указать в `dagster.yaml`?

**Варианты ответов:**

1. `run_storage`

2. `run_launcher` с типом `DockerRunLauncher`

3. `image` в конфиге `run_launcher`

4. `network` в `docker-compose.yaml`

**Правильный ответ:**
2\. `run_launcher` с типом `DockerRunLauncher`

**Обратная связь:**

* ❌ 1. `run_storage` влияет на логи и историю, но не на способ запуска ранoв.

* ✅ 2. Правильно. Без `run_launcher` в `dagster.yaml` запускается дефолтный режим внутри текущего процесса.

* ❌ 3. &[`image` нужен для управления параметрами ранoв, но не включает сам `DockerRunLauncher`](419910).

* ❌ 4. `network` влияет на взаимодействие контейнеров, но не на сам способ запуска.

{% endnote %}

### Два code location

Как я уже говорил в начале урока, мы можем к одному webserver привязать два code location. Я предлагаю разделить код, который заливает данные из апи в хранилище, и дбт-модели. Начнем со структуры проекта.

```
multi_dagster
├── dbt_code_location/                 # Dagster-код для запуска dbt моделей
│   ├── dbt-scooters/                  # Собственно dbt-проект
│   │   └── ...
│	├── .env                           # Секреты, необходимые для запуска dbt-моделей. Также сюда надо добавить креды к постгрессу для хранения логов и расписаний.
│	├── assets.py                      # Определение dbt-ассетов
│	├── definition.py                  # Определение dagster-кода для запуска dbt-моделей
│	└── requirements.txt               # Зависимости для дагстер-дбт-кода
├── ingestion_code_location/           # Дагстер-код для загрузки данных в хранилище из апи
│   ├── .env                           # Секерты (подключение к БД, апи). Также сюда надо добавить креды к постгресу для хранения логов и расписаний.
│   ├── assets.py                      # Ассеты, создающие таблицы в хранилище (trips, events, users)
│   ├── definition.py                  # Сбор всего дагстер-кода для ingestion
│   ├── iomanagers.py                  # Работа с БД
│   ├── requirements.txt               # Зависимости
│	└── resources.py                   # Подключение к апи
├── .env                               # Общие секреты, нужные для dagster-инстанса (для webserver)
├── docker-compose.yaml                # Описание всех контейнеров
├── Dockerfile_code_locations          # Инструкция по сборке образа для dbt-кода
├── Dockerfile_webserver               # Инструкция по сборке образа для webserver и daemon
└── workspace.ymal                     # Инструкция для нахождение code locations веб-сервером
```

Я не буду останавливаться на самом коде в code locations. Там все как и раньше, только разделено по разным папкам. При этом в dbt sources мы также в meta указываем названия asset key, причем такие же, хоть и находятся они теперь в другом code location. Потому я остановлюсь на конфигах деплоя.

Dockerfile\_code\_locations:

```xml
<iframe
src="https://pumproom.inzhenerka-cloud.com/?repo_name=Dagster-Pumping&task_name=9_deploy_8"
height="600px" class="it-pumproom"
allow="clipboard-write; fullscreen;"
></iframe>
```

```dockerfile
FROM python:3.12-slim

WORKDIR /opt/dagster/app

COPY . /opt/dagster/app

RUN pip install -r dbt_code_location/requirements.txt

EXPOSE 4001

CMD ["dagster", "api", "grpc", "-h", "0.0.0.0", "-p", "4001", "-f", "definition.py"]

```

Dockerfile\_ingestion\_code\_location:

```xml
<iframe
src="https://pumproom.inzhenerka-cloud.com/?repo_name=Dagster-Pumping&task_name=9_deploy_9"
height="600px" class="it-pumproom"
allow="clipboard-write; fullscreen;"
></iframe>
```

```dockerfile
FROM python:3.12-slim

WORKDIR /opt/dagster/app

COPY ingestion_code_location /opt/dagster/app

RUN pip install -r requirements.txt

EXPOSE 4000

CMD ["dagster", "api", "grpc", "-h", "0.0.0.0", "-p", "4000", "-f", "definition.py"]

```

Важные отличия в докерфайлах, кроме их названия, — это какие папки и какой порт они используют. Также обратите внимание на то, что GRPC-сервер вызывается не через пакет, а через файл.

workspace.yaml:

```xml
<iframe
src="https://pumproom.inzhenerka-cloud.com/?repo_name=Dagster-Pumping&task_name=9_deploy_10"
height="600px" class="it-pumproom"
allow="clipboard-write; fullscreen;"
></iframe>
```

```yaml
load_from:
  - grpc_server:
      host: ingestion_code_location
      port: 4000
      location_name: "ingestion_code_location"
  - grpc_server:
      host: dbt_code_location
      port: 4001
      location_name: "dbt_code_location"
```

Тут просто указываем два наших grpc-сервера с кодом.

Также есть хитрость с `dagster.yaml`:

```xml
<iframe
src="https://pumproom.inzhenerka-cloud.com/?repo_name=Dagster-Pumping&task_name=9_deploy_11"
height="600px" class="it-pumproom"
allow="clipboard-write; fullscreen;"
></iframe>
```

```yaml
scheduler:
  module: dagster.core.scheduler
  class: DagsterDaemonScheduler

run_monitoring: 
  enabled: true
  max_runtime_seconds: 10800

run_coordinator:
 module: dagster.core.run_coordinator
 class: QueuedRunCoordinator



run_launcher:
  module: dagster._core.launcher
  class: DefaultRunLauncher

run_storage:
  module: dagster_postgres.run_storage
  class: PostgresRunStorage
  config:
    postgres_db:
      hostname: postgresql
      username:
        env: DAGSTER_POSTGRES_USER
      password:
        env: DAGSTER_POSTGRES_PASSWORD
      db_name:
        env: DAGSTER_POSTGRES_DB
      port: 5432

schedule_storage:
  module: dagster_postgres.schedule_storage
  class: PostgresScheduleStorage
  config:
    postgres_db:
      hostname: postgresql
      username:
        env: DAGSTER_POSTGRES_USER
      password:
        env: DAGSTER_POSTGRES_PASSWORD
      db_name:
        env: DAGSTER_POSTGRES_DB
      port: 5432

event_log_storage:
  module: dagster_postgres.event_log
  class: PostgresEventLogStorage
  config:
    postgres_db:
      hostname: postgresql
      username:
        env: DAGSTER_POSTGRES_USER
      password:
        env: DAGSTER_POSTGRES_PASSWORD
      db_name:
        env: DAGSTER_POSTGRES_DB
      port: 5432
```

Обратите внимание на `run_launcher`. Вместо `DockerRunLauncher` я указываю `DefaultRunLauncher`. Обычно это не очень хорошее решение, но если использовать докер ланчер, то нам нужен универсальный для обоих code\_location. То есть такой образ, где равнозначно доступен код как для дбт-ассетов, так и для обычных. А у нас уже два разных образа. На самом деле один образ создать сложно, и при этом решение такое, что проще не разделять code location на два, а просто сделать один code location.

Используя дефолтный ланчер, мы говорим дагстеру, чтобы он запускал код прямо внутри соответствующего GRPC-сервера. При этом нам надо добавить в переменные окружения креды к постгрессу, где хранятся логи, и добавить dagster-postgres в зависимости.

&nbsp;

`docker-compose.yaml`

```xml
<iframe
src="https://pumproom.inzhenerka-cloud.com/?repo_name=Dagster-Pumping&task_name=9_deploy_12"
height="600px" class="it-pumproom"
allow="clipboard-write; fullscreen;"
></iframe>
```

```yaml
services:
  postgresql:
    image: postgres:11
    container_name: postgresql
    restart: always
    volumes:
      - postgresql_data:/var/lib/postgresql/data
    environment:
      POSTGRES_USER: "postgres_user"
      POSTGRES_PASSWORD: "postgres_password"
      POSTGRES_DB: "postgres_db"
    networks:
      - dagster_network

  ingestion_code_location:
    build:
      context: .
      dockerfile: ./Dockerfile_ingestion_code_location
    container_name: ingestion_code_location
    restart: always
    env_file: "ingestion_code_location/.env"
    networks:
      - dagster_network

  dbt_code_location:
    build:
      context: .
      dockerfile: ./Dockerfile_dbt_code_location
    container_name: dbt_code_location
    restart: always
    env_file: "dbt_code_location/.env"
    networks:
      - dagster_network

  webserver:
    build:
      context: .
      dockerfile: ./Dockerfile_webserver
    entrypoint:
      - dagster-webserver
      - -h
      - "0.0.0.0"
      - -p
      - "3000"
      - -w
      - workspace.yaml
    container_name: webserver
    restart: always
    expose:
      - "3000"
    ports:
      - "127.0.0.1:3000:3000"
    env_file: ".env"
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
      - /tmp/io_manager_storage:/tmp/io_manager_storage
    networks:
      - dagster_network
    depends_on:
      - postgresql
      - ingestion_code_location
      - dbt_code_location

  daemon:
    build:
      context: .
      dockerfile: ./Dockerfile_webserver
    entrypoint:
      - dagster-daemon
      - run
    container_name: daemon
    restart: always
    env_file: ".env"
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
      - /tmp/io_manager_storage:/tmp/io_manager_storage
    networks:
      - dagster_network
    depends_on:
      - postgresql
      - ingestion_code_location
      - dbt_code_location

networks:
  dagster_network:
    driver: bridge
    name: dagster_network

volumes:
  postgresql_data:
    external: false
```

Тут в целом все очевидно, вместо одного сервиса два, по одному на каждый code\_location.

В UI несколько code locations выглядят так:

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/deplojj/.files/image-7.png =1897x496)

И global lineage для ассетов выглядит так.

![image.png](/kontent-kursov/kontent-produktov/dbt-1/making-dbt-1/deplojj/.files/image-8.png =806x600)

Вот так ассеты из разных code location автоматически связываются по названиям в один lineage, а визуально группируются по соответствующим code location.

**А как запустить этот же проект с двумя code location, но чтобы раны запускались в отдельных докер контейнерах и при этом с подходящим для этого рана образом?** На самом деле довольно просто, я специально не стал приводить подробный пример, потому что это будет в финальном задании. Но конкретные отличия в коде деплоя укажу.

Во-первых нам надо указать названия образов code\_location в `docker-compose.yaml`. Вот так:

```yaml
services:
#  ...
  ingestion_code_location:
    build:
      context: .
      dockerfile: ./Dockerfile_ingestion_code_location
    image: ingestion_code_location_image
    container_name: ingestion_code_location
    restart: always
    env_file: "ingestion_code_location/.env"
    networks:
      - dagster_network

  dbt_code_location:
    build:
      context: .
      dockerfile: ./Dockerfile_dbt_code_location
    image: dbt_code_location_image
    container_name: dbt_code_location
    restart: always
    env_file: "dbt_code_location/.env"
    networks:
      - dagster_network
#  ...
```

Обратите внимание, что в каждый сервис с code location добавлено по значению в ключ `image`. Это название образа на хост машине, где будет хранится соответствующий для этого code location код.

Далее нам надо в `dagster.yaml` указать `run_launcher`.

```yaml
run_launcher:
	module: dagster_docker
	class: DockerRunLauncher
	config: 
  		env_vars:
    		- DAGSTER_POSTGRES_USER
    		- DAGSTER_POSTGRES_PASSWORD
		    - DAGSTER_POSTGRES_DB
		network: dagster_network
  		container_kwargs:
    		auto_remove: true
    		volumes:
		      - /var/run/docker.sock:/var/run/docker.sock
		      - /tmp/io_manager_storage:/tmp/io_manager_storage
```

Здесь обратите внимание, что в ключе `config` отсутствует ключ `image`. То есть мы как бы говорим дагстеру: "Ты используй докер для запуска ранов, но конкретный образ зависит от ситуации."

Теперь главный вопрос, а как дагстеру понять, какой образ использовать? А это нужно указать в настройках самих code locations. И самый простой и прямой способ - через переменные окружения. Добавим вот такую строчку в `dbt_code_location/.env`

```
DAGSTER_CURRENT_IMAGE=dbt_code_location_image
```

Ну а в `ingestion_code_location/.env` вы уже, я думаю, сами догадались что добавить. Но на всякий случай:

```
DAGSTER_CURRENT_IMAGE=ingestion_code_location_image
```

Всё, ваш проект готов к деплою полностью в докере с запуском в отдельных контейнерах.

{% note warning "Заголовок примечания" %}

Вы разделили проект на два `code_location`: `ingestion` и `dbt`. В `workspace.yaml` они оба указаны. В UI все видно, но в lineage ассеты не объединяются, хотя названия у них совпадают.

**Вопрос:**
Что, скорее всего, вы не учли?

**Варианты ответов:**

1. Ассеты находятся в разных job

2. В `dbt` не указаны `asset_key` в `meta`

3. В `definition.py` у каждого проекта разные названия ассетов

4. В `workspace.yaml` указан `python_file`, а не `grpc_server`

**Правильный ответ:**
2\. В `dbt` не указаны `asset_key` в `meta`

**Обратная связь:**

* ❌ 1. Ассеты могут быть в разных job — это не мешает Dagster их связать.

* ✅ 2. Верно. Если `asset_key` в dbt не совпадает с ingestion, Dagster не сможет "склеить" lineage.

* ❌ 3. Название переменной не имеет значения — важен `asset_key`.

* ❌ 4. При `python_file` вы бы вообще не получили два `code_location`.

{% endnote %}

### **Финальная практика: деплой под команду**

{% note warning "Заголовок примечания" %}

Представьте, что вы разворачиваете Dagster для команды из трех инженерных ролей:

* **Data Engineers** — вытягивают данные из API в хранилище.

* **Analytics Engineers** — строят витрины в dbt.

* **ML Engineers** — обучают модели на витринах.

Ваша задача:

* Разбить код на два `code_location`: один для ingestion, второй для dbt.

* Настроить `docker-compose.yaml` и два `Dockerfile`.

* Сконфигурировать `workspace.yaml` и `dagster.yaml`, чтобы:

  * webserver видел оба `code_location`;

  * ран-контейнеры поднимались из нужного образа;

  * была ограничена конкурентность `materialize_type=schedule` до 1;

  * было включено автоматическое завершение зависших ранoв (3 часа).

**Бонус:**
В UI должна появиться корректная визуализация lineage с ассетами из двух `code_location`.

{% endnote %}

{% note tip "Заголовок примечания" %}

Хрестоматийное решение от автора.

Я не буду давать подробный код, просто расскажу о шагах.

- Разбить код: тут все ясно, вопрос только в логике разбиения, но он творческий и не совсем относится к предмету урока (непосредственно деплою). Важно соблюсти целостность нейминга ассетов при выстраивании зависимостей между code locations. То есть нигде не опечататься и все такое.

- С Dockerfile все понятно, в docker-compose обязательно нужно указать ключ image, чтобы потом вызывать этот контейнеры из правильных образов. Также важно указать переменную окружения DAGSTER\_CURRENT\_IMAGE — для каждого отдельного code\_location свою. Сделать это можно как непосредственно в docker-compose в каждом code location-сервисе в ключе environment, так и в .env-файле (только не забудьте указать путь к нему в docker-compose в ключе env\_file). Есть еще вариант указать эту переменную непосредственно в каждом Dockerfile, но это не самый правильный подход.

- В workspace.yaml важно не забыть указать два gRPC-сервера. В уроке есть прямой пример.

- run\_launcher в dagster.yaml:

  * указать модуль dagster\_docker;

  * пример конфига можно взять из первой части урока, где мы запускаем дагстер с одним code location;

  * но при этом НЕ указывать image  в config;

  * concurrency тоже указан в примере с одним code location. Ровно такой, какой требуется, и run\_monitoring (остановка зависших ранов) указана там же.

Бонус здесь — не бонус, потому что если правильно выполнен пункт 1 (а именно нет ошибок в нейминге ассетов), то lineage автоматически построится автоматически. А если есть ошибки, то и code location загрузится с ошибками, и это отобразится в UI дагстера.

{% endnote %}

&nbsp;

### Заключение

На этом в целом по деплою все. Самое важное в этом уроке — понять архитектуру с особенностями взаимодействия webserver и code locations. А также — как настраивать инстанс через dagster.yaml.