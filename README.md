# Dagster Scooters

Data pipeline для сервиса аренды самокатов: загрузка данных из REST API, трансформации через dbt, оркестрация через Dagster.

## Требования

- Docker и Docker Compose
- Git

## Переменные окружения

Создай файл `.env` в корне проекта:

```env
# API скутеров
SCOOTERS_API_KEY=your_api_key_here

# PostgreSQL для данных ассетов (postgres_assets)
POSTGRES_HOST=postgres_assets
POSTGRES_PORT=5432
POSTGRES_USER=dagster
POSTGRES_PASSWORD=dagster
POSTGRES_DBNAME=scooters

# PostgreSQL для метаданных Dagster (postgresql)
DAGSTER_POSTGRES_USER=postgres_user
DAGSTER_POSTGRES_PASSWORD=postgres_password
DAGSTER_POSTGRES_DB=postgres_db

# Telegram-уведомления (хуки при успехе/ошибке)
TELEGRAM_BOT_TOKEN=your_bot_token_here
TELEGRAM_CHAT_ID=your_chat_id_here
```

> Для локальной разработки (`dagster dev`) замени `POSTGRES_HOST=postgres_assets` на `POSTGRES_HOST=localhost`.

## Первый запуск

### 1. Собери образы

```bash
docker compose build
```

### 2. Запусти базы данных

```bash
docker compose up -d postgresql postgres_assets
```

PostgreSQL-скрипт `init.sql` запустится автоматически при первом старте `postgres_assets` и создаст:
- расширение `postgis`
- схему `dbt_finance`
- роль `finance`

### 3. Загрузи dbt seeds (один раз)

```bash
docker compose --profile init up dbt_init
```

Дождись завершения — контейнер остановится сам.

### 4. Запусти все сервисы

```bash
docker compose up -d
```

UI Dagster откроется по адресу: [http://localhost:3000](http://localhost:3000)

---

## Обычный запуск (после первой настройки)

```bash
docker compose up -d
```

Остановка:

```bash
docker compose down
```

## Пересборка после изменений в коде

```bash
docker compose up --build -d code_location
```
