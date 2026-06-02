from dagster import ConfigurableResource, AssetExecutionContext
from requests import request, post
from pandas import DataFrame
from datetime import datetime
import psycopg2


class PostgresResource(ConfigurableResource):
    host: str
    port: int
    user: str
    password: str
    dbname: str

    def _connect(self):
        return psycopg2.connect(
            host=self.host,
            port=self.port,
            user=self.user,
            password=self.password,
            dbname=self.dbname
        )

    def execute(self, query: str):
        with self._connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query)
                conn.commit()

    def fetch(self, query: str):
        with self._connect() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query)
                return cursor.fetchall()


class TelegramResource(ConfigurableResource):
    token: str
    chat_id: str

    def send_message(self, message: str):
        url = f"https://api.telegram.org/bot{self.token}/sendMessage"
        post(url, data={"chat_id": self.chat_id, "text": message})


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
            context.log.info("Materialization has partition key range")
            assert is_iso_date(context.partition_key_range.start), context.log.error(f"Start date is not a valid ISO date: {context.partition_key_range.start}")
            assert is_iso_date(context.partition_key_range.end), context.log.error(f"End date is not a valid ISO date: {context.partition_key_range.end}")
            start_date = context.partition_key_range.start
            end_date = context.partition_key_range.end
        elif context.has_partition_key:
            context.log.info("Materialization has partition key")
            assert is_iso_date(context.partition_key), context.log.error(f"Partition key is not a valid ISO date: {context.partition_key}")
            start_date = context.partition_key
            end_date = context.partition_key
        else:
            context.log.info("Materialization has no partition key")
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
            context.log.info("Materialization has partition key range")
            assert is_iso_date(context.partition_key_range.start), context.log.error(f"Start date is not a valid ISO date: {context.partition_key_range.start}")
            assert is_iso_date(context.partition_key_range.end), context.log.error(f"End date is not a valid ISO date: {context.partition_key_range.end}")
            start_date = context.partition_key_range.start
            end_date = context.partition_key_range.end
        elif context.has_partition_key:
            context.log.info("Materialization has partition key")
            assert is_iso_date(context.partition_key), context.log.error(f"Partition key is not a valid ISO date: {context.partition_key}")
            start_date = context.partition_key
            end_date = context.partition_key
        else:
            context.log.info("Materialization has no partition key")
            start_date = datetime.now().date().isoformat()
            end_date = datetime.now().date().isoformat()
        response = request(
            method='GET',
            url=f'{self.host}/trips',
            params={'startDate': start_date, 'endDate': end_date},
            headers={'token': self.api_key}
        )
        assert response.status_code == 200, context.log.error(f"Failed to get trips: {response.text}")
        return DataFrame(response.json())
