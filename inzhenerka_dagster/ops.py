from dagster import op, OpExecutionContext


@op(required_resource_keys={'postgres'})
def delete_user(context: OpExecutionContext, user_id: int):
    context.resources.postgres.execute(f"DELETE FROM users WHERE id = {user_id}")
    context.log.info(f"User with id {user_id} deleted.")


@op(required_resource_keys={'postgres'})
def update_user(context: OpExecutionContext, user_id: int, new_data: dict):
    set_clause = ', '.join([f"{key} = '{value}'" for key, value in new_data.items()])
    context.resources.postgres.execute(f"UPDATE users SET {set_clause} WHERE id = {user_id}")
    context.log.info(f"User with id {user_id} updated with {new_data}.")


@op(required_resource_keys={'postgres'})
def delete_user_stats(context: OpExecutionContext, user_id: int):
    context.resources.postgres.execute(f"DELETE FROM events_clean WHERE user_id = {user_id}")
    context.resources.postgres.execute(f"DELETE FROM events_enriched WHERE user_id = {user_id}")
    context.log.info(f"Statistics for user with id {user_id} deleted.")


# Самостоятельное задание: оп на извлечение данных о юзере
@op(required_resource_keys={'postgres'})
def fetch_user(context: OpExecutionContext, user_id: int):
    rows = context.resources.postgres.fetch(f"SELECT * FROM users WHERE id = {user_id}")
    context.log.info(f"Fetched user data: {rows}")
    return rows
