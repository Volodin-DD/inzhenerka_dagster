from dagster import graph
from inzhenerka_dagster.ops import delete_user, delete_user_stats
from inzhenerka_dagster.hooks import notify_success, notify_failure


@graph
def user_cleanup_graph(user_id: int):
    delete_user(user_id)
    delete_user_stats(user_id)


user_cleanup_job = user_cleanup_graph.to_job(hooks={notify_success, notify_failure})
