from dagster import HookContext, success_hook, failure_hook


@success_hook(required_resource_keys={'telegram'})
def notify_success(context: HookContext):
    context.resources.telegram.send_message(f"Op {context.op.name} succeeded.")


@failure_hook(required_resource_keys={'telegram'})
def notify_failure(context: HookContext):
    context.resources.telegram.send_message(f"Op {context.op.name} failed.")
