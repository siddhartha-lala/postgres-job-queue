from engine import Registry

registry = Registry()


@registry.task("echo", max_attempts=3, replay_safe=True)
async def echo(ctx, payload):
    return payload
