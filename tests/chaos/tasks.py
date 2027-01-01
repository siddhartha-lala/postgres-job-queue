import asyncio
import time

from engine import Registry

registry = Registry()


@registry.task("slow", max_attempts=3, replay_safe=True)
async def slow(ctx, payload):
    if ctx.attempt == 1:
        if payload < 0:
            time.sleep(-payload)
        else:
            await asyncio.sleep(payload)
    return ctx.attempt


@registry.task("send", max_attempts=2, replay_safe=True)
async def send(ctx, operation):
    import os

    from apps.demo.provider import deliver

    receipt = await deliver(os.environ["ENGINE_DATABASE_URL"], operation)
    if ctx.attempt == 1:
        os._exit(23)
    return receipt
