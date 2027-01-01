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
