import asyncio
import os

from engine import PermanentError, Registry

from .provider import deliver

registry = Registry()


@registry.task("echo", max_attempts=3, replay_safe=True)
async def echo(ctx, payload):
    return payload


@registry.task("pdf", max_attempts=3, replay_safe=True)
async def pdf(ctx, payload):
    if ctx.attempt == 1:
        await asyncio.sleep(25)
    receipt = await deliver(os.environ["ENGINE_DATABASE_URL"], f"pdf:{payload}")
    return {"document": f"Order {payload}", "receipt": receipt}


@registry.task("permanent", replay_safe=True)
async def permanent(ctx, payload):
    raise PermanentError()


@registry.task("transient", max_attempts=3, replay_safe=True)
async def transient(ctx, payload):
    if ctx.attempt == 1:
        raise RuntimeError()
    return payload


def configure_worker(worker):
    from .faults import install

    install(worker)


@registry.task("summary", max_attempts=3, replay_safe=True)
async def summary(ctx, payload):
    await asyncio.sleep(0.3)
    return {"order": payload["order"], "attempt": ctx.attempt}


@registry.task("tax", max_attempts=3, replay_safe=True)
async def tax(ctx, payload):
    return {"tax_cents": payload["subtotal_cents"] // 10}


@registry.task("deliver", max_attempts=3, replay_safe=True)
async def invoice(ctx, payload):
    order = ctx.parent_results["PDF"]["order"]
    receipt = await deliver(os.environ["ENGINE_DATABASE_URL"], "invoice:" + order)
    return {"receipt": receipt, "tax": ctx.parent_results["Tax"]}
