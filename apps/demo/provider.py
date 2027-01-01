import asyncpg


async def deliver(url, operation):
    # Independent commit models a remote provider with an idempotency key.
    conn = await asyncpg.connect(url)
    try:
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO provider_calls(operation) VALUES($1)", operation
            )
            await conn.execute(
                "INSERT INTO receipts(operation) VALUES($1) ON CONFLICT DO NOTHING",
                operation,
            )
            return str(
                await conn.fetchval(
                    "SELECT id FROM receipts WHERE operation=$1", operation
                )
            )
    finally:
        await conn.close()
