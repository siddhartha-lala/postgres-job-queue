from importlib.resources import files


async def migrate(conn, *, package="engine", through=None):
    if conn.is_in_transaction():
        raise ValueError("Migrations require an idle connection")
    scripts = files(package).joinpath("migrations").iterdir()
    for script in sorted(scripts, key=lambda item: item.name):
        if not script.name.endswith(".sql"):
            continue
        if through is not None and int(script.name.split("_")[0]) > through:
            break
        async with conn.transaction(isolation="read_committed"):
            await conn.execute("SELECT pg_advisory_xact_lock(71426312)")
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS engine_migrations (
                    package text, name text, applied_at timestamptz DEFAULT clock_timestamp(),
                    PRIMARY KEY(package, name)
                )
            """)
            if await conn.fetchval(
                "SELECT 1 FROM engine_migrations WHERE package=$1 AND name=$2",
                package,
                script.name,
            ):
                continue
            await conn.execute(script.read_text(encoding="utf8"))
            await conn.execute(
                "INSERT INTO engine_migrations(package,name) VALUES ($1,$2)",
                package,
                script.name,
            )
