import pytest

from engine import Queue, Registry
from engine.store.migrate import migrate
from tests.support import connect, database


@pytest.fixture(scope="session")
async def template():
    async with database() as name:
        async with connect(name) as conn:
            await migrate(conn)
        yield name


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    outcome = yield
    if call.when == "call":
        item.engine_failed = outcome.get_result().failed


@pytest.fixture
async def db(template, request):
    async with database(template) as name:
        yield name
        if getattr(request.node, "engine_failed", False):
            async with connect(name) as observer:
                for row in await observer.fetch(
                    "SELECT * FROM job_events ORDER BY id DESC LIMIT 40"
                ):
                    print(dict(row))


@pytest.fixture
async def conn(db):
    async with connect(db) as connection:
        yield connection


@pytest.fixture
def queue():
    registry = Registry()

    @registry.task("echo", max_attempts=3, replay_safe=True)
    async def echo(ctx, payload):
        return payload

    return Queue(registry)
