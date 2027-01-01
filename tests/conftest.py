import pytest
from tests.support import connect, database


@pytest.fixture(scope="session")
async def template():
    async with database() as name:
        yield name


@pytest.fixture
async def db(template):
    async with database(template) as name:
        yield name


@pytest.fixture
async def conn(db):
    async with connect(db) as connection:
        yield connection
