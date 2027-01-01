async def test_disposable_database(conn, db):
    assert await conn.fetchval("SELECT current_database()") == db
    assert conn.get_server_version().major == 16
