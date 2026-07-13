from fastapi import FastAPI


async def test_lifespan_closes_database(app: FastAPI) -> None:
    database_closed = False

    async def close_database() -> None:
        nonlocal database_closed
        database_closed = True

    app.state.database.close = close_database

    async with app.router.lifespan_context(app):
        assert not database_closed

    assert database_closed
