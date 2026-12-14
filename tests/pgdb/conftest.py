import pytest
from sqlalchemy import Column, MetaData, Table
from sqlalchemy.dialects.postgresql import DATE, TIMESTAMP, VARCHAR

from src.pgdb.connection import engine


# Separate metadata + table so tests never touch the real "user" table.
test_metadata = MetaData()

test_user = Table(
    "test_user_crud",
    test_metadata,
    Column("user_id", VARCHAR(50), nullable=False),
    Column("name", VARCHAR(50), nullable=False),
    Column("email", VARCHAR(150), nullable=False),
    Column("gender", VARCHAR(1), nullable=False),
    Column("birth_date", DATE, nullable=False),
    Column("created_at", TIMESTAMP, nullable=False),
    Column("membership", VARCHAR(10), nullable=False),
)


@pytest.fixture
def table():
    """Create a fresh test table for each test and drop it afterwards."""
    test_metadata.drop_all(engine)    # clear out anything left from before
    test_metadata.create_all(engine)  # create a fresh table
    yield test_user                   # the test runs here
    test_metadata.drop_all(engine)    # drop it again afterwards


@pytest.fixture
def sample_rows():
    return [
        {
            "user_id": "u-1",
            "name": "Alice",
            "email": "alice@example.com",
            "gender": "F",
            "birth_date": "1990-01-01",
            "created_at": "2026-01-01 10:00:00",
            "membership": "gold",
        },
        {
            "user_id": "u-2",
            "name": "Bob",
            "email": "bob@example.com",
            "gender": "M",
            "birth_date": "1985-05-05",
            "created_at": "2026-01-02 11:00:00",
            "membership": "silver",
        },
    ]
