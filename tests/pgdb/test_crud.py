"""Integration tests for src/pgdb/crud against the docker-compose Postgres.

Requires the postgres container to be running (docker compose up -d postgres)
and PG_USERNAME / PG_PASSWORD / PG_DB_NAME set in .env.
"""

from src.pgdb.crud.create import insert_data_to_table
from src.pgdb.crud.delete import delete_data_from_table
from src.pgdb.crud.update import update_data_in_table
from src.pgdb.crud.read import (
    select_all_from_table,
    select_custom_from_table,
    select_random_user,
)
from src.pgdb.connection import engine






def fetch_all(table):
    with engine.connect() as conn:
        rows = conn.execute(table.select().order_by(table.c.user_id)).mappings().all()
    return [dict(r) for r in rows]






"""
Pytest for CREATE
"""

def test_insert_single_row(table, sample_rows):

    insert_data_to_table(
        table_name= table.name, 
        data = sample_rows[0], 
        metadata = table.metadata
    )
    rows = fetch_all(table)

    assert len(rows) == 1
    assert rows[0]["user_id"] == "u-1"
    assert rows[0]["email"] == "alice@example.com"



def test_insert_multiple_rows(table, sample_rows):

    insert_data_to_table(
        table_name= table.name, 
        data= sample_rows, 
        metadata= table.metadata
    )
    rows = fetch_all(table)

    assert [r["user_id"] for r in rows] == ["u-1", "u-2"]






"""
Pytest for UPDATE
"""

def test_update_only_matching_row(table, sample_rows):

    insert_data_to_table(
        table_name= table.name, 
        data= sample_rows, 
        metadata= table.metadata
    )
    update_data_in_table(
        table_name= table.name,
        where_clause= table.c.user_id == "u-1",
        new_values= {"email": "new@example.com", "membership": "free"},
        metadata= table.metadata
    )

    alice, bob = fetch_all(table)

    assert alice["email"] == "new@example.com"
    assert alice["membership"] == "free"
    assert alice["name"] == "Alice"  # untouched column
    assert bob["email"] == "bob@example.com"  # untouched row
    assert bob["membership"] == "silver"






"""
Pytest for DELETE
"""

def test_delete_only_matching_row(table, sample_rows):

    insert_data_to_table(
        table_name= table.name, 
        data= sample_rows, 
        metadata= table.metadata
    )
    delete_data_from_table(
        table_name= table.name, 
        where_clause= table.c.user_id == "u-2",
        metadata= table.metadata
    )
    rows = fetch_all(table)

    assert [r["user_id"] for r in rows] == ["u-1"]



def test_delete_with_no_match_is_noop(table, sample_rows):

    insert_data_to_table(
        table_name= table.name, 
        data= sample_rows,
        metadata= table.metadata
    )
    delete_data_from_table(
        table_name= table.name, 
        where_clause= table.c.user_id == "does-not-exist",
        metadata= table.metadata
    )
    rows = fetch_all(table)

    assert len(rows) == 2



"""
Pytest for READ
"""

def test_select_all_empty_table(table):

    rows = select_all_from_table(
        table_name= table.name,
        metadata= table.metadata
    )

    assert rows == []



def test_select_all_returns_every_row_as_dict(table, sample_rows):

    insert_data_to_table(
        table_name= table.name, 
        data= sample_rows,
        metadata= table.metadata
    )
    rows = select_all_from_table(
        table_name= table.name,
        metadata= table.metadata
    )

    assert len(rows) == 2
    assert all(isinstance(r, dict) for r in rows)
    assert {r["user_id"] for r in rows} == {"u-1", "u-2"}



def test_select_custom_filters_rows(table, sample_rows):

    insert_data_to_table(
        table_name= table.name, 
        data= sample_rows,
        metadata= table.metadata
    )
    rows = select_custom_from_table(
        table_name= table.name, 
        where_clause= table.c.gender == "M",
        metadata= table.metadata
    )

    assert len(rows) == 1
    assert rows[0]["user_id"] == "u-2"
    assert rows[0]["name"] == "Bob"



def test_select_custom_no_match_returns_empty(table, sample_rows):

    insert_data_to_table(
        table_name= table.name, 
        data= sample_rows[0],
        metadata= table.metadata
    )
    rows = select_custom_from_table(
        table_name= table.name, 
        where_clause= table.c.gender == "M",
        metadata= table.metadata
    )

    assert rows == []



def test_select_random_user_returns_one_existing_row(table, sample_rows):

    insert_data_to_table(
        table_name= table.name, 
        data= sample_rows,
        metadata= table.metadata
    )
    rows = select_random_user(
        table_name= table.name,
        metadata= table.metadata
    )

    assert len(rows) == 1
    assert rows[0]["user_id"] in {"u-1", "u-2"}



def test_select_random_user_empty_table(table):

    rows = select_random_user(
        table_name= table.name,
        metadata= table.metadata
    )

    assert rows == []
