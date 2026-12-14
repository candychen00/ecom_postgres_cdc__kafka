
"""
efore running tests, must run consumer.py
"""

import pytest
from google.cloud import bigquery
from sqlalchemy import Table, text

from src.pgdb.connection import engine
from src.pgdb.metadata import metadata
from src.pgdb.crud.create import insert_data_to_table
from src.pgdb.crud.delete import delete_data_from_table
from src.pgdb.crud.update import update_data_in_table
from src.kfk.helper_fn.users_restore import restore_read_create, restore_del, restore_update
from src.kfk.bq.bq_client import bq_client

import time
from datetime import datetime, date
import os
from dotenv import load_dotenv
load_dotenv()
from pprint import pprint




PG_TABLE_NAME = "users"
PG_TABLE_OBJ = Table(PG_TABLE_NAME, metadata, autoload_with=engine)

BQ_TABLE_SILVER = "faker-ecom-project.kafka_users.users_silver_it"
GCP_PROJECT_ID = "faker-ecom-project"
PATH_TO_GCP_KEY = os.getenv("PATH_TO_GCP_KEY")



# ===== PREP =====


def make_user(user_id):
    """Build a fake user row."""
    return {
        "user_id": user_id,
        "name": f"name-{user_id}",
        "email": f"{user_id}@example.com",
        "gender": "F",
        "birth_date": "1990-01-01",
        "created_at": "2026-01-01 10:00:00",
        "membership": "free",
    }



def setup_user(user_id: str):
    user_data = make_user(user_id)
    insert_data_to_table(PG_TABLE_NAME, user_data)
    
    sql = f"""
    SELECT * FROM `{BQ_TABLE_SILVER}`
    WHERE user_id = @user_id
    """
    params = [bigquery.ScalarQueryParameter("user_id", "STRING", user_id)]

    wait_for_rows(sql, params, timeout=60, interval=5)




def wait_for_rows(sql, params=None, timeout=120, interval=3):
    """輪詢 BigQuery, 直到查到資料或逾時。"""
    job_config = bigquery.QueryJobConfig(query_parameters=params or [])
    deadline = time.monotonic() + timeout
    while True:
        rows = bq_client.query(sql, job_config=job_config).result()
        rows_result = [dict(r) for r in rows]
        if rows_result:
            return rows_result
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{timeout}s 內 BigQuery 沒有出現預期資料")
        time.sleep(interval)








# ===== PYTESTS =====


def test_insert_data_to_table():
    user_id = f'user_test_insert_{int(time.time())}'
    user_data = make_user(user_id)

    insert_data_to_table(PG_TABLE_NAME, user_data)

    sql = f"""
    SELECT * FROM `{BQ_TABLE_SILVER}`
    WHERE user_id = @user_id
    """
    params = [bigquery.ScalarQueryParameter("user_id", "STRING", user_id)]

    rows_result = wait_for_rows(sql, params, timeout=120, interval=5)
    pprint(rows_result)

    assert len(rows_result) == 1
    assert rows_result[0]["user_id"] == user_id
    assert isinstance( rows_result[0]["birth_date"], date)
    assert isinstance( rows_result[0]["joined_at"], datetime)
    assert isinstance( rows_result[0]["created_at"], datetime)
    assert rows_result[0]["deleted_at"] == None




def test_delete_data_from_table():
    user_id = f'user_test_delete_{int(time.time())}'
    setup_user(user_id)

    sql = f"""
    SELECT * FROM `{BQ_TABLE_SILVER}`
    WHERE user_id = @user_id
    AND deleted_at IS NOT NULL
    """
    params = [bigquery.ScalarQueryParameter("user_id", "STRING", user_id)]
    
    delete_data_from_table(PG_TABLE_NAME, PG_TABLE_OBJ.c.user_id == user_id)

    deleted_user = wait_for_rows(sql, params, timeout=120, interval=5)

    assert len(deleted_user) == 1
    assert deleted_user[0]["user_id"] == user_id
    assert isinstance( deleted_user[0]["deleted_at"] , datetime)   




def test_update_data_in_table():
    user_id = f"user_test_update_{int(time.time())}"
    setup_user(user_id)

    new_values = {
        "name": "new_name",
        "email": "new@gmail.com",
        "membership": "premium",
    }
    params = [bigquery.ScalarQueryParameter("user_id", "STRING", user_id)]

    update_data_in_table(PG_TABLE_NAME, PG_TABLE_OBJ.c.user_id == user_id, new_values)

    sql = f"""
    SELECT * FROM `{BQ_TABLE_SILVER}`
    WHERE user_id = @user_id
    AND name = "new_name"
    """

    updated_user = wait_for_rows(sql, params, timeout=120, interval=5)

    assert len(updated_user) == 1
    assert updated_user[0]["name"] == "new_name"
    assert updated_user[0]["email"] == "new@gmail.com"
    assert updated_user[0]["membership"] == "premium"
    assert updated_user[0]["deleted_at"] == None



    


        

    




