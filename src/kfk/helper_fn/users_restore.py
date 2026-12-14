
from google.cloud import bigquery
import json
from src.kfk.helper_fn.msg_ts_convert import days_to_date, micros_to_datetime



def restore_read_create(batch, BQclient, target_table):
    print("-- Restore: READ / CREATE --")
    data_to_add = []

    for msg in batch:
        if msg["operation"] == "r" or msg["operation"] == "c":

            payload = json.loads(msg["payload"])

            data_to_add.append({
                "user_id": payload["after"]["user_id"],
                "name": payload["after"]["name"],
                "email": payload["after"]["email"],
                "gender": payload["after"]["gender"],
                "birth_date": days_to_date(payload["after"]["birth_date"]),
                "joined_at": micros_to_datetime(payload["after"]["created_at"]),
                "membership": payload["after"]["membership"],
                "created_at": msg["created_at"],
                "deleted_at": None
            })

    job = BQclient.load_table_from_json( data_to_add , target_table)
    job.result()

    if job.error_result:
        print(f"Encountered errors while restoring 'read/create' operation.")
        return False
    print(f"added {job.output_rows} rows to '{target_table}' table.")
    return True







def restore_del(batch, BQclient, target_table, silver_table):
    print("-- Restore: DELETE --")

    # create staging table

    data_to_upload = []
    for msg in batch:
        if msg["operation"] == "d":
            data_to_upload.append({
                "user_id": msg["user_id"],
                "deleted_at": msg["created_at"]
            })

    job_config = bigquery.LoadJobConfig(
        schema=[
            bigquery.SchemaField("user_id", "STRING"),
            bigquery.SchemaField("deleted_at", "DATETIME"),
        ],
        write_disposition="WRITE_TRUNCATE",
    )

    job = BQclient.load_table_from_json( data_to_upload, target_table, job_config=job_config )
    job.result()
    if job.error_result:
        print(f"Encountered errors while restoring 'delete' operation.")
        return False
    print(f"Added {job.output_rows} rows to {target_table} table.")


    # update rows
    query = f"""
    MERGE `{silver_table}` AS target
    USING `{target_table}` AS source
    ON target.user_id = source.user_id

    WHEN MATCHED THEN
        UPDATE SET
            target.deleted_at = source.deleted_at
    """

    job = BQclient.query(query)
    try:
        job.result()
    except Exception as e:
        print(f"Encountered errors while restoring 'delete' operation.")
        return False
    print(f"Updated {job.num_dml_affected_rows} rows in '{silver_table}' table.")
    return True






def restore_update(batch, BQclient, target_table, silver_table):
    print("-- Restore: UPDATE --")

    data_to_upload = []

    for msg in batch:
        if msg["operation"] == "u":

            payload = json.loads(msg["payload"])

            data_to_upload.append({
                "user_id": payload["after"]["user_id"],
                "name": payload["after"]["name"],
                "email": payload["after"]["email"],
                "gender": payload["after"]["gender"],
                "birth_date": days_to_date(payload["after"]["birth_date"]),
                "joined_at": micros_to_datetime(payload["after"]["created_at"]),
                "membership": payload["after"]["membership"],
            })

    job_config = bigquery.LoadJobConfig(
        schema=[
            bigquery.SchemaField("user_id", "STRING"),
            bigquery.SchemaField("name", "STRING"),
            bigquery.SchemaField("email", "STRING"),
            bigquery.SchemaField("gender", "STRING"),
            bigquery.SchemaField("birth_date", "DATE"),
            bigquery.SchemaField("joined_at", "DATETIME"),
            bigquery.SchemaField("membership", "STRING"),
        ],
        write_disposition="WRITE_TRUNCATE",
    )
    job = BQclient.load_table_from_json( data_to_upload, target_table, job_config=job_config )
    job.result()
    if job.error_result:
        print(f"Encountered errors while restoring 'update' operation.")
        return False
    print(f"Added {job.output_rows} rows to {target_table} table.")
    
    
    # update rows
    query = f"""
    MERGE `{silver_table}` AS target
    USING `{target_table}` AS source
    ON target.user_id = source.user_id

    WHEN MATCHED THEN
        UPDATE SET
            target.user_id = source.user_id,
            target.name = source.name,
            target.email = source.email,
            target.gender = source.gender,
            target.birth_date = source.birth_date,
            target.joined_at = source.joined_at,
            target.membership = source.membership
    """

    job = BQclient.query(query)
    try:
        job.result()
    except Exception as e:
        print(f"Encountered errors while restoring 'update' operation.")
        return False
    print(f"Updated {job.num_dml_affected_rows} rows in '{silver_table}' table.")
    return True


