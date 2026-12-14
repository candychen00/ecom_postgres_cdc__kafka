
from confluent_kafka import Consumer, Producer
from google.cloud import bigquery

import json
import time
import signal
import os
from dotenv import load_dotenv
load_dotenv()

from src.kfk.bq.bq_client import bq_client
from src.kfk.helper_fn.msg_de_serialize import decode_msg_to_dict
from src.kfk.helper_fn.msg_ts_convert import epoch_ms_to_taipei_datetime
from src.kfk.helper_fn.users_restore import restore_read_create, restore_del, restore_update






"""
Consumer/Producer - Prep
"""

TOPIC_NAME = os.getenv("KAFKA_TOPIC", "pg.public.users")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "consumer_main")

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",   # Start from beginning if no committed offset exists
    "enable.auto.commit": False,         # Commit manually after processing
})
consumer.subscribe([TOPIC_NAME])

producer = Producer({"bootstrap.servers": "localhost:9092"})




"""
BigQuery - Prep
"""

# create table if not exists

BQ_TABLE_SUFFIX = os.getenv("BQ_TABLE_SUFFIX", "")     # e.g. "_it" -> users_raw_it (integration tests)

BQ_TABLE_USERS_RAW = f"faker-ecom-project.kafka_users.users_raw{BQ_TABLE_SUFFIX}"     # kafka payload records table
BQ_TABLE_USERS_SILVER = f"faker-ecom-project.kafka_users.users_silver{BQ_TABLE_SUFFIX}"     # the restored table
BQ_TABLE_USERS_STAGING_DEL = f"faker-ecom-project.kafka_users.users_staging_del{BQ_TABLE_SUFFIX}"
BQ_TABLE_USERS_STAGING_UPD = f"faker-ecom-project.kafka_users.users_staging_upd{BQ_TABLE_SUFFIX}"

schema_users_raw = [
    bigquery.SchemaField("msg_topic", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("msg_partition", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("msg_offset", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("created_at", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("operation", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("user_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("payload", "STRING", mode="REQUIRED"),
]

schema_users_silver = [
    bigquery.SchemaField("user_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("email", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("gender", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("birth_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("joined_at", "DATETIME", mode="REQUIRED"),
    bigquery.SchemaField("membership", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("created_at", "DATETIME", mode="REQUIRED"),
    bigquery.SchemaField("deleted_at", "DATETIME", mode="NULLABLE"),
]

bq_table_users_raw = bigquery.Table(BQ_TABLE_USERS_RAW, schema=schema_users_raw)
bq_table_users_silver = bigquery.Table(BQ_TABLE_USERS_SILVER, schema=schema_users_silver)

bq_client.create_table(bq_table_users_raw, exists_ok=True)
bq_client.create_table(bq_table_users_silver, exists_ok=True)








"""
Flush - Prep
"""

BATCH : list[dict] = []
FLUSH_BATCH_SIZE = 5
LAST_FLUSH_TIME = time.time()  # Get the time in seconds since epoch
FLUSH_WAITING_SECONDS = 20


def should_flush():
    if (
        ( len(BATCH) >= FLUSH_BATCH_SIZE ) or
        ( len(BATCH)>0 and (time.time()-LAST_FLUSH_TIME) >= FLUSH_WAITING_SECONDS )
    ):
        return True
    else:
        return False


def flush():

    global LAST_FLUSH_TIME, BATCH

    if BATCH != []:

        # load to users_raw table
        job_raw = bq_client.load_table_from_json(BATCH, BQ_TABLE_USERS_RAW)
        job_raw.result()

        if job_raw.error_result:
            print(f"Encountered errors while inserting rows")
            return
        
        print(f"Loaded {job_raw.output_rows} rows to BigQuery 'users_raw' table successfully!")

        # load to users_silver table
        restore_read_create(BATCH, bq_client, BQ_TABLE_USERS_SILVER) # t/f
        restore_del(BATCH, bq_client, BQ_TABLE_USERS_STAGING_DEL, BQ_TABLE_USERS_SILVER) # t/f
        restore_update(BATCH, bq_client, BQ_TABLE_USERS_STAGING_UPD, BQ_TABLE_USERS_SILVER) # t/f

        # commit
        consumer.commit(asynchronous=False)
        BATCH = []
        LAST_FLUSH_TIME = time.time()







"""
Consumer - Run
"""

print("Consumer start listening...")

RETRIES = 3

RUNNING = True

def stop(signum, frame):
    global RUNNING
    print("Stop signal received, finishing current batch...")
    RUNNING = False

signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)

try:
    while RUNNING:
        msg = consumer.poll(1)

        if msg is None:
            if should_flush():
                flush()
            continue

        if msg.error():
            print("Msg consume error.")
            if should_flush():
                flush()
            continue

        if msg != None and msg.value() != None:

            try:
                for attempt in range(1, RETRIES+1):
                    print(f"Read msg retry attempt {attempt} - starts.") 

                    msg_key = decode_msg_to_dict(msg.key())     #type:ignore
                    msg_value = decode_msg_to_dict(msg.value())         #type:ignore
                    msg_payload = msg_value["payload"]
                    msg_ts = epoch_ms_to_taipei_datetime(msg_payload["ts_ms"])
                    msg_id = msg_key["payload"]["user_id"]
                    msg_op = msg_payload["op"]

                    add_to_batch = {
                        "msg_topic": msg.topic(),
                        "msg_partition": msg.partition(),
                        "msg_offset": msg.offset(),
                        "created_at": msg_ts,
                        "user_id": msg_id,
                        "operation": msg_op,
                        "payload": json.dumps( msg_payload )
                    }
                    print(f"{msg.topic()}, {msg.partition()}, {msg.offset()}, {msg_ts}, {msg_op}, {msg_id}")

                    BATCH.append(add_to_batch)

                    if should_flush():
                        flush()

                    break


            except Exception as e:
                print("Error reading kafka msg.")
                print("Add the fail kafka msg to DLQ topic.")

                if attempt == RETRIES:
                    if msg != None and msg.value() != None:

                        msg_key = decode_msg_to_dict(msg.key())     #type:ignore
                        msg_value = decode_msg_to_dict(msg.value())         #type:ignore
                        msg_payload = msg_value["payload"]

                        producer.produce(
                            topic= f"{TOPIC_NAME}_dlq",
                            value= msg.value(),
                            key = f"{msg.topic()}_{msg.partition()}_{msg.offset()}",  #topic_partition_offset
                            headers= {
                                "og_topic": msg.topic(),
                                "og_partition": str(msg.partition()),
                                "og_offset": str(msg.offset()),
                                "og_timestamp": epoch_ms_to_taipei_datetime(msg_payload["ts_ms"]),
                                "og_key": msg_key["payload"]["user_id"],
                                "og_operation": msg_payload["op"]
                            }
                        )
                        consumer.commit(asynchronous=False)

            finally:
                print(f"Read msg retry attempt {attempt} - ends.")
                print("------")


    flush()  # write + commit whatever is still in BATCH

finally:
    consumer.close()
    print("consumer stopped.")


