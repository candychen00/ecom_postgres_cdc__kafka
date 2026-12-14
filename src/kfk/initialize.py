
from src.pgdb.connection import engine
from src.pgdb.metadata import metadata
import src.pgdb.table  # noqa: F401 — registers the "users" table on metadata so create_all creates it
from src.pgdb.crud.create import insert_data_to_table
from src.api.get_data import get_data

from sqlalchemy import text
import os
from dotenv import load_dotenv
import requests, time, json



load_dotenv()
API_URL = os.getenv("API_URL")


"""
create table if not exists
"""
metadata.create_all(engine)


"""
add intitial data to table
"""
#api_data = get_data( f"{API_URL}?num=2")
#insert_data_to_table("users", api_data)


"""
create debezium user in postgres
"""
with engine.begin() as conn:
    conn.execute(text("ALTER TABLE users REPLICA IDENTITY FULL"))
    conn.execute(text("CREATE PUBLICATION dbz_pub FOR TABLE users"))

time.sleep(5)

with engine.connect() as conn:
    rows = conn.execute(text("SELECT pubname FROM pg_publication")).fetchall()
    print([r[0] for r in rows])



"""
CREATE & START DEBEZIUM CONNECTOR
"""

CONNECT_URL = "http://localhost:8083"
NAME = "pg-cdc-v2"
PG_USERNAME = os.getenv("PG_USERNAME")
PG_PASSWORD = os.getenv("PG_PASSWORD")
PG_DB_NAME = os.getenv("PG_DB_NAME")

connector_config = {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": PG_USERNAME,
    "database.password": PG_PASSWORD,
    "database.dbname": PG_DB_NAME,
    "topic.prefix": "pg",
    "topic.creation.default.partitions": "3",
    "topic.creation.default.replication.factor": "3",
    "plugin.name": "pgoutput",
    "publication.name": "dbz_pub",
    "table.include.list": "public.users",
}

# PUT 可重複執行:不存在就建立,存在就更新設定
res = requests.put(f"{CONNECT_URL}/connectors/{NAME}/config", json=connector_config)
print("Create Conncetor - status code:", res.status_code)
print(json.dumps(res.json(), indent=2, ensure_ascii=False))

# 等幾秒後檢查狀態
time.sleep(5)

status = requests.get(f"{CONNECT_URL}/connectors/{NAME}/status").json()

print("connector status:", status["connector"]["state"])

for t in status["tasks"]:
    print(f"task {t['id']} status:", t["state"])
    if t["state"] == "FAILED":
        print(t.get("trace", "")[:500])
