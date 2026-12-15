
from sqlalchemy import Table

from src.pgdb.connection import engine

# sample data - can delete
# sample_data = [
#     {"name": "Username A", "id": 1},
#     {"name": "Username B", "id": 2},
# ]

def insert_data_to_table(metadata, table_name: str, data):
    table = Table(table_name, metadata, autoload_with=engine)

    with engine.begin() as conn:
        stmt = table.insert()
        conn.execute( stmt, data )