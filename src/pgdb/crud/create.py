
from sqlalchemy import Table

from src.pgdb.connection import engine
from src.pgdb.metadata import metadata

# sample data - can delete
# sample_data = [
#     {"name": "Username A", "id": 1},
#     {"name": "Username B", "id": 2},
# ]

def insert_data_to_table(table_name: str, data, metadata = metadata, engine = engine):
    table = Table(table_name, metadata, autoload_with=engine)

    with engine.begin() as conn:
        stmt = table.insert()
        conn.execute( stmt, data )