
from sqlalchemy import Table

from src.pgdb.connection import engine



# sample where_clause - can delete
# where_clause = users.c.id == "2ff09453-a4a8-4cfc-8052-96da7d82e531"


def delete_data_from_table(metadata, table_name: str, where_clause):
    table = Table(table_name, metadata, autoload_with=engine)

    with engine.begin() as conn:
        stmt = table.delete().where( where_clause )
        conn.execute(stmt)