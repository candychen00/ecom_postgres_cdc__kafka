
from sqlalchemy import Table

from src.pgdb.connection import engine
from src.pgdb.metadata import metadata



# sample new_values - can delete
# new_values = {
#     "email": "new@example.com",
#     "membership": "free"
# }

# sample where_clause - can delete
# where_clause = users.c.user_id == "ec687d76-cb49-4a50-80a9-be4a63137450"


def update_data_in_table(table_name: str, where_clause, new_values, metadata = metadata, engine= engine):
    table = Table(table_name, metadata, autoload_with=engine)

    with engine.begin() as conn:
        stmt = table.update().where( where_clause )
        conn.execute(stmt, new_values)