
from sqlalchemy import func, Table

from src.pgdb.connection import engine
from src.pgdb.metadata import metadata

from pprint import pprint



def select_all_from_table(table_name: str, metadata = metadata, engine= engine):
    table = Table(table_name, metadata, autoload_with=engine)

    with engine.connect() as conn:
        stmt = table.select()
        result = conn.execute(stmt).mappings()
        result_to_return = [dict(row) for row in result]
    pprint(result_to_return)
    return result_to_return



# sample where_clause - can delete
# users.c.gender == "M"

def select_custom_from_table(table_name: str, where_clause, metadata = metadata, engine= engine):
    table = Table(table_name, metadata, autoload_with=engine)

    with engine.connect() as conn:
        stmt = table.select().where(where_clause)
        result = conn.execute(stmt).mappings()
        result_to_return = [dict(row) for row in result]
    pprint(result_to_return)
    return result_to_return



def select_random_user(table_name: str, metadata = metadata, engine= engine):
    table = Table(table_name, metadata, autoload_with=engine)

    with engine.connect() as conn:
        stmt = table.select().order_by(func.random()).limit(1)
        result = conn.execute(stmt).mappings()
        result_to_return = [dict(row) for row in result]
    pprint(result_to_return)
    return result_to_return