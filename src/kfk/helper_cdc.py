
from src.pgdb.metadata import metadata
from src.pgdb.crud.create import insert_data_to_table
from src.pgdb.crud.read import select_random_user
from src.pgdb.crud.update import update_data_in_table
from src.pgdb.crud.delete import delete_data_from_table
from src.api.get_data import get_data

import os
from dotenv import load_dotenv
load_dotenv()
from pprint import pprint


API_URL = os.getenv("API_URL")
TABLE_NAME = "users"
TABLE_OBJ = metadata.tables.get(TABLE_NAME)

# insert
def cdc_insert():
    data = get_data(API_URL)

    insert_data_to_table(
        table_name= TABLE_NAME, 
        data= data,
    )

    print(f"Added a user:")
    pprint(data)


# update
def cdc_update_membership():
    rand_user = select_random_user(TABLE_NAME)[0]
    rand_user_id = rand_user["user_id"]
    og_membership = rand_user["membership"]

    new_membership = "premium" if og_membership == "free" else "free"

    update_data_in_table(
        table_name= TABLE_NAME, 
        where_clause= TABLE_OBJ.c.user_id == rand_user_id, 
        new_values= {"membership": new_membership}
    )

    print(f"Updated membership status from {og_membership} to {new_membership} for user_id {rand_user_id}.")


# delete
def cdc_delete():
    rand_user = select_random_user(TABLE_NAME)[0]
    rand_user_id = rand_user["user_id"]

    delete_data_from_table(
        table_name= TABLE_NAME, 
        where_clause= TABLE_OBJ.c.user_id == rand_user_id
    )

    print(f"Deleted user: (user_id: {rand_user_id})")
    pprint(rand_user)



cdc_insert()
cdc_update_membership()
cdc_delete()

