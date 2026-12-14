# How to set up?

1. `docker compose up -d`

2. `python -m src.kfk.initialize`

3. Open pgadmin, add a server:
    - General - Name: WHATEVER
    - Connection - Host home/Address: postgres
    - Connection - Port: 5432
    - Connection - Maintenance Database: pg_db
    - Connection - Username: user
    - Connection - Passward: password

4. Expected result:
    - Print out these in console:
        ```
        connector status: RUNNING
        task 0 status: RUNNING
        ```
    - See new topic show up `pg.public.users`
    - See 2 rows of record in postgres users table

5. Start Consumer: 
    
    In production env: `python -m src.kfk.consumer`

    During integration test: `BQ_TABLE_SUFFIX="_it" python -m src.kfk.consumer`


<br>


# How to run Integration test?

1. Start consumer: `BQ_TABLE_SUFFIX="_it" python -m src.kfk.consumer`

2. Run pytests: `BQ_TABLE_SUFFIX="_it" pytest tests/kfk/integration/test_kafka_to_bq.py::test_delete_data_from_table -v -s`
    - `-v`: Run pytests with the test names
    - `-s`: See the print results


<br>

# Note

### Debezium operation types on Payload
| op | Operation | Meaning |
|----|-----------|---------|
| `c` | Create | A new row was inserted (INSERT) |
| `u` | Update | An existing row was updated (UPDATE) |
| `d` | Delete | An existing row was deleted (DELETE) |
| `r` | Read | An existing row was read during an initial snapshot |
| `t` | Truncate | A table was truncated (TRUNCATE) |


# todo

[] create ci/cd: flow
    test tests/pgdb folder pytests
    -> run `BQ_TABLE_SUFFIX="_it" python -m src.kfk.consumer`
    -> test tests/kfk folder pytets
[] Create read me
[] upload github