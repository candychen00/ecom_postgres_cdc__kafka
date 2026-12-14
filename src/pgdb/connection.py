from sqlalchemy import create_engine, text
from dotenv import load_dotenv
import os


load_dotenv()
PG_USERNAME = os.getenv("PG_USERNAME")
PG_PASSWORD = os.getenv("PG_PASSWORD")
PG_DB_NAME = os.getenv("PG_DB_NAME")

engine = create_engine(f"postgresql+psycopg2://{PG_USERNAME}:{PG_PASSWORD}@localhost:5435/{PG_DB_NAME}")

with engine.connect() as conn:
    version = conn.execute(text("SELECT version()")).scalar_one()  #type:ignore
    print(version)

