from sqlalchemy import Table, Column
from sqlalchemy.dialects.postgresql import VARCHAR, TIMESTAMP, DATE

from src.pgdb.metadata import metadata


users = Table(
    "users",
    metadata,
    Column( "user_id",  VARCHAR(50), nullable=False, primary_key=True ),
    Column( "name",  VARCHAR(50), nullable=False ),
    Column( "email",  VARCHAR(150), nullable=False ),
    Column( "gender",  VARCHAR(1), nullable=False ),
    Column( "birth_date",  DATE, nullable=False ),
    Column( "created_at",  TIMESTAMP, nullable=False ),
    Column( "membership",  VARCHAR(10), nullable=False ),
)