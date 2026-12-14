
from google.cloud import bigquery
import os
from dotenv import load_dotenv
load_dotenv()


# build bigquery client with service key

PATH_TO_GCP_KEY = os.getenv("PATH_TO_GCP_KEY")

bq_client = bigquery.Client.from_service_account_json(PATH_TO_GCP_KEY)