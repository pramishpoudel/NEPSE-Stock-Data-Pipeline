from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from  Extract.main import main as extract_data
 
from data_processing.Schema_validation import validate_stock_data
from data_processing.silver import stock_df_updated
from Extract.minio_storage import client
from Extract.main import symbol
def extract_data_source():

    extract_data()

def bronze_to_silver():
    bucket='silver'
    # Check and create Silver bucket
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
    
    if validate_stock_data(stock_df_updated):
            stock_df_updated.write.format("parquet").mode("overwrite").save(f"s3a://{symbol}/stock_data/")
            print("Schema is validate sucessfully")
     
    



with DAG(
    dag_id="my_first_test_dag",
    start_date=datetime(2026, 12, 24),
    schedule=None,
    catchup=False,
    tags=["testing"],
) as dag:

    silver = PythonOperator(
        task_id="extraction-upto-silver",
        python_callable=extract_data_source,
    )

    finish = PythonOperator(
        task_id="fin",
        python_callable=bronze_to_silver,
    )

    silver >> finish