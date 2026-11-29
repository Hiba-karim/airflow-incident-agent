from datetime import datetime

from airflow.sdk import dag, task

@dag(
    dag_id = "hello_success",
    schedule= None, 
    start_date= datetime(2025,1,1),
    catchup= False,
)

def hello_success():
    @task
    def extract():
        print("Extracting data ...")
        return[1,2,3]

    @task
    def transform(data):
        print(f"Transforming {len(data)} rows")
        return [x*2 for x in data]

    @task
    def load(data):
        print(f"Loading {data}")

    load(transform(extract()))


hello_success()