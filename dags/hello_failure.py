from datetime import datetime

from airflow.sdk import dag, task

@dag(
    dag_id="hello_failure",
    schedule=None,
    start_date= datetime(2025, 1, 1),
    catchup=False,
)
def hello_failure():
    @task
    def extract():
        print("Extracting data...")
        return[] #the source returned nothing, but no error is raised

    @task
    def transform(data):
        print(f"Transforming {len(data)} rows")
        return [x*2 for x in data] + [data[0]] # breaks on empty data

    @task
    def load(data):
        print(f"Loading {data}")

    load(transform(extract()))

hello_failure()


    