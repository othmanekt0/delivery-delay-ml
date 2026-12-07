from datetime import datetime, timedelta
import json
import time
import urllib.request
from airflow import DAG
from airflow.operators.python import PythonOperator

def submit(stage):
    url="http://worker:8090/jobs/"
    req=urllib.request.Request(url+stage,data=b"",method="POST")
    with urllib.request.urlopen(req,timeout=20) as response:
        uid=json.load(response)["id"]
    while True:
        with urllib.request.urlopen(url+uid,timeout=20) as response:
            result=json.load(response)
        if result["status"]=="ok":
            return
        if result["status"] in ("failed","unknown"):
            raise RuntimeError(result)
        time.sleep(3)

with DAG("livraisons_olist",start_date=datetime(2024,1,1),schedule=None,
         catchup=False,max_active_runs=1) as dag:
    steps=[PythonOperator(task_id=s,python_callable=submit,op_args=[s],
           execution_timeout=timedelta(minutes=30)) for s in ("historical","train","publish","replay","stream")]
    for before,after in zip(steps,steps[1:]):
        before >> after

