

import os
import sys

sys.path.append((os.path.dirname(__file__)))

from utils.pagination import next_page
from utils.destinations_help import transform_destinations, load_destinations

from airflow import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator



with DAG(
    dag_id='schiphol_destinations',
    catchup=False
) as dag:
    

    task_create_destination_table = SQLExecuteQueryOperator(
        task_id='create_destination_table',
        conn_id='schiphol_db',
        sql='sql/create_table_destinations.sql'
    )


    task_extract_destinations = HttpOperator(
        task_id='extract_destinations',
        http_conn_id='schiphol_conn',
        method='GET',
        endpoint='destinations',
        pagination_function=next_page,
        log_response=True,
    )


    task_transform_destinations = PythonOperator(
        task_id='transform_destinations',
        python_callable=transform_destinations
    )


    task_load_destinations = PythonOperator(
        task_id='load_destinations',
        python_callable=load_destinations,
        op_kwargs={'conn_id':'schiphol_db'}
    )


    task_create_destination_table >> task_extract_destinations >> task_transform_destinations >> task_load_destinations