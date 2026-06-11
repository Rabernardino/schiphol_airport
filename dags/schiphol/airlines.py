

import os
import sys

sys.path.append(os.path.dirname(__file__))

from utils.pagination import next_page
from utils.airlines_help import transform_airlines, load_airlines

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.http.operators.http import HttpOperator

with DAG(
    dag_id='schiphol_airlines',
    catchup=False
) as dag:
    
    task_create_table = SQLExecuteQueryOperator(
        task_id = 'create_table_airlines',
        conn_id= 'schiphol_db',
        sql= 'sql/create_table_airlines.sql'
    )


    task_extract_airlines = HttpOperator(
        task_id= 'excract_airlines',
        http_conn_id= 'schiphol_conn',
        endpoint= 'airlines',
        method= 'GET',
        pagination_function= next_page,
        log_response=True
    )


    task_transform_airlines = PythonOperator(
        task_id= 'transform_airlines',
        python_callable= transform_airlines
    )


    task_load_airlines = PythonOperator(
        task_id= 'load_airlines',
        python_callable= load_airlines,
        op_kwargs={'conn_id':'schiphol_db'}
    )


    task_create_table >> task_extract_airlines >> task_transform_airlines >> task_load_airlines




