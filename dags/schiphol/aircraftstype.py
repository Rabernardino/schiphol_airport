
import os
import sys

sys.path.append(os.path.dirname(__file__))

from utils.pagination import next_page
from utils.aircraftstype_help import transform_aircrafts, load_aircraftypes

from airflow import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


with DAG(
    dag_id = 'schiphol_aircrafstype',
    catchup=False
) as dag:
    

    create_table_aircraftypes = SQLExecuteQueryOperator(
        task_id ='create_table_aircraftypes',
        conn_id='schiphol_db',
        sql='sql/create_table_aircrafttypes.sql'
    )


    extract_airfcraftypes = HttpOperator(
        task_id='extract',
        http_conn_id='schiphol_conn',
        method='GET',
        endpoint='aircrafttypes',
        pagination_function=next_page,
        log_response=True,
    )


    transform_aircraftypes = PythonOperator(
        task_id='transform',
        python_callable=transform_aircrafts
    )


    load_aircraftypes = PythonOperator(
        task_id='load_aircraftypes',
        python_callable=load_aircraftypes,
        op_kwargs={'conn_id':'schiphol_db'}
    )

    create_table_aircraftypes >> extract_airfcraftypes >> transform_aircraftypes >> load_aircraftypes
