

import json

from datetime import datetime

from airflow import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator


def gerar_report(**kwargs):
    ti = kwargs['ti']

    todos = ti.xcom_pull(task_ids='coletar_dados_api', key='return_value')
    todos_dict = json.loads(todos)

    completas = [todo for todo in todos_dict if todo['completed'] == True]
    incompletas = [todo for todo in todos_dict if todo['completed'] == False]

    total = len(todos_dict)

    pct_completas = (len(completas)/total) * 100
    pct_incompletas = (len(incompletas)/total) * 100

    print(f'Atividade completas:{pct_completas:2f}%')   
    print(f'Atividade incompletas:{pct_incompletas:2f}%')

    return pct_completas, pct_incompletas 




with DAG(
    dag_id = 'dag_example3_v1',
    start_date = datetime(2026,6,4),
    catchup=False 
) as dag:
    
    task_coletar_dados_api = HttpOperator(
        task_id='coletar_dados_api',
        endpoint= 'todos',
        http_conn_id= 'json_placeholder',
        method='GET',
        response_filter= lambda response: response.text
    )

    task_report = PythonOperator(
        task_id = 'gerar_report',
        python_callable=gerar_report
    )


    task_coletar_dados_api >> task_report