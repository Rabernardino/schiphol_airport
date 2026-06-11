

import random

from datetime import datetime

from airflow import DAG
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
from airflow.providers.standard.operators.python import PythonOperator




def numeros_aleatorios():
    numeros = [random.randint(1, 100) for i in range(10)]
    return numeros


def numeros_filtrados(ti:RuntimeTaskInstance):
    numeros = ti.xcom_pull(task_ids='criar_numeros', key='return_value')
    
    pares = [numero for numero in numeros if numero % 2 == 0]
    impares = [numero for numero in numeros if numero % 2 != 0]

    ti.xcom_push(key='pares', value=pares)
    ti.xcom_push(key='impares', value=impares)

    return pares, impares


def numero_report(ti:RuntimeTaskInstance):
    pares = ti.xcom_pull(task_ids='filtrar_numeros', key='pares')
    impares = ti.xcom_pull(task_ids='filtrar_numeros', key='impares')


    total = len(pares) + len(impares)
    pct_pares = (len(pares) / total) * 100
    pct_impares = (len(impares) / total) * 100

    print(f'Numeros pares:{pct_pares}')
    print(f'Numeros impares:{pct_impares}')

    


with DAG(
    dag_id='dag_examples2_v1',
    description='Dag utilizando operadores python',
    start_date=datetime(2026,6,3),
    catchup=False
) as dag:
    
    task_criar_numeros = PythonOperator(
        task_id = 'criar_numeros',
        python_callable = numeros_aleatorios
    )


    task_filtrar_numeros = PythonOperator(
        task_id = 'filtrar_numeros',
        python_callable =  numeros_filtrados
    )


    task_gerar_report = PythonOperator(
        task_id = 'gerar_report',
        python_callable = numero_report
    )


    task_criar_numeros >> task_filtrar_numeros >> task_gerar_report