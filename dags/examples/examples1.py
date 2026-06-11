

from airflow import DAG
from datetime import datetime
from airflow.providers.standard.operators.bash import BashOperator


dag = DAG(
   dag_id='dag_example_v1',
   description='DAG de teste utilizando o comando Bash',
   start_date=datetime(2026,6,3),
   catchup=False
)


#Primeira Task
criar_diretorio = BashOperator(
    task_id='criar_diretorio',
    bash_command='mkdir -p /tmp/airflow_exemplo',
    dag=dag
)

#Segunda Task
adicionar_comandos = BashOperator(
    task_id='adicionar_comandos',
    bash_command='ls / > /tmp/airflow_exemplo/arquivo.txt',
    dag=dag
)

#Terceira Task
observar_comandos = BashOperator(
    task_id='observar_comandos',
    bash_command='cat /tmp/airflow_exemplo/arquivo.txt | xargs echo',
    dag=dag
)


criar_diretorio >> adicionar_comandos >> observar_comandos

