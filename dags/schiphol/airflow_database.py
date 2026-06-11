

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator



with DAG(
    dag_id='create_schiphol_db',
    description='Creating database for Schiphol ETL'
) as dag:
    
    task_create_database = SQLExecuteQueryOperator(
        task_id='create_database',
        conn_id='postgresql_conn',
        sql="""
            CREATE DATABASE schiphol_db
            WITH
            OWNER = airflow
            ENCODING = 'UTF8'
            LC_COLLATE = 'en_US.UTF-8'
            LC_CTYPE = 'en_US.UTF-8'
            TEMPLATE = template0;    
        """,
        autocommit=True
    )


    task_grant_permission = SQLExecuteQueryOperator(
        task_id = 'grant_permissions',
        conn_id='postgresql_conn',
        sql="""
        GRANT ALL PRIVILEGES ON DATABASE schiphol_db TO airflow;
        GRANT CONNECT ON DATABASE schiphol_db TO airflow;
        GRANT TEMPORARY ON DATABASE schiphol_db TO airflow;
        """,
        autocommit=True
    )


    task_create_database >> task_grant_permission
