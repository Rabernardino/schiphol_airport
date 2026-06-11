

import json
import logging


from psycopg2.extras import execute_values
from airflow.exceptions import AirflowException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance


logger = logging.getLogger(__file__)

def transform_aircrafts(ti:RuntimeTaskInstance):
    result = []
    aircrafttypes = []
    
    pages = ti.xcom_pull(task_ids='extract', key='return_value')

    for page in pages:
        page = json.loads(page)
        aircrafttypes.extend(page.get('aircraftTypes'))

    for aircraft in aircrafttypes:

        result.append(

            {
                'iataMain': str(aircraft.get('iataMain') or "").upper(),
                'iataSub': str(aircraft.get('iataSub') or "").upper(),
                'description': str(aircraft.get('longDescription') or "").upper(),
            }
        )


    return result



def load_aircraftypes(conn_id:str, **kwargs):
    values = []

    ti = kwargs['ti']

    rows = ti.xcom_pull(task_ids='transform', key='return_value')

    if not rows:
        logging.error('None data returned from transform process')

    for row in rows:
        iata_main = str(row.get('iataMain') or '')
        iata_sub = str(row.get('iataSub') or '')
        description = str(row.get('description') or '')

        values.append((iata_main, iata_sub, description))

    if not values:
        raise AirflowException('There is no valid lines for insert')
    

    hook = PostgresHook(postgres_conn_id=conn_id)

    sql = """
        INSERT INTO aircrafttypes (iata_main, iata_sub, description)
        VALUES %s
        ON CONFLICT (iata_main, iata_sub, description)
        DO NOTHING;
        """

    with hook.get_conn() as conn:
        with conn.cursor() as cursor:
            execute_values(cursor, sql, values, page_size=1000)

            conn.commit()

    return len(values)

