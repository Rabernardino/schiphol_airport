

import json
import logging

from psycopg2.extras import execute_values

from airflow.exceptions import AirflowException
from airflow.providers.postgres.hooks.postgres import PostgresHook


def transform_airlines(**kwargs):
    result = []
    airlines = []

    ti = kwargs['ti']

    pages = ti.xcom_pull(task_ids='excract_airlines', key='return_value')

    for page in pages:
        page = json.loads(page)
        airlines.extend(page.get('airlines'))

    
    for airline in airlines:

         result.append(
             {
                 'iata': str(airline.get('iata') or '').upper(),
                 'icao': str(airline.get('icao') or '').upper(),
                 'nvls': str(airline.get('nvls') or ''),
                 'name': str(airline.get('publicName') or '')            
             }
         )

    
    return result


def load_airlines(conn_id, **kwargs):
    values = []

    ti = kwargs['ti']

    airlines = ti.xcom_pull(task_ids='transform_airlines', key='return_value')

    if not airlines:
        logging.error('None data returned from transform process')

    for airline in airlines:

        iata = str(airline.get('iata') or '')
        icao = str(airline.get('icao') or '')
        nvls = str(airline.get('nvls') or '')
        name = str(airline.get('name') or '')

        values.append((iata, icao, nvls, name))

    if not values:
        raise AirflowException('There is no valid lines to insert')    

    
    sql = """
        INSERT INTO airlines (iata, icao, nvls, name)
        VALUES %s
        ON CONFLICT (iata, icao, nvls)
        DO NOTHING;
    """


    hook = PostgresHook(postgres_conn_id = conn_id)

    with hook.get_conn() as conn:
        with conn.cursor() as cursor:

            execute_values(cursor, sql, values, page_size=1000)

        conn.commit()


    return len(values)

    


