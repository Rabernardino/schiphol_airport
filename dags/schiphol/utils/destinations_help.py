

import json
from psycopg2.extras import execute_values

from airflow.exceptions import AirflowException
from airflow.providers.postgres.hooks.postgres import PostgresHook

def transform_destinations(**kwargs):
    result = []
    destinations = []

    ti = kwargs['ti']

    pages = ti.xcom_pull(task_ids='extract_destinations', key='return_value')
    
    for page in pages:
        page = json.loads(page)
        destinations.extend(page.get('destinations'))


    for destination in destinations:

        name = destination.get('publicName')

        if name:
            name = name.get('english')

        result.append(
            {
                'name':name,
                'country':str(destination.get('country') or ''),
                'city':str(destination.get('city') or ''),
                'iata':str(destination.get('iata') or '')
            }
        )

    return result



def load_destinations(conn_id, **kwargs):
    values = []

    ti = kwargs['ti']

    destinations = ti.xcom_pull(task_ids='transform_destinations', key='return_value')


    for destination in destinations:

        name = destination.get('name')
        country = destination.get('country')
        city = destination.get('city')
        iata = destination.get('iata')

        values.append((name, country, city, iata))

    if not values:
        raise AirflowException('There is no valid lines for insert')


    sql = """
        INSERT INTO destinations (name, country, city, iata)
        VALUES %s
    """

    hook = PostgresHook(postgres_conn_id = conn_id)

    with hook.get_conn() as conn:
        with conn.cursor() as cursor:

            execute_values(cursor, sql, values, page_size=10000)

            conn.commit()


    return len(values)


