import os
import sys
from datetime import datetime, timedelta

from airflow.decorators import dag, task

# Necessário para o Airflow encontrar o módulo pipeline dentro de scripts/
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
from pipeline import extract, transform, validate, load

default_args = {
    "owner": "adriano",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


@dag(
    dag_id="pipeline_clima_br",
    description="Pipeline ETL — dados climáticos de cidades brasileiras",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["etl", "clima", "semana9"],
)
def pipeline_clima_br():

    @task
    def t_extract():
        return extract()

    @task
    def t_transform(resultados):
        return transform(resultados)

    @task
    def t_validate(registros):
        return validate(registros)

    @task
    def t_load(registros):
        load(registros)

    # O TaskFlow passa os dados entre tasks via XCom automaticamente
    resultados = t_extract()
    registros = t_transform(resultados)
    validados = t_validate(registros)
    t_load(validados)


pipeline_clima_br()
