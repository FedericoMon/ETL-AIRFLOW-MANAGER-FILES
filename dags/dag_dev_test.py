from datetime import datetime, timedelta

# DAG representa el workflow completo de Airflow.
from airflow import DAG

# PythonOperator permite ejecutar funciones Python como tasks y apllicaciones pyspark.
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
import json
import sys

sys.path.append("/opt/airflow/scripts")

# Importamos las funciones que ejecutará cada task.
from start_execution import start_execution
from discover_and_download_files_test import discover_and_download_files
from backup_and_cleanup_test import backup_and_cleanup
from finish_execution import finish_execution

# Función utilizada cuando una task falla.
from alerts import notify_failure

# DEFAULT ARGS para todas las tasks.
default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=5),
    "on_failure_callback": notify_failure,
}

def decide_spark(ti):
    result = ti.xcom_pull(task_ids="discover_and_download_files")

    if result["status"] == "FILES_READY":
        return "validate_and_transform"

    return "finish_execution"

def decide_load(ti):

    result = json.loads(ti.xcom_pull(task_ids="validate_and_transform"))

    if result["status"] == "VALIDATED":
        return "load_and_reconcile"

    return "finish_execution"



    # resto de la lógica...

# DEFINICIÓN DEL DAG
with DAG(

    dag_id="vinkos_visitas_etl_dev_test",

    # Configuración deafult de las tasks.
    default_args=default_args,

    # Ejecutar todos los días a las 02:00.
    schedule="0 2 * * *",

    # Fecha desde la cual Airflow conoce el DAG.
    start_date=datetime(2026, 8, 1),

    # No ejecutar automáticamente días anteriores.
    catchup=False,

    # Evita tener dos ejecuciones del mismo ETL al mismo tiempo.
    max_active_runs=1,

    # Descripción visible desde Airflow.
    description="ETL diario de archivos de visitas VinkOS",
) as dag:


    # TASK 1 - CREAR EJECUCIÓN ETL
    start_execution_task = PythonOperator(
        task_id="start_execution",
        python_callable=start_execution,
    )

    # TASK 2 - BUSCAR Y DESCARGAR ARCHIVOS SFTP
    discover_task = PythonOperator(
        task_id="discover_and_download_files",
        python_callable=discover_and_download_files,
    )

    # TASK INTERMEDIA decide si continua el flujo o pasa a la task finish_execution
    decide_task = BranchPythonOperator(
        task_id="decide_validate_and_transform",
        python_callable=decide_spark
    )

    # TASK 3 - VALIDATE AND TRANSFORM
    validate_task = BashOperator(
        task_id="validate_and_transform",
        bash_command="""
        set -e

        RESULT_PATH="/opt/airflow/tmp/validate_result_{{run_id}}.json"
        rm -f "$RESULT_PATH"

        spark-submit \
        /opt/airflow/scripts/validate_and_transform.py \
        "{{ ti.xcom_pull(task_ids='discover_and_download_files')['manifest_path'] }}"

        cat "$RESULT_PATH"
        """,
        do_xcom_push=True        
    )

    # TASK INTERMEDIA decide si continua el flujo o pasa a la task finish_execution
    decide_load_task = BranchPythonOperator(
        task_id="decide_load",
        python_callable=decide_load
    )


    # TASK 4 - CARGAR MYSQL
    load_task = BashOperator(
        task_id="load_and_reconcile",
        bash_command="""
            spark-submit \
            /opt/airflow/scripts/load_and_reconcile.py \
            '{{ ti.xcom_pull(task_ids="validate_and_transform") }}'
        """,
        do_xcom_push=True
    )
    
    # TASK 5 - BACKUP Y LIMPIEZA
    backup_task = PythonOperator(
        task_id="backup_and_cleanup",
        python_callable=backup_and_cleanup,
    )


    # TASK 6 - FINALIZAR EJECUCIÓN
    finish_task = PythonOperator(
        task_id="finish_execution",
        python_callable=finish_execution,
        trigger_rule="none_failed_min_one_success"
    )


    # DEPENDENCIAS

    start_execution_task >> discover_task >> decide_task

    # HAY ARCHIVOS
    decide_task >> validate_task >> decide_load_task

    # VALIDACION OK
    decide_load_task >> load_task >> backup_task >> finish_task

    # NO HAY ARCHIVOS
    decide_task >> finish_task

    # NO HAY ARCHIVOS CON LAYOUT VALIDO
    decide_load_task >> finish_task





