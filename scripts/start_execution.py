from datetime import datetime
# uuid permite generar una parte aleatoria del execution_id.
# import uuid

# logging permite registrar información del proceso.
import logging

# mysql.connector pARA conectarnos a MySQL.
import mysql.connector

import os

# Import de Airflow para acceder al contexto de la task
from airflow.operators.python import get_current_context


# CONFIGURACIÓN DE LOGS
logging.basicConfig(
    # Mostrar mensajes INFO, WARNING, ERROR, etc.
    level=logging.INFO,
    # Formato de cada mensaje del log.
    format="%(asctime)s - %(levelname)s - %(message)s"
)


# FUNCIÓN START EXECUTIONS
def start_execution():

    """
    Crea una nueva ejecución del ETL:
    1. Genera execution_id.
    2. Inserta registro en control_etl.
    3. Estado inicial = RUNNING.
    4. Retorna execution_id para las siguientes tasks.
    """
    connection = None

    try:
        now = datetime.now()

        context = get_current_context()


        execution_id = context["run_id"]
        dag_id = context["dag"].dag_id
        logging.info("Nueva ejecución ETL creada: %s", execution_id)


        # CONEXIÓN a MYSQL
        connection = mysql.connector.connect(
            # Nombre del contenedor MySQL.
            host=os.getenv("MYSQL_HOST"),
            # Puerto de MySQL.
            port=int(os.getenv("MYSQL_PORT", "3306")),
            # Base de datos VinkOS.
            database=os.getenv("MYSQL_DATABASE"),
            # Usuario del ETL.
            user=os.getenv("MYSQL_USER"),
            # Password.
            password=os.getenv("MYSQL_PASSWORD"),
        )


        # Crear cursor para ejecutar consultas SQL.
        cursor = connection.cursor()

        # INSERT en la tabla CONTROL_ETL
        query = """
            INSERT IGNORE INTO control_etl (
                execution_id,
                dag_id,
                execution_date,
                start_time,
                status
            )
            VALUES (%s, %s, %s, %s, %s)
        """

        values = (
            execution_id,
            dag_id,
            now,
            now,
            "RUNNING",
        )
        # Ejecutar INSERT.
        cursor.execute(query, values)
        # Confirmar transacción.
        connection.commit()

        logging.info("Execution ID %s registrado con estado RUNNING.", execution_id)

        return execution_id


    except Exception as error:
        if connection is not None:
            connection.rollback()

        logging.exception("Error creando ejecución ETL: %s",error)

        raise

    finally:
        if connection is not None:
            connection.close()
