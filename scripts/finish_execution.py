from datetime import datetime
# uuid permite generar una parte aleatoria del execution_id.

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
def finish_execution():

    connection=None
    try:

        context = get_current_context()
        ti = context["ti"]
        execution_id = ti.xcom_pull(task_ids="start_execution")
 
        end_time = datetime.now()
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

        #  ACTUALIZAR TABLA CONTROL_ETL PARA CABIAR EL STATUS A FINALIZADO EXITOSAMENTE
        cursor.execute("""
            UPDATE control_etl
            SET 
                status = 'SUCCESS',
                end_time = %s
            WHERE execution_id = %s
        """, (execution_id, end_time))


        # Confirmar transacción.
        connection.commit()

        logging.info("ETL con executios_id %s terminado exitosamente.", execution_id)

        return 


    except Exception as error:
        if connection is not None:
            connection.rollback()

        logging.exception("Error finalizando ejecución ETL: %s", error)
        raise

    finally:
        if connection is not None:
            connection.close()
