import logging
import os
import mysql.connector


def notify_failure(context):

    connection = None

    try:
        ti = context["task_instance"]

        task_id = ti.task_id

        error = context.get("exception")

        execution_id = ti.xcom_pull(task_ids="start_execution")

        logging.error("Falló task=%s execution_id=%s error=%s",task_id,execution_id,error)

        # Si start_execution falló antes de generar el execution_id
        if not execution_id:
            logging.error("No existe execution_id para actualizar control_etl.")
            return

        connection = mysql.connector.connect(
            host=os.getenv("MYSQL_HOST"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.getenv("MYSQL_DATABASE"),
            user=os.getenv("MYSQL_USER"),
            password=os.getenv("MYSQL_PASSWORD")
        )

        cursor = connection.cursor()

        cursor.execute("""
            UPDATE control_etl
            SET status = 'FAILED',
                failed_task = %s,
                error_message = %s,
                end_time = NOW()
            WHERE execution_id = %s
        """, (
            task_id,
            str(error),
            execution_id
        ))

        connection.commit()

        logging.info(
            "Ejecución %s marcada como FAILED.",
            execution_id
        )

    except Exception as error:
        if connection is not None:
            connection.rollback()

        logging.exception(
            "Error actualizando control_etl después de fallo: %s",
            error
        )

    finally:
        if connection is not None:
            connection.close()
