import json
import logging
import os
import zipfile
import mysql.connector


def backup_and_cleanup(ti):

    connection = None

    try:
        # SALIDA DE validate_and_transform
        result = json.loads(ti.xcom_pull(task_ids="validate_and_transform"))

        manifest_path = result["manifest_path_silver"]

        # LEER MANIFEST
        with open(manifest_path, "r", encoding="utf-8") as file:
            manifest = json.load(file)

        execution_id = manifest["execution_id"]
        bronze_path = manifest["bronze_path"]

        logging.info("Iniciando backup execution_id=%s", execution_id)

        # MYSQL
        connection = mysql.connector.connect(
            host=os.getenv("MYSQL_HOST"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.getenv("MYSQL_DATABASE"),
            user=os.getenv("MYSQL_USER"),
            password=os.getenv("MYSQL_PASSWORD")
        )

        cursor = connection.cursor()

        # ARCHIVOS PENDIENTES
        cursor.execute("""
            SELECT file_name, status
            FROM control_carga_archivos
            WHERE execution_id = %s
              AND status IN ('RECONCILED', 'BACKED_UP')
        """, (execution_id,))

        files = cursor.fetchall()

        if not files:
            logging.info("No hay archivos pendientes de backup/cleanup.")

            return {
                "status": "NO_PENDING_FILES",
                "execution_id": execution_id
            }

        reconciled_files = [file_name for file_name, status in files if status == "RECONCILED"]

        backup_dir = os.getenv("BACKUP_PATH", "/home/etl/visitas/bckp")

        os.makedirs(backup_dir, exist_ok=True)

        zip_path = os.path.join(backup_dir, f"visitas_{execution_id}.zip")

        # CREAR ZIP
        if reconciled_files:

            with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zip_file:

                for file_name in reconciled_files:
                    zip_file.write(os.path.join(bronze_path, file_name), arcname=file_name)

            # VALIDAR ZIP
            with zipfile.ZipFile(zip_path, "r") as zip_file:
                if zip_file.testzip() is not None:
                    raise RuntimeError("ZIP corrupto")

            # RECONCILED -> BACKED_UP
            cursor.execute("""
                UPDATE control_carga_archivos
                SET status = 'BACKED_UP',
                    backup_path = %s,
                    backed_up_at = NOW()
                WHERE execution_id = %s
                  AND status = 'RECONCILED'
            """, (zip_path, execution_id))

            connection.commit()

            logging.info("Backup creado y validado: %s", zip_path)

        # OBTENER ARCHIVOS BACKED_UP
        cursor.execute("""
            SELECT file_name
            FROM control_carga_archivos
            WHERE execution_id = %s
              AND status = 'BACKED_UP'
        """, (execution_id,))

        backed_up_files = [row[0] for row in cursor.fetchall()]

        # RUTA LOCAL DE ARCHIVOS FUENTE
        local_datatest_path = os.getenv("LOCAL_DATATEST_PATH", "/opt/airflow/datatest")

        # BORRAR LOCAL Y MARCAR SUCCESS
        for file_name in backed_up_files:

            try:
                os.remove(os.path.join(local_datatest_path, file_name))
            except FileNotFoundError:
                logging.warning("Archivo ya eliminado de la ruta local test: %s", file_name)

            cursor.execute("""
                UPDATE control_carga_archivos
                SET status = 'SUCCESS',
                    deleted_from_source_at = NOW()
                WHERE execution_id = %s
                  AND file_name = %s
                  AND status = 'BACKED_UP'
            """, (execution_id, file_name))

            connection.commit()

        logging.info(
            "Backup y cleanup exitoso execution_id=%s",
            execution_id
        )

        return {
            "status": "SUCCESS",
            "execution_id": execution_id,
            "backup_path": zip_path
        }

    except Exception as error:

        if connection is not None:
            connection.rollback()

        logging.exception("Error en backup_and_cleanup: %s",error)

        raise

    finally:

        if connection is not None:
            connection.close()
