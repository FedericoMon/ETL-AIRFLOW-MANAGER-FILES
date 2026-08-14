import hashlib
# Permite calcular el hash SHA-256 de cada archivo.

import logging
import os
import re


import shutil
# Permite copiar archivos entre diferentes rutas, por ejemplo de landing a bronze.

from datetime import datetime
import mysql.connector

import json

# Permite acceder al contexto actual de Airflow:
# task, dag, XCom, logical_date, etc.
from airflow.operators.python import get_current_context


# CONFIGURACIÓN DE LOGS
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


# PATRÓN DE ARCHIVOS VÁLIDOS
FILE_PATTERN = re.compile(r"^report_[0-9]+\.txt$")
# Solo acepta:
# report_1.txt
# report_20.txt
# report_9.txt
#
# No acepta:
# report_final.txt
# visitas_1.txt

# FUNCIÓN PARA CALCULAR SHA-256
def calculate_sha256(file_path):
    # Recibe la ruta del archivo.

    sha256 = hashlib.sha256()
    # Crea el objeto que calculará el hash.

    with open(file_path, "rb") as file:
        # Abre el archivo en modo binario.

        for chunk in iter(
            lambda: file.read(1024 * 1024),
            b""
        ):
            # Lee el archivo en bloques de 1 MB.
            # Evita cargar todo el archivo a memoria.

            sha256.update(chunk)
            # Agrega cada bloque al cálculo del hash.

    return sha256.hexdigest()
    # Devuelve el SHA-256 como texto hexadecimal.



def discover_and_download_files():
    connection = None

    try:
        context = get_current_context()
        ti = context["ti"]
        execution_id = ti.xcom_pull(task_ids="start_execution")

        logging.info("Iniciando búsqueda de archivos. execution_id=%s", execution_id)

        # RUTA LOCAL DE DATOS DE PRUEBA
        local_datatest_path = os.getenv("LOCAL_DATATEST_PATH", "/opt/airflow/datatest")
        local_data_path = os.getenv("LOCAL_DATA_PATH", "/opt/airflow/data")

        process_date = context["logical_date"].strftime("%Y-%m-%d")
        bronze_path = os.path.join(local_data_path, "bronze", f"process_date={process_date}", f"execution_id={execution_id}")
        os.makedirs(bronze_path, exist_ok=True)

        # CONEXIÓN MYSQL
        connection = mysql.connector.connect(
            host=os.getenv("MYSQL_HOST"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.getenv("MYSQL_DATABASE"),
            user=os.getenv("MYSQL_USER"),
            password=os.getenv("MYSQL_PASSWORD"),
        )

        cursor = connection.cursor(dictionary=True)

        # LISTAR ARCHIVOS LOCALES
        local_files = os.listdir(local_datatest_path)
        valid_files = [file_name for file_name in local_files if FILE_PATTERN.match(file_name)]

        logging.info("Archivos válidos encontrados: %s", len(valid_files))

        cursor.execute("""
            UPDATE control_etl
            SET files_found = %s
            WHERE execution_id = %s
        """, (len(valid_files), execution_id))
        connection.commit()

        if not valid_files:
            manifest_path = os.path.join(bronze_path, "manifest.json")

            cursor.execute("""
                UPDATE control_etl
                SET error_message = 'NO_FILES'
                WHERE execution_id = %s
            """, (execution_id,))
            connection.commit()

            manifest = {
                "execution_id": execution_id,
                "process_date": process_date,
                "status": "NO_FILES",
                "files": [],
                "manifest_path": manifest_path,
                "bronze_path": bronze_path
            }

            with open(manifest_path, "w", encoding="utf-8") as manifest_file:
                json.dump(manifest, manifest_file, indent=4)

            logging.info("No se encontraron archivos para procesar.")

            return {
                "status": "NO_FILES",
                "manifest_path": manifest_path
            }

        files_to_process = []

        for file_name in valid_files:
            # RUTA DEL ARCHIVO LOCAL DE PRUEBA
            source_file = os.path.join(local_datatest_path, file_name)

            tmp_file = os.path.join(bronze_path, f"{file_name}.part")
            bronze_file_path = os.path.join(bronze_path, file_name)

            # OBTENER TAMAÑO DEL ARCHIVO ORIGINAL
            source_size = os.path.getsize(source_file)

            # COPIAR TEMPORALMENTE A BRONZE
            shutil.copy2(source_file, tmp_file)

            local_size = os.path.getsize(tmp_file)

            if source_size != local_size:
                cursor.execute("""
                    INSERT INTO control_carga_archivos (
                        execution_id,
                        file_name,
                        checksum,
                        file_size,
                        status,
                        error_message
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, (execution_id, file_name, None, source_size, "DOWNLOAD_ERROR", "ERROR AL COPIAR"))

                connection.commit()

                if os.path.exists(tmp_file):
                    os.remove(tmp_file)

                logging.error("Archivo incompleto: %s", file_name)
                continue

            checksum = calculate_sha256(tmp_file)

            cursor.execute("""
                SELECT status
                FROM control_carga_archivos
                WHERE checksum = %s
            """, (checksum,))

            existing_file = cursor.fetchone()

            if existing_file:
                status = existing_file["status"]

                if status in ("SUCCESS", "RECONCILED", "BACKED_UP"):
                    os.remove(tmp_file)
                    continue

                if status == "LAYOUT_ERROR":
                    os.remove(tmp_file)
                    continue

                if status in ("BRONZE_STORED", "PROCESSED", "RECONCILIATION_ERROR"):
                    logging.info("Archivo será reprocesado: %s - status=%s", file_name, status)

                    cursor.execute("""
                        UPDATE control_carga_archivos
                        SET execution_id = %s,
                            status = 'BRONZE_STORED',
                            downloaded_at = NOW(),
                            error_message = NULL
                        WHERE checksum = %s
                    """, (execution_id, checksum))

                    connection.commit()

                else:
                    raise RuntimeError(f"Estado de archivo no reconocido: {status}")

            os.replace(tmp_file, bronze_file_path)

            if existing_file is None:
                cursor.execute("""
                    INSERT INTO control_carga_archivos (
                        execution_id,
                        file_name,
                        checksum,
                        file_size,
                        status,
                        downloaded_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, (execution_id, file_name, checksum, source_size, "BRONZE_STORED", datetime.now()))

                connection.commit()

            files_to_process.append({
                "file_name": file_name,
                "checksum": checksum,
                "file_size": source_size,
                "bronze_file_path": bronze_file_path
            })

            logging.info("Archivo almacenado en Bronze: %s", file_name)

        status = "FILES_READY" if files_to_process else "NO_NEW_FILES"
        manifest_path = os.path.join(bronze_path, "manifest.json")

        manifest = {
            "execution_id": execution_id,
            "process_date": process_date,
            "status": status,
            "files": files_to_process,
            "manifest_path": manifest_path,
            "bronze_path": bronze_path
        }

        with open(manifest_path, "w", encoding="utf-8") as manifest_file:
            json.dump(manifest, manifest_file, indent=4)

        logging.info("Manifest creado y guardado en: %s", manifest_path)

        return {
            "status": status,
            "manifest_path": manifest_path
        }

    except Exception as error:
        if connection is not None:
            connection.rollback()

        logging.exception("Error en discover_and_download_files: %s", error)
        raise

    finally:
        if connection is not None:
            connection.close()
