import hashlib
# Permite calcular el hash SHA-256 de cada archivo.

import logging
import os
import re


import shutil
# Permite copiar archivos, entre diferentes rutas

from datetime import datetime
import mysql.connector


# Permite conectarnos al servidor remoto mediante SSH/SFTP.
import paramiko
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


# TASK 2
def discover_and_download_files():
    # Esta función será ejecutada por PythonOperator.

    # Variable para conexión MySQL.
    connection = None

    # Transport manejará directamente la conexión SFTP. 
    transport = None 
    sftp = None

    try:


        context = get_current_context()
        # Obtiene información de la task actual.

        ti = context["ti"]
        # Obtiene la TaskInstance.
        # Se usa principalmente para leer XCom.

        # Recupera el execution_id retornado por Task 1.
        execution_id = ti.xcom_pull(task_ids="start_execution")

        logging.info("Iniciando búsqueda de archivos. execution_id=%s",execution_id)


        # Ruta remota:
        # /home/vinkOS/archivosVisitas
        remote_path = os.getenv("SFTP_REMOTE_PATH")

        # Directorio principal local.
        # Usa /opt/airflow/data si no existe variable.
        local_data_path = os.getenv("LOCAL_DATA_PATH","/opt/airflow/data")


        # Obtiene la fecha lógica de ejecución de Airflow.
        process_date = context["logical_date"].strftime("%Y-%m-%d")

        # Construye la ruta bronze:
        # /opt/airflow/data/bronze/process_date=2026-08-08/execution_id=UUID/
        bronze_path = os.path.join( local_data_path, "bronze", f"process_date={process_date}", f"execution_id={execution_id}" )

        # Crea la partición Bronze si no existe.
        os.makedirs(bronze_path,exist_ok=True)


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
        cursor = connection.cursor(dictionary=True)



        # CONEXIÓN SFTP CON PARAMIKO TRANSPORT

        transport = paramiko.Transport((  os.getenv("SFTP_HOST"),  int( os.getenv( "SFTP_PORT", "22" ))))         
        transport.connect( username=os.getenv("SFTP_USER"), password=os.getenv("SFTP_PASSWORD") ) 
        # Crear cliente SFTP utilizando Transport. 
        sftp = paramiko.SFTPClient.from_transport( transport )



        # LISTAR ARCHIVOS
        remote_files = sftp.listdir(remote_path)

        # Filtra solamente report_<numero>.txt.
        valid_files = [ file_name for file_name in remote_files if FILE_PATTERN.match(file_name)] #****

        # Registra cuántos archivos cumplen el patrón.
        logging.info("Archivos válidos encontrados: %s", len(valid_files))

        # Guarda cuántos archivos válidos encontró esta ejecución en  CONTROL_ETL
        cursor.execute("""
            UPDATE control_etl
            SET files_found = %s
            WHERE execution_id = %s
        """, (len(valid_files),execution_id,))

        # Confirma la actualización en MySQL.
        connection.commit()

        # NO HAY ARCHIVOS SIGUIENDO EL PATRON DE NOMBRE
        if not valid_files:  # *** punto de control

            manifest_path = os.path.join( bronze_path, "manifest.json" )  

            #  ACTUALIZAR TABLA CONTROL_ETL TODOS LOS ARCHIVOS ENCONTRADOS CON NOMBRE INVALIDO
            cursor.execute("""
                UPDATE control_etl
                SET error_message = 'NO_FILES'
                WHERE execution_id = %s
            """, (execution_id,))
            connection.commit()
            # CREAR MANIFEST.JSON 
            manifest = { 
                "execution_id": execution_id, 
                "process_date": process_date, 
                "status": "NO_FILES", 
                "files": [],
                "manifest_path": manifest_path,
                "bronze_path":bronze_path}

            with open( manifest_path, "w", encoding="utf-8" ) as manifest_file: 
                json.dump( manifest, manifest_file, indent=4 ) # *** ident 4

            logging.info( "Manifest creadoy guardado en: %s", manifest_path )
            # Si la lista está vacía...
            logging.info("No se encontraron archivos para procesar.")

            # PythonOperator guarda este return en XCom.
            return {
                "status": "NO_FILES",
                "manifest_path": manifest_path
            }

        # Variable donde guardaremos metadata de archivos nuevos.
        files_to_process = []

        # PROCESAR CADA ARCHIVO: Recorremos cada archivo válido.
        for file_name in valid_files:

            # Ruta completa remota.
            remote_file = (f"{remote_path}/{file_name}")

            # Construye ruta de la Descarga temporal del archivo  dentro  de Bronze. 
            tmp_file = os.path.join( bronze_path, f"{file_name}.part" )

            # Construye Ruta definitiva en del archivo en Bronze. 
            bronze_file_path = os.path.join( bronze_path, file_name )

            # OBTENER TAMAÑO REMOTO:
            # Obtiene metadata del archivo remoto.
            remote_stat = sftp.stat(remote_file)

            # Obtiene tamaño en bytes.
            remote_size = remote_stat.st_size

            # DESCARGAR  en la ruta temporal local
            # SFTP
            # EJ: report_1.txt.part
            sftp.get(remote_file, tmp_file)

            # Tamaño del archivo descargado.
            local_size = os.path.getsize(tmp_file)

            # Compara remoto contra local: Si son distintos, la descarga no se considera válida.
            if remote_size != local_size:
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
                """, (execution_id,file_name, None, remote_size, "DOWNLOAD_ERROR","ERROR AL DESCARGAR"))

                connection.commit()

                if os.path.exists(tmp_file):
                    os.remove(tmp_file)

                logging.error("Archivo incompleto: %s", file_name)
                continue

            # Calcula SHA-256 del archivo.
            checksum = calculate_sha256(tmp_file)

            # CONSULTAR DUPLICADOS: Busca si ese contenido ya existe.
            cursor.execute(
                """
                SELECT status
                FROM control_carga_archivos
                WHERE checksum = %s
                """,
                (checksum,))

            # Obtiene el resultado de la consulta.
            existing_file = cursor.fetchone()

            if existing_file: # *** PUNTO DE CONTROL

                status = existing_file["status"]

                # Ya no debe reprocesar datos
                if status in ("SUCCESS", "RECONCILED", "BACKED_UP"):
                    os.remove(tmp_file)
                    continue

                # Error de calidad: mismo archivo/checksum no cambiará
                if status == "LAYOUT_ERROR":
                    os.remove(tmp_file)
                    continue

                # Puede volver a entrar al procesamiento
                if status in ( "BRONZE_STORED", "PROCESSED", "RECONCILIATION_ERROR"):
                    logging.info("Archivo será reprocesado: %s - status=%s", file_name, status)

                    # Si se reprocesas se debe  actualizae su execution_id para asociarlo al batch actual.
                    cursor.execute("""
                        UPDATE control_carga_archivos
                        SET execution_id = %s,
                            status = 'BRONZE_STORED',
                            downloaded_at = NOW(),
                            error_message = NULL
                        WHERE checksum = %s
                        """, (execution_id,checksum))

                    connection.commit()

                else:
                    raise RuntimeError(f"Estado de archivo no reconocido: {status}")

            # CONFIRMAR ARCHIVO EN BRONZE 
            # La descarga ya terminó y el tamaño es correcto. 
            # report_1.txt.part -> report_1.txt 
            os.replace( tmp_file, bronze_file_path )

            # REGISTRAR ARCHIVO en tabla: Solo inserta si ese checksum no existía  .
            if existing_file is None:

                cursor.execute(
                    """
                    INSERT INTO control_carga_archivos (
                        execution_id,
                        file_name,
                        checksum,
                        file_size,
                        status,
                        downloaded_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,(execution_id, file_name, checksum, remote_size, "BRONZE_STORED", datetime.now()))

                # Confirma el INSERT.
                connection.commit()


            # PREPARAR XCOM PARA SIGUIENTE TASK
            # Agrega metadata del archivo.
            files_to_process.append(
                {
                    "file_name": file_name,
                    "checksum": checksum,
                    "file_size": remote_size,
                    "bronze_file_path": bronze_file_path
                })
            logging.info("Archivo almacenado en Bronze: %s",file_name)


        # RESULTADO FINAL
        # Si hay archivos nuevos: FILES_READY
        # Si todos eran duplicados: NO_NEW_FILES
        status =  "FILES_READY" if files_to_process else "NO_NEW_FILES"


        manifest_path = os.path.join( bronze_path, "manifest.json" )

        # CREAR MANIFEST.JSON 
        manifest = { 
            "execution_id": execution_id, 
            "process_date": process_date, 
            "status": status, 
            "files": files_to_process,
            "manifest_path": manifest_path,
            "bronze_path": bronze_path}

        with open( manifest_path, "w", encoding="utf-8" ) as manifest_file: 
            json.dump( manifest, manifest_file, indent=4 ) # *** ident 4

        logging.info( "Manifest creadoy guardado en: %s", manifest_path )

        # PythonOperator guarda este return en XCom.
        return {
            "status": status,
            "manifest_path": manifest_path
        }

    except Exception as error:
        # Captura errores técnicos.
        if connection is not None:
            connection.rollback()

        # Registra mensaje + traceback.
        logging.exception("Error en discover_and_download_files: %s", error)

        raise

    finally:
        if sftp is not None:
            sftp.close()

        if transport is not None:
            transport.close()

        if connection is not None:
            connection.close()
