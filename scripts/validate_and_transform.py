import json
import logging
import os
import sys

import mysql.connector

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, input_file_name, lit, lower, trim, when, to_timestamp, concat_ws, coalesce, count, sum as spark_sum

from pyspark.sql.types import  StructType, StructField, StringType

logging.basicConfig( level=logging.INFO,format="%(asctime)s - %(levelname)s - %(message)s")

# LAYOUT ESPERADO
EXPECTED_COLUMNS = ["email", "jyv", "badmail", "baja","fecha envio", "fecha open", "opens", "opens virales","fecha click", "clicks", "clicks virales","links", "ips", "navegadores", "plataformas"]

# SCHEMA: Inicialmente todo String para poder validar despues.
SCHEMA = StructType([StructField(column, StringType(), True) for column in EXPECTED_COLUMNS])
 
VALID_SECOND_COLUMN = {"fgh", "jk", "jyv"}



def validate_layout(file_path):

    with open(file_path, "r", encoding="utf-8") as file:
        header = [column.strip().lower() for column in file.readline().split(",")]

    if len(header) != len(EXPECTED_COLUMNS):
        return False

    # La segunda columna puede variar
    if header[1] not in VALID_SECOND_COLUMN:
        return False

    # Comparamos el resto del layout
    header[1] = "jyv"

    return header == EXPECTED_COLUMNS

# FUNCION PARA CREAR SESION DE SPARK Y RETORNAR SparkSession
def create_spark_session():

    spark = (
        SparkSession.builder
        .appName("VinkOSValidateTransform")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    return spark


# ACTUALIZAR CONTROL_ETL
def update_control_etl(connection ,execution_id, records_read, records_valid,records_error):


    cursor = connection.cursor()
    cursor.execute("""
        UPDATE control_etl
        SET
        records_read = %s,
        records_valid = %s,
        records_error = %s
        WHERE execution_id = %s
        """, (records_read, records_valid, records_error, execution_id))

    connection.commit()



def register_layout_error(connection, checksum):

    cursor = connection.cursor()

    cursor.execute("""
        UPDATE control_carga_archivos
        SET status = 'LAYOUT_ERROR',
            error_message = 'Layout inválido',
            processed_at = NOW()
        WHERE checksum = %s
    """, (checksum,))

    connection.commit()

# MAIN: función principal de nuestra aplicación PySpark.
def main():
    spark = None
    connection = None
    try:
        # RECIBIR RUTA DE MANIFEST de archivo Bronze DESDE SPARK_SUBMIT
        manifest_path = sys.argv[1]

        logging.info("Leyendo ruta de manifest: %s", manifest_path)

        # LEER MANIFEST 
        with open( manifest_path, "r", encoding="utf-8") as file:
            manifest = json.load(file) # JSON y lo convierte en diccionario Python.

        execution_id = manifest["execution_id"] 
        files = manifest["files"] # Recupera los archivos Bronze que deberá procesar.
        process_date=manifest["process_date"] 

        # Directorio principal local.
        # Usa /opt/airflow/data si no existe variable.
        local_data_path = os.getenv("LOCAL_DATA_PATH","/opt/airflow/data")

        # Construye la ruta Silver:
        # /opt/airflow/data/silver/process_date=2026-08-08/execution_id=UUID/
        silver_path = os.path.join( local_data_path, "silver", f"process_date={process_date}", f"execution_id={execution_id}" )
        os.makedirs(silver_path, exist_ok=True)
        manifest_path_silver = os.path.join( silver_path, "manifest.json" ) 
        # SI NO HAY ARCHIVOS
        if not files:
            logging.info("No existen archivos para validar.")  # *** punto de control doble validacion

            # SLAIDA DE ULTIMO PRINT PARA QUE AIRFLOW LO CAPUTERE

            result_path = f"/opt/airflow/tmp/validate_result_{execution_id}.json"

            with open(result_path, "w", encoding="utf-8") as file:
                json.dump({"status": "NO_FILES", "manifest_path_silver": ""}, file)
            return 

        # CONEXIÓN a MYSQL
        connection = mysql.connector.connect(
            host=os.getenv("MYSQL_HOST"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.getenv("MYSQL_DATABASE"),
            user=os.getenv("MYSQL_USER"),
            password=os.getenv("MYSQL_PASSWORD"))

        # VALIDAR LAYOUT
        valid_layout_files = []
        invalid_layout_files = []

        valid_layout_files_path =[]
        for file_info in files:

            bronze_file_path = file_info["bronze_file_path"]
            file_name = file_info["file_name"]
            checksum = file_info["checksum"]

            if validate_layout(bronze_file_path):

                valid_layout_files.append(file_name)
                valid_layout_files_path.append(bronze_file_path)

            else:  # *** escribir en punto de control de mis tabla control_carga_archivos
                invalid_layout_files.append(file_name)     

                logging.error("Layout inválido: %s",file_name)
                
                register_layout_error(connection, checksum)

        # Si todos tienen layout incorrecto; no existe nada para procesar.
        if not valid_layout_files:

            logging.warning("Todos los archivos tienen layout inválido.")

            manifest.update({
                "status": "NO_VALID_FILES_LAYOUT",
                "valid_layout_files": [],
                "invalid_layout_files": invalid_layout_files,
                "silver_path":silver_path
            })

            with open(manifest_path_silver, "w", encoding="utf-8") as file:
                json.dump(manifest, file, indent=4)

            cursor = connection.cursor()
            # *** punto de control: actualizacion de mi tabla control_carga_archivos
            cursor.execute("""
                UPDATE control_etl
                SET files_processed = %s
                WHERE execution_id = %s
            """, (len(valid_layout_files) + len(invalid_layout_files), execution_id))

            connection.commit()
            if connection is not None:
                connection.close()

            # SLAIDA DE ULTIMO PRINT PARA QUE AIRFLOW LO CAPUTE COMO STDOUT
            result_path = f"/opt/airflow/tmp/validate_result_{execution_id}.json"

            with open(result_path, "w", encoding="utf-8") as file:
                json.dump({"status": "NO_VALID_FILES_LAYOUT", "manifest_path_silver": manifest_path_silver}, file)
            return 


        #CREAR  SPARK SESSION
        spark = create_spark_session()
        # LEER BRONZE
        df = (spark.read.option("header", "true").schema(SCHEMA).csv(valid_layout_files_path))

        # AGREGAR SOURCE_FILE
        df = df.withColumn("source_file",input_file_name()) # E

        # LIMPIAR EMAIL
        df = df.withColumn("email",lower(trim(col("email"))))


        # VALIDAR EMAIL *** EXPLICAR
        EMAIL_REGEX = (r"^[A-Za-z0-9._%+-]+@"r"[A-Za-z0-9.-]+\.[A-Za-z]{2,}$") 

        df = df.withColumn("email_valid", col("email").rlike(EMAIL_REGEX)) # Explciar rlike: Condicion  email cumple regex


        df = (df
            .withColumn("fecha_envio_parsed", to_timestamp(col("fecha envio"), "dd/MM/yyyy HH:mm"))
            .withColumn("fecha_open_parsed", when(col("fecha open") == "-", None).otherwise(to_timestamp(col("fecha open"), "dd/MM/yyyy HH:mm")))
            .withColumn("fecha_click_parsed", when(col("fecha click") == "-", None).otherwise(to_timestamp(col("fecha click"), "dd/MM/yyyy HH:mm")))
            .withColumn("fecha_envio_valid",col("fecha_envio_parsed").isNotNull())   
            .withColumn("fecha_open_valid", ((col("fecha open") == "-") | col("fecha_open_parsed").isNotNull()))            
            .withColumn("fecha_click_valid",((col("fecha click") == "-") | col ("fecha_click_parsed").isNotNull()))
            .withColumn("execution_id",lit(execution_id))
            )


        # REGISTROS VÁLIDOS
        valid_condition = ( col("email_valid") & col("fecha_envio_valid") & col("fecha_open_valid") & col("fecha_click_valid"))


        # SEPARAR VALIDO  e INVALIDO
        valid_df = df.filter(valid_condition)

        invalid_df = df.filter(~valid_condition)


        # ERROR TYPE
        invalid_df = (
            invalid_df
            .withColumn(
                "error_type",
                when(~col("email_valid"), lit("INVALID_EMAIL"))
                .when(~col("fecha_envio_valid"), lit("INVALID_DATE"))
                .when(~col("fecha_open_valid"), lit("INVALID_DATE"))
                .when(~col("fecha_click_valid"), lit("INVALID_DATE"))
                .otherwise(lit("UNKNOWN_ERROR"))
            )
            .withColumn(
                "raw_record",
                concat_ws(",", *[
                    coalesce(col(c), lit(""))
                    for c in EXPECTED_COLUMNS
                ])
            )
        )

        # MÉTRICAS
        records_read = df.count()
        records_valid = valid_df.count()
        records_error = invalid_df.count()

        file_metrics_df = (
            df.groupBy("source_file")
            .agg(
                count("*").alias("records_read"),
                spark_sum(when(valid_condition, 1).otherwise(0)).alias("records_valid"),
                spark_sum(when(~valid_condition, 1).otherwise(0)).alias("records_error")
            ))

        file_metrics = {}

        for row in file_metrics_df.collect():

            source_file = row["source_file"].replace("file://", "")

            file_metrics[source_file] = {
                "records_read": row["records_read"],
                "records_valid": row["records_valid"],
                "records_error": row["records_error"]
            }

        logging.info("Registros leídos=%s válidos=%s errores=%s", records_read, records_valid, records_error)

        valid_path = os.path.join(silver_path,"valid")

        invalid_path = os.path.join(silver_path,"invalid")


        # ESCRIBIR SILVER
        valid_df.write.mode("overwrite").parquet(valid_path)
        invalid_df.write.mode("overwrite").parquet(invalid_path)


        # *** punto de control: actualizacion de mi tabla control_carga_archivos y CONTROL_ETL
        # ACTUALIZAR TABLA CONTROL_ETL
        cursor = connection.cursor()
        cursor.execute("""
            UPDATE control_etl
            SET
            records_read = %s,
            records_valid = %s,
            records_error = %s,
            files_processed = %s
            WHERE execution_id = %s
            """, (records_read, records_valid, records_error, (len(valid_layout_files)+len(invalid_layout_files)), execution_id))

        connection.commit()

        # ACTUALIZAR TABLA : solo los que quedaron en valid_layout_files
        for file_info in files:

            if file_info["file_name"] in valid_layout_files:

                source_file = file_info["bronze_file_path"]

                metrics = file_metrics[source_file]

                cursor.execute("""
                    UPDATE control_carga_archivos
                    SET status = 'PROCESSED',
                        processed_at = NOW(),
                        records_read = %s,
                        records_valid = %s,
                        records_error = %s
                    WHERE checksum = %s
                """, (
                    metrics["records_read"],
                    metrics["records_valid"],
                    metrics["records_error"],
                    file_info["checksum"]
                ))

        connection.commit()
    
        # ACTUALIZAR MANIFEST
        manifest.update({
                "status": "VALIDATED",
                "valid_layout_files": valid_layout_files,
                "invalid_layout_files": invalid_layout_files,
                "silver_path":silver_path,
                "records_read":records_read,
                "records_valid":records_valid,
                "records_error":records_error,
                "silver_valid_path":valid_path,
                "silver_invalid_path":invalid_path
            })        


        logging.info("Actualizacion de manifest : %s", manifest)

        # GUARDAR MANIFEST EN CAPA SILVER
        with open(manifest_path_silver,"w",encoding="utf-8") as file:
            json.dump(manifest, file, indent=4 )# EXPLICAR)

        logging.info("Validación finalizada correctamente escritura de manifest en ruta : %s", manifest_path_silver )

        # Último paso: publicar la ruta y el status
        # SLAIDA DE ULTIMO PRINT PARA QUE AIRFLOW LO CAPUTE COMO STDOUT

        # SLAIDA DE ULTIMO PRINT PARA QUE AIRFLOW LO CAPUTE COMO STDOUT
        result_path = f"/opt/airflow/tmp/validate_result_{execution_id}.json"

        with open(result_path, "w", encoding="utf-8") as file:
            json.dump({"status": "VALIDATED", "manifest_path_silver": manifest_path_silver}, file)
        return 


    except Exception as error:
        # Captura errores técnicos.
        if connection is not None:
            connection.rollback()

        # Registra mensaje + traceback.
        logging.exception("Error en validate_and_transform: %s", error)
        raise

    finally:
        if spark is not None:
            spark.stop()

        if connection is not None:
            connection.close()



# EJECUTAR
if __name__ == "__main__":
    main()
