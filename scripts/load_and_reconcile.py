import json
import logging
import os
import sys

import mysql.connector

from pyspark.sql import SparkSession
from pyspark.sql.functions import  col, lit, min, max,  when, year, month, current_date, count, trim
from pyspark.sql.types import  StructType, StructField, StringType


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



# MAIN: función principal de nuestra aplicación PySpark.
def main():
    spark = None
    connection=None
    try:

        result = json.loads(sys.argv[1])

        manifest_path_silver = result["manifest_path_silver"]

        with open(manifest_path_silver) as f:
            manifest = json.load(f)

        status = manifest["status"]
        execution_id = manifest["execution_id"]
        logging.info("Iniciando load_and_reconcile execution_id=%s",execution_id)

        if status != "VALIDATED":
            print(json.dumps({
                "status": "NO_VALID_FILES",
                "manifest_path_silver": manifest_path_silver
            }))
            logging.warning("No se encontraron archivos procesados")
            return

        valid_path = manifest["silver_valid_path"]
        invalid_path = manifest["silver_invalid_path"]

        # CREAR SPARK SESSION
        spark = create_spark_session()

        estadistica_df = (
            spark.read.parquet(valid_path)
            .select(
                "email",
                "jyv",
                "badmail",
                "baja",
                col("fecha_envio_parsed").alias("fecha_envio"),
                col("fecha_open_parsed").alias("fecha_open"),
                when( col("opens").isNull() | trim(col("opens")).isin("-", ""), lit(0)).when(trim(col("opens")).rlike(r"^[0-9]+$"),col("opens").cast("int")).otherwise(lit(None)).alias("opens"),
                when(col("opens virales").isNull() | trim(col("opens virales")).isin("-", ""), lit(0)).when(trim(col("opens virales")).rlike(r"^[0-9]+$"),col("opens virales").cast("int")).otherwise(lit(None)).alias("opens_virales"),
                col("fecha_click_parsed").alias("fecha_click"),
                when(col("clicks").isNull() | trim(col("clicks")).isin("-", ""),lit(0)).when(trim(col("clicks")).rlike(r"^[0-9]+$"),col("clicks").cast("int")).otherwise(lit(None)).alias("clicks"),
                when(col("clicks virales").isNull() | trim(col("clicks virales")).isin("-", ""), lit(0)).when(trim(col("clicks virales")).rlike(r"^[0-9]+$"),col("clicks virales").cast("int")).otherwise(lit(None)).alias("clicks_virales"),
                "links",
                "ips",
                "navegadores",
                "plataformas",
                "execution_id"
            ))

        errores_df = (
            spark.read.parquet(invalid_path)
            .select(
                "execution_id",
                "source_file",
                "raw_record",
                "error_type"
            ))

        visitante_df = estadistica_df.groupBy("email").agg(
            min("fecha_envio").alias("fechaPrimeraVisita"),
            max("fecha_envio").alias("fechaUltimaVisita"),
            count("*").alias("visitasTotales"),
            count(when(year("fecha_envio") == year(current_date()),1)).alias("visitasAnioActual"), # ***
            count(when((year("fecha_envio") == year(current_date())) & (month("fecha_envio") == month(current_date())),1)).alias("visitasMesActual")) # ***

        # CONEXIÓN a MYSQL
        connection = mysql.connector.connect(
            host=os.getenv("MYSQL_HOST"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.getenv("MYSQL_DATABASE"),
            user=os.getenv("MYSQL_USER"),
            password=os.getenv("MYSQL_PASSWORD"))

        cursor = connection.cursor()

        # PROTEGER TABLA DE VISITANTES PARA SER IMPODENTE ANTE POSIBLE RETRIE Y FALLO DESPUES DE RECONCILIAICON
        cursor.execute("""
            SELECT COUNT(*)
            FROM control_carga_archivos
            WHERE execution_id = %s
            AND status IN ('RECONCILED', 'BACKED_UP', 'SUCCESS')
        """, (execution_id,))

        if cursor.fetchone()[0] > 0:
            logging.info("Execution ya reconciliado: %s", execution_id)

            print(json.dumps({
                "status": "RECONCILED",
                "manifest_path_silver": manifest_path_silver
            }))

            return


        # LIMPIAR POSIBLES DATOS DE UN RETRY ANTERIOR
        cursor.execute("DELETE FROM estadistica WHERE execution_id = %s", (execution_id,))

        cursor.execute("DELETE FROM errores WHERE execution_id = %s", (execution_id,))

        connection.commit()

        records_valid = estadistica_df.count()
        records_error = errores_df.count()
        distinct_emails = visitante_df.count()

        MYSQL_HOST = os.getenv("MYSQL_HOST")
        MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
        MYSQL_DATABASE = os.getenv("MYSQL_DATABASE")
        MYSQL_USER = os.getenv("MYSQL_USER")
        MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")

        MYSQL_URL = (f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}")

        # CARGAR a tabla ESTADISTICA en mysql
        estadistica_df.write \
            .format("jdbc") \
            .option("url", MYSQL_URL) \
            .option("dbtable", "estadistica") \
            .option("user", MYSQL_USER) \
            .option("password", MYSQL_PASSWORD) \
            .mode("append") \
            .save()


        # CARGAR a tabla ERRORES en mysql
        errores_df.write \
            .format("jdbc") \
            .option("url", MYSQL_URL) \
            .option("dbtable", "errores") \
            .option("user", MYSQL_USER) \
            .option("password", MYSQL_PASSWORD) \
            .mode("append") \
            .save()

        # 6. CARGAR STAGING VISITANTE
        cursor.execute("TRUNCATE TABLE stg_visitante")
        connection.commit()

        visitante_df.write \
            .format("jdbc") \
            .option("url", MYSQL_URL) \
            .option("dbtable", "stg_visitante") \
            .option("user", MYSQL_USER) \
            .option("password", MYSQL_PASSWORD) \
            .mode("append") \
            .save() # BLOQUEANTE

        # FILAS CARGADAS EN ESTADISTICA PARA ESTE BATCH
        cursor.execute("""
            SELECT COUNT(*)
            FROM estadistica
            WHERE execution_id = %s
        """, (execution_id,))

        estadistica_loaded = cursor.fetchone()[0]


        # FILAS CARGADAS EN ERRORES PARA ESTE BATCH
        cursor.execute("""
            SELECT COUNT(*)
            FROM errores
            WHERE execution_id = %s
        """, (execution_id,))

        errores_loaded = cursor.fetchone()[0]


        # FILAS PREPARADAS EN STAGING VISITANTE
        cursor.execute("""
            SELECT COUNT(*)
            FROM stg_visitante
        """)

        visitantes_staging = cursor.fetchone()[0]

        logging.info( "Reconciliacion: valid=%s/%s errors=%s/%s visitantes=%s/%s", records_valid, estadistica_loaded, records_error, errores_loaded, distinct_emails, visitantes_staging)

        # RESULTADOS DE RECONCILIACION
        reconciled = ( records_valid == estadistica_loaded and records_error == errores_loaded and distinct_emails == visitantes_staging )

        # 2. SI las 3 cargas CUADRAN
        if reconciled:

            cursor.execute("""
                INSERT INTO visitante (
                    email,
                    fechaPrimeraVisita,
                    fechaUltimaVisita,
                    visitasTotales,
                    visitasAnioActual,
                    visitasMesActual
                )
                SELECT
                    email,
                    fechaPrimeraVisita,
                    fechaUltimaVisita,
                    visitasTotales,
                    visitasAnioActual,
                    visitasMesActual
                FROM stg_visitante

                ON DUPLICATE KEY UPDATE
                    fechaUltimaVisita = GREATEST(
                        visitante.fechaUltimaVisita,
                        stg_visitante.fechaUltimaVisita),
                    visitasTotales = visitante.visitasTotales + stg_visitante.visitasTotales,
                    visitasAnioActual = visitante.visitasAnioActual + stg_visitante.visitasAnioActual,
                    visitasMesActual = visitante.visitasMesActual + stg_visitante.visitasMesActual
            """)


            # escribir en tabla control archivos 
            cursor.execute("""
                UPDATE control_carga_archivos
                SET status = 'RECONCILED'
                WHERE execution_id = %s
                AND status IN ('PROCESSED', 'RECONCILIATION_ERROR')
            """, (execution_id,))

            connection.commit()

            logging.info("Reconciliacion exitosa execution_id=%s", execution_id)

            print(json.dumps({
                "status": "RECONCILED",
                "manifest_path_silver": manifest_path_silver
            }))

            return

        #  SI ALGUNA RECONCILIACION FALLA
        else:

            cursor.execute("""
                DELETE FROM estadistica
                WHERE execution_id = %s
            """, (execution_id,))

            cursor.execute("""
                DELETE FROM errores
                WHERE execution_id = %s
            """, (execution_id,))

            cursor.execute("TRUNCATE TABLE stg_visitante")

            cursor.execute("""
                UPDATE control_carga_archivos
                SET status = 'RECONCILIATION_ERROR'
                WHERE execution_id = %s
                AND status = 'PROCESSED'
            """, (execution_id,))

            connection.commit()
            logging.error("Reconciliacion fallida execution_id=%s", execution_id)
            raise RuntimeError("Error de reconciliacion") # ------ diferencias entre valuerror y rutimeerror


    except Exception as error:
        # Captura errores técnicos.
        if connection is not None:
            connection.rollback()

        # Registra mensaje + traceback.
        logging.exception("Error en load_and_reconcile: %s", error)
        raise

    finally:
        if spark is not None:
            spark.stop()

        if connection is not None:
            connection.close()


# EJECUTAR
if __name__ == "__main__":
    main()
