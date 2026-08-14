# VinkOS ETL Pipeline

ETL batch para obtener archivos de visitas desde SFTP, validarlos, transformarlos con Python/PySpark y cargarlos en MySQL. El diseño prioriza trazabilidad, idempotencia y recuperación ante fallos sin agregar infraestructura innecesaria.

## 1. Arquitectura y herramientas

```text
SFTP -> Bronze / Raw -> PySpark -> Silver / Parquet -> Reconciliación -> MySQL
```

Cada ejecución se identifica con `execution_id`. Cada archivo se identifica por su contenido mediante SHA-256 y mantiene metadata en `manifest.json` y en tablas de control de MySQL.

| Herramienta | Uso |
|---|---|
| Airflow | Orquestación, branches, retries, callbacks y dependencias |
| Python | SFTP, archivos, checksum, JSON y lógica de control |
| PySpark | Validación, transformación, agregaciones y métricas |
| MySQL | Warehouse y metadata del ETL |
| PostgreSQL | Metadata interna de Airflow |
| Paramiko | Comunicación SFTP |
| Parquet | Persistencia de Silver |
| Docker Compose | Ejecución reproducible de la infraestructura |

Python se usa para operaciones de control pequeñas. PySpark se usa cuando el procesamiento ocurre a nivel de registros y puede escalar a procesamiento distribuido.

Las versiones exactas deben mantenerse sincronizadas con `Dockerfile`, `docker-compose.yml` y `requirements.txt`.

## 2. Estructura principal

```text
proyecto_vinkos/
├── dags/            # DAG real y DAG de prueba
├── scripts/         # Python / PySpark
├── data/
│   ├── bronze/      # Archivos originales
│   └── silver/      # valid/ e invalid/ en Parquet
├── datatest/        # Datos para simulación del ETL
├── tmp/             # Temporales
├── backup/          # Respaldos
├── logs/            # Logs de Airflow
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── .env
```

Bronze y Silver se separan por batch:

```text
process_date=YYYY-MM-DD/execution_id=<run_id>/
```

Esto evita mezclar ejecuciones y facilita auditoría y reprocesamiento.

## 3. Dos DAGs / ETLs

### DAG real

Trabaja contra el servidor SFTP definido en `.env`.

```text
SFTP real
 -> descarga
 -> Bronze
 -> validación / transformación
 -> Silver
 -> carga y reconciliación
 -> MySQL
 -> backup / cierre
```

### DAG de prueba

Utiliza `LOCAL_DATATEST_PATH` y simula el comportamiento de las rutas remotas, incluyendo lectura, procesamiento y borrado/movimiento de archivos de prueba.

Sirve para validar branches, retries, estados e idempotencia sin modificar el servidor SFTP real.

## 4. Flujo principal

```text
start_execution
      |
discover_and_download_files
      |
      +-- NO_FILES / NO_NEW_FILES -> fin controlado
      |
      `-- FILES_READY
              |
      validate_and_transform
              |
              +-- sin archivos válidos -> fin controlado
              |
              `-- VALIDATED
                      |
              load_and_reconcile
                      |
                      +-- error -> retry / fallo
                      `-- RECONCILED -> backup / cierre
```

### `start_execution`

Crea el `execution_id` que relaciona archivos, métricas, errores y registros del mismo batch.

### `discover_and_download_files`

1. Lista y filtra `report_<numero>.txt`.
2. Descarga temporalmente como `.part`.
3. Compara tamaño remoto y local.
4. Calcula SHA-256.
5. Consulta si el contenido ya existe.
6. Guarda el original en Bronze.
7. Actualiza `control_carga_archivos`.
8. Crea `manifest.json`.

### `validate_and_transform`

PySpark valida layout, schema, emails y fechas; agrega `source_file`; separa registros válidos e inválidos; genera `error_type` y `raw_record`; calcula métricas y escribe:

```text
silver/
├── valid/
├── invalid/
└── manifest.json
```

### `load_and_reconcile`

Lee Silver y genera:

- `estadistica_df`: datos válidos;
- `errores_df`: registros rechazados;
- `visitante_df`: agregado por email.

La tabla final `visitante` solo se modifica si la reconciliación es correcta.

## 5. Bronze, Silver y `manifest.json`

**Bronze / Raw** conserva el archivo original. Su manifest contiene información como:

```text
execution_id
process_date
status
file_name
checksum
file_size
bronze_file_path
```

**Silver** almacena Parquet y amplía el manifest con:

```text
valid_layout_files
invalid_layout_files
records_read
records_valid
records_error
silver_valid_path
silver_invalid_path
status = VALIDATED
```

El manifest funciona como contrato entre tasks y evita transportar datasets completos mediante XCom. MySQL conserva además el estado permanente del ETL.

## 6. Tablas MySQL

| Tabla | Función |
|---|---|
| `control_etl` | Estado y métricas generales por `execution_id` |
| `control_carga_archivos` | Checksum, estado y métricas por archivo |
| `estadistica` | Registros válidos transformados |
| `errores` | Registros rechazados y causa |
| `stg_visitante` | Staging temporal para reconciliación |
| `visitante` | Información consolidada por email |

`stg_visitante` protege la tabla final: primero se carga staging, después se validan cantidades y solo entonces se consolida `visitante`.

## 7. Estados de archivo y reprocesamiento

| Estado | Significado | ¿Reprocesar? |
|---|---|---|
| `DOWNLOAD_ERROR` | Descarga incompleta o fallida | Sí |
| `BRONZE_STORED` | Archivo guardado en Bronze | Sí |
| `LAYOUT_ERROR` | Estructura inválida | No con el mismo checksum |
| `PROCESSED` | Transformación terminada | Sí si el flujo falló después |
| `RECONCILIATION_ERROR` | La carga no cuadró | Sí |
| `RECONCILED` | Carga reconciliada | No |
| `BACKED_UP` | Archivo respaldado | No |
| `SUCCESS` | Flujo terminado | No |

Estados recuperables:

```text
DOWNLOAD_ERROR, BRONZE_STORED, PROCESSED, RECONCILIATION_ERROR
```

Estados finales:

```text
RECONCILED, BACKED_UP, SUCCESS
```

`LAYOUT_ERROR` no se vuelve a intentar si llega exactamente el mismo contenido. Si el archivo se corrige, cambia su checksum y puede entrar como un archivo nuevo.

## 8. Idempotencia

La protección se aplica en varios niveles:

- `max_active_runs` limita ejecuciones simultáneas.
- Airflow usa `retries` para fallos temporales.
- `on_failure_callback` registra fallos en las tablas de control.
- `execution_id` identifica cada batch.
- Antes de repetir cargas se limpian restos del mismo `execution_id`.
- `visitante` no se modifica otra vez si la ejecución ya está en `RECONCILED`, `BACKED_UP` o `SUCCESS`.
- Los archivos se deduplican mediante SHA-256.

### ¿Por qué checksum y no solo nombre?

El nombre no identifica el contenido:

```text
report_7.txt -> contenido A
report_7.txt -> contenido B
```

También puede existir el mismo contenido con nombres diferentes.

SHA-256 permite responder si **ese contenido exacto ya fue procesado**, por lo que es una llave más segura para idempotencia que `file_name`.

## 9. Reconciliación

Antes de consolidar `visitante` se compara:

```text
records_valid   == filas en estadistica
records_error   == filas en errores
distinct_emails == filas en stg_visitante
```

Si todo coincide, se consolida `visitante`.

Si falla:

```text
DELETE estadistica WHERE execution_id = ...
DELETE errores WHERE execution_id = ...
TRUNCATE stg_visitante
status -> RECONCILIATION_ERROR
raise RuntimeError
```

Airflow recibe el fallo y puede ejecutar el retry sin considerar válida una carga parcial.

## 10. Variables de entorno

La configuración se concentra en `.env`. El archivo real contiene credenciales y **no debe versionarse**; para Git conviene usar `.env.example`.

```env
# Airflow
AIRFLOW_UID=50000
AIRFLOW_ADMIN_USER=<user>
AIRFLOW_ADMIN_PASSWORD=<password>
AIRFLOW_ADMIN_EMAIL=<email>
AIRFLOW_SECRET_KEY=<secret>

# PostgreSQL de Airflow
POSTGRES_USER=<user>
POSTGRES_PASSWORD=<password>
POSTGRES_DB=airflow

# MySQL
MYSQL_DATABASE=vinkos
MYSQL_USER=<user>
MYSQL_PASSWORD=<password>
MYSQL_ROOT_PASSWORD=<password>
MYSQL_HOST=mysql
MYSQL_PORT=3306

# SFTP real
SFTP_HOST=<host>
SFTP_PORT=22
SFTP_USER=<user>
SFTP_PASSWORD=<password>
SFTP_REMOTE_PATH=/home/vinkOS/archivosVisitas

# ETL
LOCAL_DATA_PATH=/opt/airflow/data
BACKUP_PATH=/ruta/backup

# DAG / ETL de prueba
LOCAL_DATATEST_PATH=/opt/airflow/datatest
```

Funciones principales:

- `AIRFLOW_*`: ejecución y usuario administrador de Airflow.
- `POSTGRES_*`: base interna de Airflow.
- `MYSQL_*`: conexión al warehouse MySQL.
- `SFTP_*`: conexión y ruta del servidor real.
- `LOCAL_DATA_PATH`: raíz de Bronze y Silver.
- `BACKUP_PATH`: destino de respaldos.
- `LOCAL_DATATEST_PATH`: filesystem utilizado por el DAG de prueba.

## 11. Primera ejecución

Desde la raíz:

```bash
sudo chown -R 50000:0 logs
sudo chmod -R 775 logs

sudo chown -R 50000:0 ./data ./datatest ./tmp ./backup
sudo chmod -R 775 ./data ./datatest ./tmp ./backup

docker compose up -d --build
```
# 11.1. Ejecutar DAG DE PRUEBA Y VER SU ESTADO
```bash
docker compose exec airflow-scheduler airflow dags trigger vinkos_visitas_etl_dev_test

docker compose exec airflow-scheduler airflow dags list-runs -d vinkos_visitas_etl_dev_test
```
# 11.2. Ejecutar DAG DE DESARROLLO Y VER SU ESTADO
```bash
docker compose exec airflow-scheduler airflow dags trigger vinkos_visitas_etl_dev

docker compose exec airflow-scheduler airflow dags list-runs -d vinkos_visitas_etl_dev
```

`chown` alinea los directorios con el UID de Airflow dentro del contenedor. `chmod 775` permite escribir logs, manifests, datos y backups sin abrir permisos innecesariamente.

`docker compose up -d --build` construye las imágenes y levanta los servicios definidos en Compose.

## 12. Adaptación a Big Data, Hive e Impala

La lógica puede mantenerse porque las transformaciones ya están en PySpark y Silver usa Parquet.

```text
Actual:
SFTP -> disco local -> Spark -> Parquet -> MySQL

Big Data:
SFTP -> HDFS/Object Storage -> Spark Cluster -> Parquet -> Hive/Impala
```

Para escalar:

1. Airflow seguiría orquestando.
2. Spark se ejecutaría en YARN, Kubernetes o un servicio administrado.
3. Bronze y Silver pasarían a HDFS u object storage.
4. Parquet se registraría mediante Hive Metastore.
5. Hive serviría para procesamiento SQL batch e Impala para consultas analíticas.
6. `stg_visitante` debería particionarse por `execution_id` para permitir paralelismo.
7. La reconciliación seguiría comparando conteos antes de publicar datos.
8. `checksum`, `execution_id` y `process_date` seguirían dando trazabilidad.

El cambio principal sería de infraestructura y almacenamiento, no de lógica de negocio.

## 13. Resumen

El ETL se apoya en Airflow para orquestación, Python para control, PySpark para procesamiento y MySQL para almacenamiento y auditoría.

La combinación de `execution_id`, SHA-256, `manifest.json`, estados de archivo, tablas de control y reconciliación permite recuperar fallos y evitar duplicados sin introducir una arquitectura más compleja de la necesaria.
