CREATE DATABASE IF NOT EXISTS vinkos;
USE vinkos;

-- CONTROL GENERAL DEL ETL
CREATE TABLE IF NOT EXISTS control_etl (
    execution_id VARCHAR(255) PRIMARY KEY,
    dag_id VARCHAR(150) NOT NULL,
    execution_date DATETIME NULL,
    start_time DATETIME NOT NULL,
    end_time DATETIME NULL,
    status VARCHAR(30) NOT NULL,

    files_found BIGINT DEFAULT 0,
    files_processed BIGINT DEFAULT 0,

    records_read BIGINT DEFAULT 0,
    records_valid BIGINT DEFAULT 0,
    records_error BIGINT DEFAULT 0,

    failed_task VARCHAR(150) NULL,
    error_message TEXT NULL,

    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
);


-- CONTROL DE ARCHIVOS
CREATE TABLE IF NOT EXISTS control_carga_archivos (
    file_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    execution_id VARCHAR(250) NOT NULL,

    file_name VARCHAR(255) NOT NULL,
    checksum CHAR(64)  NULL,
    file_size BIGINT DEFAULT 0,

    remote_modified_at DATETIME NULL,

    records_read BIGINT DEFAULT 0,
    records_valid BIGINT DEFAULT 0,
    records_error BIGINT DEFAULT 0,

    status VARCHAR(30) NOT NULL,

    downloaded_at DATETIME NULL,
    processed_at DATETIME NULL,
    backed_up_at DATETIME NULL,
    deleted_from_source_at DATETIME NULL,

    backup_path VARCHAR(500) NULL,
    error_message TEXT NULL,

    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_control_file_execution
        FOREIGN KEY (execution_id)
        REFERENCES control_etl(execution_id),

    UNIQUE KEY uk_file_checksum (checksum)
);


-- VISITANTES
CREATE TABLE IF NOT EXISTS visitante (
    email VARCHAR(320) PRIMARY KEY,

    fechaPrimeraVisita DATE NOT NULL,
    fechaUltimaVisita DATE NOT NULL,

    visitasTotales BIGINT NOT NULL DEFAULT 0,
    visitasAnioActual BIGINT NOT NULL DEFAULT 0,
    visitasMesActual BIGINT NOT NULL DEFAULT 0
);


-- STAGING VISITANTES
CREATE TABLE IF NOT EXISTS stg_visitante (
    email VARCHAR(320) NOT NULL,

    fechaPrimeraVisita DATE NOT NULL,
    fechaUltimaVisita DATE NOT NULL,

    visitasTotales BIGINT NOT NULL DEFAULT 0,
    visitasAnioActual BIGINT NOT NULL DEFAULT 0,
    visitasMesActual BIGINT NOT NULL DEFAULT 0
);


-- ESTADISTICAS
CREATE TABLE IF NOT EXISTS estadistica (
    estadistica_id BIGINT AUTO_INCREMENT PRIMARY KEY,

    email VARCHAR(320)  NULL,
    jyv VARCHAR(255) NULL,

    badmail VARCHAR(50) NULL,
    baja VARCHAR(50) NULL,

    fecha_envio DATETIME NULL,
    fecha_open DATETIME NULL,

    opens INT NULL DEFAULT 0,
    opens_virales INT NULL DEFAULT 0,

    fecha_click DATETIME NULL,

    clicks INT NULL DEFAULT 0,
    clicks_virales INT NULL DEFAULT 0,

    links TEXT NULL,
    ips TEXT NULL,
    navegadores TEXT NULL,
    plataformas TEXT NULL,
    execution_id VARCHAR(255) NOT NULL

);


-- REGISTROS CON ERROR
CREATE TABLE IF NOT EXISTS errores (
    error_id BIGINT AUTO_INCREMENT PRIMARY KEY,

    execution_id VARCHAR(255) NOT NULL,
    source_file VARCHAR(500) NOT NULL,

    raw_record TEXT NULL,

    error_type VARCHAR(100) NOT NULL,

    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP

);
