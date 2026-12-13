-- Example schema. Add one column per key used in the "columns" block of mapping.json.
CREATE DATABASE IF NOT EXISTS sanctions_db CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE sanctions_db;

CREATE TABLE IF NOT EXISTS sanctions_records (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    source_key          VARCHAR(100) NOT NULL,
    source_country      VARCHAR(100),
    source_list_row     VARCHAR(20),
    source_filename     VARCHAR(255),
    source_url          TEXT,
    download_timestamp  VARCHAR(30),
    -- mapped fields (example set)
    name                MEDIUMTEXT,
    entity_type         VARCHAR(100),
    program             MEDIUMTEXT,
    aliases             MEDIUMTEXT,
    nationality         MEDIUMTEXT,
    date_of_birth       MEDIUMTEXT,
    reference_id        VARCHAR(255),
    INDEX idx_source_key (source_key),
    INDEX idx_reference_id (reference_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS sanctions_metadata (
    source_row          VARCHAR(20),
    country_or_entity   VARCHAR(100),
    source_url          TEXT,
    home_page           TEXT,
    description         TEXT,
    declared_format     VARCHAR(50),
    detected_format     VARCHAR(100),
    download_timestamp  VARCHAR(30),
    http_etag           VARCHAR(255),
    http_last_modified  VARCHAR(100),
    http_content_type   VARCHAR(255),
    size_bytes          BIGINT,
    sha256              CHAR(64),
    total_rows          BIGINT,
    data_csv_files      MEDIUMTEXT
) ENGINE=InnoDB;
