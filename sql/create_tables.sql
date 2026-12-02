-- Target tables for the JDBC sink connectors, one per topic.
-- record_key is the Kafka record key (key columns joined with "|"); the sink upserts on it.
-- Columns c1..c6 match the default INCREMENTAL_COLUMNS; rename them here if you rename them there.
-- Values stay text, as in the topic, so leading zeros and decimals survive unchanged.
IF DB_ID('incrementals') IS NULL CREATE DATABASE incrementals;
GO
USE incrementals;
GO
IF OBJECT_ID('dbo.key_incrementals') IS NULL
CREATE TABLE dbo.key_incrementals (
    record_key  NVARCHAR(200) NOT NULL PRIMARY KEY,
    c1          NVARCHAR(100) NOT NULL,
    c2          NVARCHAR(100) NOT NULL,
    c3          NVARCHAR(100) NOT NULL,
    c4          NVARCHAR(100) NOT NULL,
    c5          NVARCHAR(100) NOT NULL,
    c6          NVARCHAR(100) NOT NULL,
    source      NVARCHAR(50)  NOT NULL,
    source_file NVARCHAR(255) NOT NULL,
    line_no     INT           NOT NULL
);
GO
IF OBJECT_ID('dbo.cankey_incrementals') IS NULL
CREATE TABLE dbo.cankey_incrementals (
    record_key  NVARCHAR(200) NOT NULL PRIMARY KEY,
    c1          NVARCHAR(100) NOT NULL,
    c2          NVARCHAR(100) NOT NULL,
    c3          NVARCHAR(100) NOT NULL,
    c4          NVARCHAR(100) NOT NULL,
    c5          NVARCHAR(100) NOT NULL,
    c6          NVARCHAR(100) NOT NULL,
    source      NVARCHAR(50)  NOT NULL,
    source_file NVARCHAR(255) NOT NULL,
    line_no     INT           NOT NULL
);
GO
