-- Run against the Synapse serverless endpoint, database "master".
-- Variables (sqlcmd -v): READER_PASSWORD
IF DB_ID('iot') IS NULL
    CREATE DATABASE iot COLLATE Latin1_General_100_BIN2_UTF8;
GO
IF NOT EXISTS (SELECT 1 FROM sys.sql_logins WHERE name = 'superset_reader')
    CREATE LOGIN superset_reader WITH PASSWORD = '$(READER_PASSWORD)';
ELSE
    ALTER LOGIN superset_reader WITH PASSWORD = '$(READER_PASSWORD)';
GO
