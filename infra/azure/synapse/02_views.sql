-- Run against the Synapse serverless endpoint, database "iot".
-- Variables (sqlcmd -v): STORAGE_ACCOUNT, MASTER_KEY_PASSWORD
-- Views read the Delta tables written by Databricks (pay per data scanned).
IF NOT EXISTS (SELECT 1 FROM sys.symmetric_keys WHERE name = '##MS_DatabaseMasterKey##')
    CREATE MASTER KEY ENCRYPTION BY PASSWORD = '$(MASTER_KEY_PASSWORD)';
GO
IF NOT EXISTS (SELECT 1 FROM sys.database_scoped_credentials WHERE name = 'WorkspaceIdentity')
    CREATE DATABASE SCOPED CREDENTIAL WorkspaceIdentity WITH IDENTITY = 'Managed Identity';
GO
IF NOT EXISTS (SELECT 1 FROM sys.external_data_sources WHERE name = 'iot_lake')
    CREATE EXTERNAL DATA SOURCE iot_lake WITH (
        LOCATION = 'https://$(STORAGE_ACCOUNT).dfs.core.windows.net/lake',
        CREDENTIAL = WorkspaceIdentity
    );
GO

CREATE OR ALTER VIEW dbo.gold_windowed_kpis AS
SELECT * FROM OPENROWSET(BULK 'gold/windowed_kpis/', DATA_SOURCE = 'iot_lake', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW dbo.gold_live_window_kpis AS
SELECT * FROM OPENROWSET(BULK 'gold/live_window_kpis/', DATA_SOURCE = 'iot_lake', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW dbo.gold_anomaly_segments AS
SELECT * FROM OPENROWSET(BULK 'gold/anomaly_segments/', DATA_SOURCE = 'iot_lake', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW dbo.gold_replay_metrics AS
SELECT * FROM OPENROWSET(BULK 'gold/replay_metrics/', DATA_SOURCE = 'iot_lake', FORMAT = 'DELTA') AS r;
GO
-- Rows per second and processing lag per minute (operational view).
-- Serverless SQL rejects DATEDIFF_BIG and integer-to-date conversions in
-- distributed mode, so minutes are computed from an explicit datetime2 anchor.
CREATE OR ALTER VIEW dbo.ingest_lag_per_minute AS
SELECT
    replay_id,
    DATEADD(MINUTE, DATEDIFF(MINUTE, CAST('2000-01-01' AS datetime2), processed_at_utc),
            CAST('2000-01-01' AS datetime2)) AS minute_utc,
    COUNT_BIG(*) / 60.0 AS rows_per_second,
    AVG(CAST(DATEDIFF(MILLISECOND, kafka_timestamp, processed_at_utc) AS float)) / 1000.0 AS avg_lag_s,
    MAX(CAST(DATEDIFF(MILLISECOND, kafka_timestamp, processed_at_utc) AS float)) / 1000.0 AS max_lag_s
FROM OPENROWSET(BULK 'silver/sensor_events/', DATA_SOURCE = 'iot_lake', FORMAT = 'DELTA') AS r
GROUP BY replay_id,
    DATEADD(MINUTE, DATEDIFF(MINUTE, CAST('2000-01-01' AS datetime2), processed_at_utc),
            CAST('2000-01-01' AS datetime2));
GO

-- Read-only login used by Superset.
IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = 'superset_reader')
    CREATE USER superset_reader FROM LOGIN superset_reader;
GO
ALTER ROLE db_datareader ADD MEMBER superset_reader;
GRANT REFERENCES ON DATABASE SCOPED CREDENTIAL::WorkspaceIdentity TO superset_reader;
GRANT ADMINISTER DATABASE BULK OPERATIONS TO superset_reader;
GO
