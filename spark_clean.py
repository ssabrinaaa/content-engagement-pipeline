from pyspark.sql import SparkSession, functions as F
import duckdb, os, glob, pathlib

RAW      = os.getenv("RAW_ROOT",   "/opt/airflow/data/raw")
PARQ     = os.getenv("PARQ_OUT",   "/opt/airflow/data/silver/cleaned_parquet")
DB       = os.getenv("DUCKDB_PATH","/opt/airflow/data/warehouse.duckdb")
EXPORTS  = os.getenv("EXPORTS_DIR","/opt/airflow/exports")


pathlib.Path(EXPORTS).mkdir(parents=True, exist_ok=True)

spark = (SparkSession.builder
         .appName("clean_to_duckdb")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())

# read newline-delimited json (all files)
df = (spark.read
      .option("recursiveFileLookup", "true")
      .json(RAW))

# basic cleaning / shaping
df = (df
      .withColumn("event_ts", F.to_timestamp("event_ts"))
      .withColumn("event_date", F.to_date("event_ts"))
      .dropna(subset=["event_id","user_id","content_id","action","event_ts"])
      .dropDuplicates(["event_id"])
)

# write partitioned Parquet (silver)
(df.write
    .mode("overwrite")
    .partitionBy("event_date")
    .parquet(PARQ))

spark.stop()
duck_home = os.getenv("DUCKDB_HOME", "/opt/airflow/.duckdb")
pathlib.Path(duck_home).mkdir(parents=True, exist_ok=True)

# materialize to DuckDB (gold)
con = duckdb.connect(DB)
con.execute("CREATE SCHEMA IF NOT EXISTS silver; CREATE SCHEMA IF NOT EXISTS gold;")
con.execute(f"""
  CREATE OR REPLACE TABLE silver.cleaned_engagement AS
  SELECT * FROM parquet_scan('{PARQ}/**/*.parquet');
""")
con.execute("""
  CREATE OR REPLACE TABLE gold.fact_engagement AS
  SELECT event_ts, event_date, user_id, content_id, action
  FROM silver.cleaned_engagement;
""")
con.execute("""
  CREATE OR REPLACE TABLE gold.agg_daily AS
  SELECT event_date, action,
         COUNT(*) AS events,
         COUNT(DISTINCT user_id) AS dau
  FROM gold.fact_engagement
  GROUP BY 1,2
  ORDER BY 1,2;
""")
con.execute(f"COPY (SELECT * FROM gold.agg_daily) TO '{EXPORTS}/agg_daily.csv' WITH (HEADER, DELIMITER ',');")
con.close()

print("✅ Wrote:", DB, "and", f"{EXPORTS}/agg_daily.csv")
