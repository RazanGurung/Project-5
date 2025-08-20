import re, argparse, pathlib
from pyspark.sql import SparkSession, functions as F

# ======= EDIT if your schema differs =======
TABLE_NAME = "yellow_tripdata"
PICKUP_COL = "tpep_pickup_datetime"
DROPOFF_COL = "tpep_dropoff_datetime"
# ==========================================

YEAR_MONTH_RE = re.compile(r"(\d{4})-(\d{2})\.sqlite$", re.IGNORECASE)

def parse_args():
    ap = argparse.ArgumentParser(description="Read *.sqlite (YYYY-MM.sqlite) → Bronze Parquet")
    ap.add_argument("raw_dir", help="Folder with *.sqlite (e.g., data/raw)")
    ap.add_argument("bronze_dir", help="Output folder (e.g., data/bronze)")
    return ap.parse_args()

def read_one_sqlite(spark, db_path: pathlib.Path):
    return (spark.read.format("jdbc")
            .option("url", f"jdbc:sqlite:{db_path.as_posix()}")
            .option("dbtable", TABLE_NAME)
            .option("driver", "org.sqlite.JDBC")
            .load())

def filename_to_year_month(p: pathlib.Path):
    m = YEAR_MONTH_RE.search(p.name)
    if not m:
        raise ValueError(f"Cannot parse YYYY-MM from filename: {p.name}")
    return m.group(1), m.group(2)

def main():
    args = parse_args()
    raw_dir = pathlib.Path(args.raw_dir)
    out_dir = pathlib.Path(args.bronze_dir) / "yellow_tripdata"
    out_dir.mkdir(parents=True, exist_ok=True)

    spark = (SparkSession.builder
             .appName("SQLite Files → Bronze")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())

    union_df = None
    for db in sorted(raw_dir.glob("*.sqlite")):
        year, month = filename_to_year_month(db)
        df = (read_one_sqlite(spark, db)
              .withColumn("file_year",  F.lit(int(year)))
              .withColumn("file_month", F.lit(month)))
        union_df = df if union_df is None else union_df.unionByName(df, allowMissingColumns=True)

    if union_df is None:
        raise SystemExit(f"No .sqlite files found in {raw_dir}")

    df = (union_df
          .withColumn(PICKUP_COL,  F.to_timestamp(F.col(PICKUP_COL)))
          .withColumn(DROPOFF_COL, F.to_timestamp(F.col(DROPOFF_COL)))
          .withColumn("passenger_count", F.col("passenger_count").cast("int"))
          .withColumn("trip_distance",   F.col("trip_distance").cast("double"))
          .withColumn("fare_amount",     F.col("fare_amount").cast("double"))
          .withColumn("total_amount",    F.col("total_amount").cast("double"))
          .withColumn("payment_type",    F.col("payment_type").cast("int"))
          .withColumn("year",  F.col("file_year"))
          .withColumn("month", F.col("file_month")))

    df = (df
          .filter(F.col(PICKUP_COL).isNotNull() & F.col(DROPOFF_COL).isNotNull())
          .filter((F.col("trip_distance") >= 0) & (F.col("trip_distance") <= 200))
          .filter((F.col("total_amount") >= -50) & (F.col("total_amount") <= 1000)))

    dupe_keys = [PICKUP_COL, DROPOFF_COL, "VendorID", "PULocationID", "DOLocationID", "total_amount"]
    df = df.dropDuplicates(dupe_keys)

    (df.write.mode("overwrite")
        .partitionBy("year","month")
        .option("compression","snappy")
        .parquet(out_dir.as_posix()))

    (df.groupBy("year","month").count()
       .orderBy("year","month")
       .coalesce(1)
       .write.mode("overwrite").option("header","true")
       .csv((out_dir.parent / "_qc_counts").as_posix()))

if __name__ == "__main__":
    main()
