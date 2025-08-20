import pathlib
from pyspark.sql import SparkSession, functions as F

BRONZE = pathlib.Path("data/bronze/yellow_tripdata")
SILVER = pathlib.Path("data/silver/yellow_trips"); SILVER.mkdir(parents=True, exist_ok=True)

PICKUP = "tpep_pickup_datetime"
DROPOFF = "tpep_dropoff_datetime"

spark = (SparkSession.builder
         .appName("Bronze→Silver")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())

src = spark.read.parquet(BRONZE.as_posix())

df = (src
  .withColumn("pickup_date", F.to_date(PICKUP))
  .withColumn("pickup_hour", F.hour(PICKUP))
  .withColumn("trip_minutes", (F.col(DROPOFF).cast("long") - F.col(PICKUP).cast("long"))/60.0)
  .filter((F.col("trip_minutes") >= 0) & (F.col("trip_minutes") <= 600)))

cols = ["VendorID", PICKUP, DROPOFF, "pickup_date","pickup_hour",
        "PULocationID","DOLocationID","passenger_count","trip_distance",
        "fare_amount","total_amount","payment_type","year","month","trip_minutes"]
df = df.select(*[c for c in cols if c in df.columns])

(df.write.mode("overwrite")
   .partitionBy("year","month","pickup_date")
   .option("compression","snappy")
   .parquet(SILVER.as_posix()))
