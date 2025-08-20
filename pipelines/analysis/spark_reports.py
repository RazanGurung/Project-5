import pathlib
from pyspark.sql import SparkSession

SILVER = pathlib.Path("data/silver/yellow_trips")
OUT = pathlib.Path("data/analysis"); OUT.mkdir(parents=True, exist_ok=True)

spark = (SparkSession.builder.appName("NYC Taxi Analysis").getOrCreate())
df = spark.read.parquet(SILVER.as_posix())
df.createOrReplaceTempView("trips")

hourly = spark.sql("""
  SELECT pickup_date, pickup_hour, COUNT(*) AS trips
  FROM trips
  GROUP BY pickup_date, pickup_hour
  ORDER BY pickup_date, pickup_hour
""")
hourly.coalesce(1).write.mode("overwrite").option("header","true").csv(str(OUT / "hourly_trips"))

revenue = spark.sql("""
  SELECT
    COUNT(*) AS trips,
    SUM(total_amount) AS total_revenue,
    AVG(total_amount) AS avg_fare
  FROM trips
""")
revenue.coalesce(1).write.mode("overwrite").option("header","true").csv(str(OUT / "revenue_kpis"))

payment = spark.sql("""
  SELECT payment_type, COUNT(*) AS trips
  FROM trips
  GROUP BY payment_type
  ORDER BY trips DESC
""")
payment.coalesce(1).write.mode("overwrite").option("header","true").csv(str(OUT / "payment_mix"))
