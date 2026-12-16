import pyspark.pipelines as dp
from pyspark.sql import functions as F

garage = spark.read.table("kavach_exam.bronze.garages")

garage_std = garage.select(
    F.trim(F.upper(F.col("garage_id"))).alias("garage_id"),
    F.trim(F.initcap(F.col("garage_name"))).alias("garage_name"),
    F.trim(F.initcap(F.col("city"))).alias("city"),
    F.trim(F.initcap(F.col("network_status"))).alias("network_status"),
    "onboarded_date"
)

@dp.table(
    name = "garages"
)
def garages():
    return garage_std