import pyspark.pipelines as dp
from pyspark.sql import functions as F

branch = spark.read.table("kavach_exam.bronze.branches")

branches_std = branch.select(
    F.trim(F.upper(F.col("branch_code"))).alias("branch_code"),
    F.trim(F.initcap(F.col("branch_name"))).alias("branch_name"),
    F.trim(F.initcap(F.col("city"))).alias("city"),
    F.trim(F.initcap(F.col("state"))).alias("state"),
    F.trim(F.initcap(F.col("zone"))).alias("zone")
)

@dp.table(
    name = "branches"
)
def branches():
    return branches_std