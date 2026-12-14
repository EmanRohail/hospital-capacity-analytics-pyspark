"""Clean the raw records and compute weekly occupancy per facility."""
from pyspark.sql import functions as F

CAPACITY_COL = "all_adult_hospital_inpatient_beds_7_day_avg"
OCCUPIED_COL = "all_adult_hospital_inpatient_bed_occupied_7_day_avg"


def clean_data(raw):
    """Return one valid row per facility and week."""
    clean = raw
    # Cast bed values to numbers and convert HHS suppression codes to null.
    for col in [CAPACITY_COL, OCCUPIED_COL]:
        clean = clean.withColumn(col, F.regexp_replace(F.col(col), ",", ""))
        clean = clean.withColumn(col, F.col(col).cast("double"))
        clean = clean.withColumn(col, F.when(F.col(col) <= -999000, None).otherwise(F.col(col)))

    # Parse collection_week across common date formats.
    clean = clean.withColumn(
        "week",
        F.coalesce(F.to_date("collection_week", "yyyy/MM/dd"),
                   F.to_date("collection_week", "yyyy-MM-dd"),
                   F.to_date("collection_week")),
    )
    clean = clean.filter(F.col("hospital_pk").isNotNull() & F.col("week").isNotNull())

    # One row per facility-week. Duplicates are averaged.
    weekly = clean.groupBy("hospital_pk", "week").agg(
        F.first("state", ignorenulls=True).alias("state"),
        F.first("hospital_name", ignorenulls=True).alias("hospital_name"),
        F.first("hospital_subtype", ignorenulls=True).alias("hospital_subtype"),
        F.avg(CAPACITY_COL).alias("adult_bed_capacity"),
        F.avg(OCCUPIED_COL).alias("adult_beds_occupied"),
    )
    weekly = weekly.withColumn(
        "occupancy_rate",
        F.when(F.col("adult_bed_capacity") > 0,
               F.col("adult_beds_occupied") / F.col("adult_bed_capacity") * 100),
    )

    # Keep 0-150%: values above 100% are possible in reports and are not capped.
    valid = weekly.filter(F.col("occupancy_rate").between(0, 150))
    valid = valid.withColumn("ge_85", (F.col("occupancy_rate") >= 85).cast("int"))
    return valid.withColumn("ge_90", (F.col("occupancy_rate") >= 90).cast("int"))
