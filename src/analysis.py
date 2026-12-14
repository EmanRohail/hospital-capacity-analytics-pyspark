"""The four research questions plus the national weekly trend."""
import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F

THRESHOLDS = [70, 80, 85, 90, 100]


def summarize_hospitals(valid):
    """RQ1: occupancy summary for each facility."""
    return valid.groupBy("hospital_pk").agg(
        F.first("hospital_name", ignorenulls=True).alias("hospital_name"),
        F.first("state", ignorenulls=True).alias("state"),
        F.first("hospital_subtype", ignorenulls=True).alias("hospital_subtype"),
        F.count("*").alias("weeks_reported"),
        F.avg("occupancy_rate").alias("mean_occupancy"),
        F.expr("percentile_approx(occupancy_rate, 0.5)").alias("median_occupancy"),
        F.max("occupancy_rate").alias("max_occupancy"),
        F.avg("ge_85").alias("pct_weeks_ge85"),
        F.avg("ge_90").alias("pct_weeks_ge90"),
        F.avg("adult_bed_capacity").alias("avg_capacity"),
    )


def top_hospitals(hospital_summary, min_weeks=10):
    return hospital_summary.filter(F.col("weeks_reported") >= min_weeks).orderBy(
        F.desc("mean_occupancy"), F.desc("weeks_reported"))


def threshold_analysis(valid):
    """RQ2: how often occupancy reaches each threshold."""
    total = valid.count()
    rows = []
    for t in THRESHOLDS:
        r = valid.agg(
            F.sum((F.col("occupancy_rate") >= t).cast("long")).alias("records"),
            F.countDistinct(F.when(F.col("occupancy_rate") >= t,
                                   F.col("hospital_pk"))).alias("facilities"),
        ).first()
        rows.append({"threshold_pct": t,
                     "hospital_weeks": int(r["records"] or 0),
                     "share_valid_weeks_pct": 100 * (r["records"] or 0) / total,
                     "facilities_affected": int(r["facilities"] or 0)})
    return pd.DataFrame(rows)


def high_occupancy_episodes(valid):
    """RQ2: consecutive weeks at or above 85%."""
    high = valid.filter(F.col("occupancy_rate") >= 85).select("hospital_pk", "week")
    ordered = Window.partitionBy("hospital_pk").orderBy("week")
    high = high.withColumn("prev_week", F.lag("week").over(ordered))
    high = high.withColumn("gap_days", F.datediff("week", "prev_week"))
    # Weeks are normally 7 days apart; 9 covers the collection-week anchor change.
    high = high.withColumn(
        "new_run",
        F.when(F.col("prev_week").isNull() | (~F.col("gap_days").isin(7, 9)), 1).otherwise(0))
    running = ordered.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    high = high.withColumn("run_id", F.sum("new_run").over(running))
    return high.groupBy("hospital_pk", "run_id").agg(
        F.count("*").alias("duration_weeks"),
        F.min("week").alias("start_week"),
        F.max("week").alias("end_week"),
    )


def _group_summary(df, column):
    return df.groupBy(column).agg(
        F.count("*").alias("hospital_weeks"),
        F.countDistinct("hospital_pk").alias("facilities"),
        F.avg("occupancy_rate").alias("mean_occupancy"),
        F.expr("percentile_approx(occupancy_rate, 0.5)").alias("median_occupancy"),
        F.avg("ge_85").alias("share_ge85"),
    )


def size_comparison(valid):
    """RQ3: pressure by hospital size."""
    with_size = valid.withColumn(
        "size_group",
        F.when(F.col("adult_bed_capacity") < 25, "Small (<25 beds)")
         .when(F.col("adult_bed_capacity") < 100, "Medium (25–99 beds)")
         .otherwise("Large (100+ beds)"))
    return _group_summary(with_size, "size_group").toPandas()


def type_comparison(valid):
    """RQ3: pressure by hospital type."""
    return (_group_summary(valid, "hospital_subtype")
            .orderBy(F.desc("mean_occupancy")).toPandas())


def priority_ranking(hospital_summary, episodes, min_weeks=26):
    """RQ4: relative screening score (40% mean, 35% frequency, 25% longest run)."""
    longest = episodes.groupBy("hospital_pk").agg(
        F.max("duration_weeks").alias("longest_ge85_run"))
    facility = (hospital_summary.join(longest, "hospital_pk", "left")
                .fillna({"longest_ge85_run": 0}))
    eligible = facility.filter(F.col("weeks_reported") >= min_weeks)

    def pct_rank(column):
        return F.percent_rank().over(Window.orderBy(F.col(column)))

    return (eligible
            .withColumn("mean_occupancy_percentile", pct_rank("mean_occupancy"))
            .withColumn("high_occupancy_share_percentile", pct_rank("pct_weeks_ge85"))
            .withColumn("longest_run_percentile", pct_rank("longest_ge85_run"))
            .withColumn("priority_score", 100 * (
                0.40 * F.col("mean_occupancy_percentile")
                + 0.35 * F.col("high_occupancy_share_percentile")
                + 0.25 * F.col("longest_run_percentile")))
            .orderBy(F.desc("priority_score"), F.desc("mean_occupancy")))


def national_trend(valid):
    return valid.groupBy("week").agg(
        F.count("*").alias("hospital_weeks"),
        F.avg("occupancy_rate").alias("mean_occupancy"),
        F.expr("percentile_approx(occupancy_rate, 0.5)").alias("median_occupancy"),
        F.avg("ge_85").alias("share_ge85"),
    ).orderBy("week")
