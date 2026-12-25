"""Batch report (DPC O4.2): CTR and spend by campaign and site.

    POST http://spark-runner:8000/jobs  (the api sends it on POST /v1/reports/main/refresh)
    {"script": "report.py", "args": ["--facts", "/data/history", "--dim", "/data/sites",
                                     "--out", "/data/reports/runs/{run}", "--pointer", "/data/reports/current"]}

history (facts): click_id, campaign_id, site, ts, kind (impression | click), cost_minor
sites (reference): site, site_name, category; the hot key s-news has 40 % of the history rows.
Result per (campaign_id, site): impressions, clicks, spend_minor (exact integers), ctr = clicks / impressions.

Skew (O4.4): the join is a shuffle by `site`, so one task gets 40 % of the rows. Two remedies:
AQE skew join (SPARK_AQE=on, default) or salting (--salt N): the facts get a random salt 0..N-1,
the reference rows are copied N times, the join key is (site, salt).
Publishing (Д4.3): the result goes to a new folder, then the pointer file is replaced atomically.
"""

import argparse
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def session() -> SparkSession:
    aqe = os.environ.get("SPARK_AQE", "on") == "on"
    return (
        SparkSession.builder.appName("c29-report")
        .config("spark.sql.adaptive.enabled", aqe)
        .config("spark.sql.adaptive.skewJoin.enabled", aqe)
        .config("spark.sql.autoBroadcastJoinThreshold", os.environ.get("BROADCAST_THRESHOLD", "-1"))
        .getOrCreate()
    )


def build(facts: DataFrame, sites: DataFrame, salt: int) -> DataFrame:
    if salt > 1:
        facts = facts.withColumn("salt", (F.rand(seed=29) * salt).cast("int"))
        sites = sites.crossJoin(F.broadcast(facts.sparkSession.range(salt).withColumnRenamed("id", "salt")))
        joined = facts.join(sites, ["site", "salt"])
    else:
        joined = facts.join(sites, "site")
    report = joined.groupBy("campaign_id", "site", "site_name", "category").agg(
        F.sum(F.when(F.col("kind") == "impression", 1).otherwise(0)).cast("long").alias("impressions"),
        F.sum(F.when(F.col("kind") == "click", 1).otherwise(0)).cast("long").alias("clicks"),
        F.sum("cost_minor").cast("long").alias("spend_minor"),
    )
    # average as total / count of the group, never an average of averages
    return report.withColumn(
        "ctr", F.when(F.col("impressions") > 0, F.col("clicks") / F.col("impressions")).otherwise(F.lit(0.0))
    )


def publish(out: Path, pointer: Path) -> None:
    pointer.parent.mkdir(parents=True, exist_ok=True)
    tmp = pointer.with_suffix(".tmp")
    tmp.write_text(str(out), encoding="utf-8")
    os.replace(tmp, pointer)  # atomic: readers see the old or the new report


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--facts", required=True)
    parser.add_argument("--dim", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--pointer")
    parser.add_argument("--partitions", type=int, default=0)
    parser.add_argument("--salt", type=int, default=int(os.environ.get("REPORT_SALT", "0")))
    args = parser.parse_args()

    spark = session()
    if args.partitions:
        spark.conf.set("spark.sql.shuffle.partitions", args.partitions)

    report = build(spark.read.parquet(args.facts), spark.read.parquet(args.dim), args.salt)
    report.write.mode("error").parquet(args.out)

    out = Path(args.out)
    (out / "_plan.txt").write_text(report._jdf.queryExecution().executedPlan().toString(), encoding="utf-8")
    if args.pointer:
        publish(out, Path(args.pointer))
    print(f"report written to {out}, salt={args.salt}, aqe={os.environ.get('SPARK_AQE', 'on')}")
    spark.stop()


if __name__ == "__main__":
    main()
