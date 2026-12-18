"""Spark stages invoked by the titanic_etl DAG."""
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parent
SCHEMA = """PassengerId INT, Survived INT, Pclass INT, Name STRING, Sex STRING,
Age DOUBLE, SibSp INT, Parch INT, Ticket STRING, Fare DOUBLE, Cabin STRING,
Embarked STRING"""


def session():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (SparkSession.builder.master("local[2]").appName("Titanic ETL")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def extract(spark):
    return spark.read.csv(str(ROOT / "data/titanic.csv"), header=True,
                          schema=SCHEMA, mode="FAILFAST", enforceSchema=False)


def clean(raw):
    passengers = (raw.distinct()
                  .withColumn("Name", F.trim("Name"))
                  .withColumn("Sex", F.lower(F.trim("Sex")))
                  .withColumn("Embarked", F.upper(F.trim("Embarked")))
                  .withColumn("Embarked", F.when(F.length("Embarked") > 0,
                                                 F.col("Embarked")).otherwise("Unknown"))
                  .withColumn("Age", F.when(F.col("Age").between(0, 120), F.col("Age"))))
    medians = passengers.groupBy("Pclass", "Sex").agg(F.median("Age").alias("median_age"))
    return (passengers.join(medians, ["Pclass", "Sex"], "left")
            .withColumn("age_imputed", F.col("Age").isNull())
            .withColumn("Age", F.coalesce("Age", "median_age"))
            .drop("median_age")
            .withColumn("family_size", F.col("SibSp") + F.col("Parch") + 1)
            .withColumn("deck", F.coalesce(F.substring(F.trim("Cabin"), 1, 1),
                                           F.lit("Unknown"))))


def validate(df):
    valid = (F.col("Age").between(0, 120) & F.col("Survived").isin(0, 1)
             & F.col("Sex").isin("male", "female") & F.col("Pclass").isin(1, 2, 3)
             & F.col("Embarked").isin("C", "Q", "S", "Unknown")
             & (F.col("Fare") >= 0) & ~F.isnan("Fare") & (F.col("family_size") >= 1))
    stats = df.agg(F.count("*").alias("rows"),
                   F.countDistinct("PassengerId").alias("ids"),
                   F.count(F.when(valid, 1)).alias("valid"),
                   F.count(F.when(F.col("age_imputed"), 1)).alias("imputed")).first()
    if not stats.rows or stats.rows != stats.ids or stats.rows != stats.valid:
        raise ValueError(f"Check passenger IDs and required values: {stats}")
    return stats


def summarize(df):
    return (df.groupBy("Pclass", "Sex")
            .agg(F.count("*").alias("passengers"), F.sum("Survived").alias("survivors"),
                 F.round(100 * F.avg("Survived"), 2).alias("survival_pct"))
            .orderBy("Pclass", "Sex"))


def run(spark, stage, output):
    raw = str(output / "raw")
    passengers = str(output / "passengers")
    if stage == "extract":
        extract(spark).write.mode("overwrite").parquet(raw)
    elif stage == "clean":
        clean(spark.read.parquet(raw)).write.mode("overwrite").parquet(passengers)
    elif stage == "validate":
        stats = validate(spark.read.parquet(passengers))
        print(f"Validated {stats.rows} passengers with {stats.imputed} estimated ages.")
    elif stage == "report":
        summary = summarize(spark.read.parquet(passengers))
        summary.coalesce(1).write.mode("overwrite").csv(str(output / "survival"), header=True)
        summary.show()
    else:
        raise ValueError(stage)


if __name__ == "__main__":
    from hashlib import sha256

    run_key = sha256(os.environ["DAG_RUN_ID"].encode()).hexdigest()[:20]
    output = Path("/opt/airflow/titanic-output") / run_key
    print(f"Run output: {output}", flush=True)
    spark = session()
    try:
        run(spark, sys.argv[1], output)
    finally:
        spark.stop()
