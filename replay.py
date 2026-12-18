"""Replay a finite synthetic transaction log in Spark or through Kafka."""

import argparse
import os
import sys

import duckdb

from run import DB, OUT

TOPIC = "finguard.tx.v1"
FIELDS = "tx_id,customer_id,event_at,category,amount_kop,new_device,foreign_tx"
SCHEMA = "tx_id long,customer_id long,event_at timestamp,category string,amount_kop long,new_device int,foreign_tx int"


def export(folder, days):
    folder.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(DB), read_only=True) as c:
        for day, digest in c.execute(
            "select * exclude(received,accepted,rejected,duplicate_count) from audit where batch_day<? order by 1",
            [days],
        ).fetchall():
            src = OUT / "raw" / f"d{day:02}-{digest}.parquet"
            df = c.read_parquet(str(src)).project(FIELDS).df()
            df.to_json(
                folder / f"{day:02}.json",
                orient="records",
                lines=True,
                date_format="iso",
            )


def publish(folder, endpoint):
    from kafka import KafkaProducer

    p = KafkaProducer(bootstrap_servers=endpoint, acks="all", retries=3)
    try:
        for f in sorted(folder.glob("*.json")):
            sends = [p.send(TOPIC, line) for line in f.read_bytes().splitlines()]
            for future in sends:
                future.get(timeout=60)
    finally:
        p.close()


def replay(days, endpoint=None):
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    key = "kafka" if endpoint else "files"
    base = OUT / "stream" / f"{key}-{days}"
    folder = base / "events"
    export(folder, days)
    setup = (
        SparkSession.builder.master("local[2]")
        .appName("FinGuard")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
    )
    if endpoint:
        setup = setup.config(
            "spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8"
        )
    spark = setup.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        if endpoint:
            publish(folder, endpoint)
            stream = (
                spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", endpoint)
                .option("subscribe", TOPIC)
                .option("startingOffsets", "earliest")
                .load()
                .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
                .select("e.*")
                .filter(F.col("tx_id") < days * 1000000)
            )
        else:
            stream = (
                spark.readStream.schema(SCHEMA)
                .option("maxFilesPerTrigger", 5)
                .json(str(folder))
            )
        valid = (
            stream.filter("amount_kop>0 and tx_id is not null and event_at is not null")
            .withWatermark("event_at", "100 days")
            .dropDuplicatesWithinWatermark(["tx_id"])
        )
        query = (
            valid.writeStream.format("parquet")
            .option("checkpointLocation", str(base / "checkpoint"))
            .trigger(availableNow=True)
            .start(str(base / "silver"))
        )
        query.awaitTermination()
        actual = (
            spark.read.parquet(str(base / "silver"))
            .agg(F.count("*"), F.sum("amount_kop"))
            .first()
        )
        with duckdb.connect(str(DB), read_only=True) as c:
            expected = c.execute(
                "select count(*),sum(amount_kop) from transactions where batch_day<?",
                [days],
            ).fetchone()
        if tuple(actual) != expected:
            raise RuntimeError(f"Stream differs from warehouse: {actual} vs {expected}")
        print("Reconciled operations and kopecks:", expected)
    finally:
        spark.stop()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--days", type=int, default=10, choices=range(1, 91))
    p.add_argument(
        "--kafka", help="local Kafka bootstrap endpoint, e.g. localhost:9092"
    )
    args = p.parse_args()
    replay(args.days, args.kafka)
