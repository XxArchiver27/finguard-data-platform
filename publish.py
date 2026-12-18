"""Mirror synthetic artifacts to a local-only Compose lab. One writer at a time."""

import os

import duckdb

from run import DB, OUT

DDL = """CREATE TABLE IF NOT EXISTS daily_new (
   dt Date, category LowCardinality(String), operations UInt64,
   volume_kop UInt64, fraud_count UInt64, fraud_kop UInt64
) ENGINE = MergeTree PARTITION BY toYYYYMM(dt) ORDER BY (category,dt)"""


def snapshot(con, pg):
    with pg.cursor() as cur:
        cur.execute("""create table if not exists payments(
          tx_id bigint primary key, customer_id bigint not null, event_at timestamp not null,
          amount_kop bigint check(amount_kop>0), category text not null,
          new_device smallint, foreign_tx smallint)""")
        cur.execute("create temp table staged (like payments) on commit drop")
        result = con.execute("""select tx_id, customer_id,event_at,amount_kop,
          category,new_device,foreign_tx from transactions""")
        with cur.copy("copy staged from stdin") as writer:
            while rows := result.fetchmany(2000):
                for row in rows:
                    writer.write_row(row)
        cur.execute("""insert into payments select * from staged on conflict(tx_id) do update
          set customer_id=excluded.customer_id,event_at=excluded.event_at,amount_kop=excluded.amount_kop,
          category=excluded.category,new_device=excluded.new_device,foreign_tx=excluded.foreign_tx""")
        cur.execute("select count(*),sum(amount_kop) from payments")
        if (
            cur.fetchone()
            != con.execute(
                "select count(*),sum(amount_kop) from transactions"
            ).fetchone()
        ):
            raise ValueError("PostgreSQL reconciliation failed")


def archive(con, s3):
    bucket = "finguard-raw"
    if bucket not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=bucket)
    for day, digest in con.execute("select batch_day,digest from audit").fetchall():
        path = OUT / "raw" / f"d{day:02}-{digest}.parquet"
        key = "payments/" + path.name
        s3.upload_file(str(path), bucket, key)
        if (
            s3.head_object(Bucket=bucket, Key=key)["ContentLength"]
            != path.stat().st_size
        ):
            raise IOError(key)


def mart(con, ch):
    rows = con.execute("select * from daily").fetchall()
    ch.command("DROP TABLE IF EXISTS daily_new")
    ch.command(DDL)
    ch.insert(
        "daily_new",
        rows,
        column_names=[
            "dt",
            "category",
            "operations",
            "volume_kop",
            "fraud_count",
            "fraud_kop",
        ],
    )
    if (
        tuple(
            ch.query("select sum(operations),sum(volume_kop) from daily_new").first_row
        )
        != con.execute("select count(*),sum(amount_kop) from transactions").fetchone()
    ):
        raise ValueError("ClickHouse reconciliation failed")
    ch.command(DDL.replace("daily_new", "daily"))
    ch.command("EXCHANGE TABLES daily AND daily_new")
    ch.command("DROP TABLE daily_new")


if __name__ == "__main__":
    import boto3
    import clickhouse_connect
    import psycopg

    password = os.environ["FG_PASSWORD"]
    with duckdb.connect(str(DB), read_only=True) as con:
        with psycopg.connect(
            host="127.0.0.1",
            dbname="finguard",
            port=55432,
            user="finguard",
            password=password,
        ) as pg:
            snapshot(con, pg)
        archive(
            con,
            boto3.client(
                "s3",
                endpoint_url="http://127.0.0.1:19000",
                aws_access_key_id="finguard",
                aws_secret_access_key=password,
                region_name="us-east-1",
            ),
        )
        mart(
            con,
            clickhouse_connect.get_client(
                host="127.0.0.1",
                port=18123,
                username="finguard",
                password=password,
                database="finguard",
            ),
        )
    print("Published and reconciled PostgreSQL, S3 and ClickHouse")
