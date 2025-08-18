import os
import sys
import math
import argparse
from datetime import datetime, timedelta
from typing import Optional, Tuple, Iterable, List

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col,
    to_date,
    sum as spark_sum,
    countDistinct,
    lit,
    coalesce,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Incremental ETL: orders -> daily aggregates (Spark + MySQL)")

    parser.add_argument("--mysql-host", required=True, help="MySQL host")
    parser.add_argument("--mysql-port", type=int, default=3306, help="MySQL port (default 3306)")
    parser.add_argument("--mysql-db", required=True, help="MySQL database name")
    parser.add_argument("--mysql-user", required=True, help="MySQL username")
    parser.add_argument("--mysql-pass", required=True, help="MySQL password")

    parser.add_argument(
        "--late-days",
        type=int,
        default=2,
        help="Number of late arrival days to reprocess on each run (default 2)",
    )
    parser.add_argument(
        "--state-key",
        default="orders_daily_last_ts",
        help="State key used in etl_state table to store last processed timestamp",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=1000,
        help="Batch size when upserting rows into MySQL (default 1000)",
    )
    parser.add_argument(
        "--app-name",
        default="etl_orders_daily_incremental",
        help="Spark application name",
    )

    return parser.parse_args()


def build_jdbc_url(host: str, port: int, db: str) -> str:
    return f"jdbc:mysql://{host}:{port}/{db}?useSSL=false&serverTimezone=UTC&rewriteBatchedStatements=true"


def create_spark(app_name: str) -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(app_name)
        # Add any tuning or dynamic allocation confs here if needed
        .getOrCreate()
    )
    return spark


def ensure_mysql_tables_exist(conn) -> None:
    """
    Create minimal tables if they do not exist yet.
    Using PyMySQL connection.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS orders (
                order_id BIGINT PRIMARY KEY,
                created_at DATETIME NOT NULL,
                updated_at DATETIME NOT NULL,
                amount DECIMAL(12,2) NOT NULL,
                status VARCHAR(32) NOT NULL
            ) ENGINE=InnoDB;
            """
        )

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS refunds (
                refund_id BIGINT PRIMARY KEY,
                order_id BIGINT NOT NULL,
                refunded_at DATETIME NOT NULL,
                amount DECIMAL(12,2) NOT NULL,
                KEY idx_refunds_order_id (order_id),
                CONSTRAINT fk_refunds_order FOREIGN KEY (order_id) REFERENCES orders(order_id)
                    ON DELETE CASCADE ON UPDATE CASCADE
            ) ENGINE=InnoDB;
            """
        )

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS orders_daily (
                order_date DATE PRIMARY KEY,
                gross_revenue DECIMAL(14,2) NOT NULL,
                num_orders INT NOT NULL,
                refund_amount DECIMAL(14,2) NOT NULL,
                net_revenue DECIMAL(14,2) NOT NULL
            ) ENGINE=InnoDB;
            """
        )

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS etl_state (
                id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
                state_key VARCHAR(128) NOT NULL,
                state_value_ts DATETIME NOT NULL,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                KEY idx_etl_state_key (state_key)
            ) ENGINE=InnoDB;
            """
        )

    conn.commit()


def get_last_watermark(conn, state_key: str) -> Optional[datetime]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT MAX(state_value_ts) FROM etl_state WHERE state_key=%s",
            (state_key,),
        )
        row = cur.fetchone()
        if not row:
            return None
        value = row[0]
        return value


def insert_new_watermark(conn, state_key: str, watermark_ts: datetime) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO etl_state (state_key, state_value_ts) VALUES (%s, %s)",
            (state_key, watermark_ts.strftime("%Y-%m-%d %H:%M:%S")),
        )
    conn.commit()


def read_orders_and_refunds(
    spark: SparkSession,
    jdbc_url: str,
    jdbc_props: dict,
    low_watermark: datetime,
    high_watermark: datetime,
) -> Tuple[DataFrame, DataFrame]:
    low_str = low_watermark.strftime("%Y-%m-%d %H:%M:%S")
    high_str = high_watermark.strftime("%Y-%m-%d %H:%M:%S")

    orders_query = (
        "(SELECT order_id, created_at, updated_at, amount, status "
        " FROM orders "
        " WHERE updated_at > '" + low_str + "' AND updated_at <= '" + high_str + "') orders_sub"
    )
    refunds_query = (
        "(SELECT refund_id, order_id, refunded_at, amount "
        " FROM refunds "
        " WHERE refunded_at > '" + low_str + "' AND refunded_at <= '" + high_str + "') refunds_sub"
    )

    orders_df = spark.read.jdbc(url=jdbc_url, table=orders_query, properties=jdbc_props)
    refunds_df = spark.read.jdbc(url=jdbc_url, table=refunds_query, properties=jdbc_props)
    return orders_df, refunds_df


def transform_daily_aggregates(orders_df: DataFrame, refunds_df: DataFrame) -> DataFrame:
    completed_orders = (
        orders_df
        .filter(col("status") == lit("completed"))
        .withColumn("order_date", to_date(col("created_at")))
    )

    daily_orders = (
        completed_orders
        .groupBy("order_date")
        .agg(
            spark_sum(col("amount")).alias("gross_revenue"),
            countDistinct(col("order_id")).alias("num_orders"),
        )
    )

    daily_refunds = (
        refunds_df
        .withColumn("order_date", to_date(col("refunded_at")))
        .groupBy("order_date")
        .agg(spark_sum(col("amount")).alias("refund_amount"))
    )

    joined = (
        daily_orders.join(daily_refunds, on=["order_date"], how="full_outer")
        .select(
            col("order_date"),
            coalesce(col("gross_revenue"), lit(0.0)).alias("gross_revenue"),
            coalesce(col("num_orders"), lit(0)).alias("num_orders"),
            coalesce(col("refund_amount"), lit(0.0)).alias("refund_amount"),
        )
    )

    result = joined.withColumn(
        "net_revenue",
        col("gross_revenue") - col("refund_amount"),
    )

    return result.select("order_date", "gross_revenue", "num_orders", "refund_amount", "net_revenue")


def run_dq_checks(
    spark: SparkSession,
    orders_df: DataFrame,
    refunds_df: DataFrame,
    daily_df: DataFrame,
) -> None:
    # 1) Basic source presence check
    num_orders = orders_df.count()
    num_refunds = refunds_df.count()

    # 2) Refunds referencing unknown orders within the reprocessed window
    #    Note: orders outside this window might still be legitimate references; we only warn here.
    refunds_orders = refunds_df.select("order_id").distinct()
    known_orders = orders_df.select("order_id").distinct()
    unknown_refund_refs = refunds_orders.join(known_orders, on=["order_id"], how="left_anti").count()

    # 3) Output sanity
    out_rows = daily_df.count()
    negative_net = daily_df.filter(col("net_revenue") < lit(0)).count()

    # Hard failures criteria (pragmatic):
    failures: List[str] = []
    if num_orders == 0 and num_refunds == 0:
        # If there is no input in the window, allow job to succeed early (no data). No failure.
        pass
    if out_rows < 0:  # should never happen
        failures.append("Negative output row count detected")
    if negative_net > 0:
        # Depending on business, negative net may be allowed (e.g., heavy refunds). We only warn here.
        # Do not fail, just log.
        print(f"[DQ][WARN] Found {negative_net} day(s) with negative net_revenue.")

    if unknown_refund_refs > 0:
        print(
            f"[DQ][WARN] {unknown_refund_refs} refund(s) reference orders not present in the current window."
        )

    if failures:
        message = "[DQ][FAIL] " + "; ".join(failures)
        raise RuntimeError(message)

    print(
        f"[DQ][OK] orders={num_orders}, refunds={num_refunds}, out_rows={out_rows}, negative_net_days={negative_net}"
    )


def upsert_daily_into_mysql(
    df: DataFrame,
    host: str,
    port: int,
    db: str,
    user: str,
    password: str,
    batch_size: int,
) -> None:
    try:
        import pymysql
    except Exception as exc:
        raise RuntimeError(
            "pymysql is required for MySQL upserts. Install with: pip install pymysql"
        ) from exc

    def write_partition(rows: Iterable[tuple]):
        conn = pymysql.connect(host=host, port=port, user=user, password=password, database=db, autocommit=False)
        try:
            upsert_sql = (
                "INSERT INTO orders_daily (order_date, gross_revenue, num_orders, refund_amount, net_revenue) "
                "VALUES (%s, %s, %s, %s, %s) "
                "ON DUPLICATE KEY UPDATE "
                "gross_revenue=VALUES(gross_revenue), "
                "num_orders=VALUES(num_orders), "
                "refund_amount=VALUES(refund_amount), "
                "net_revenue=VALUES(net_revenue)"
            )
            with conn.cursor() as cur:
                batch: List[tuple] = []
                for r in rows:
                    batch.append(
                        (
                            r[0].strftime("%Y-%m-%d") if isinstance(r[0], datetime) else str(r[0]),
                            float(r[1]) if r[1] is not None else 0.0,
                            int(r[2]) if r[2] is not None else 0,
                            float(r[3]) if r[3] is not None else 0.0,
                            float(r[4]) if r[4] is not None else 0.0,
                        )
                    )
                    if len(batch) >= batch_size:
                        cur.executemany(upsert_sql, batch)
                        conn.commit()
                        batch.clear()
                if batch:
                    cur.executemany(upsert_sql, batch)
                    conn.commit()
        finally:
            try:
                conn.close()
            except Exception:
                pass

    # Convert DataFrame rows to tuples suitable for executemany
    # order: order_date, gross_revenue, num_orders, refund_amount, net_revenue
    df.rdd.map(lambda row: (
        row["order_date"],
        row["gross_revenue"],
        row["num_orders"],
        row["refund_amount"],
        row["net_revenue"],
    )).foreachPartition(write_partition)


def main() -> None:
    args = parse_args()

    # Create Spark
    spark = create_spark(args.app_name)

    # Prepare JDBC
    jdbc_url = build_jdbc_url(args.mysql_host, args.mysql_port, args.mysql_db)
    jdbc_props = {
        "user": args.mysql_user,
        "password": args.mysql_pass,
        "driver": "com.mysql.cj.jdbc.Driver",
    }

    # Use PyMySQL for state mgmt and table initialization
    try:
        import pymysql
    except Exception as exc:
        spark.stop()
        raise RuntimeError("pymysql is required. Install with: pip install pymysql") from exc

    conn = pymysql.connect(
        host=args.mysql_host,
        port=args.mysql_port,
        user=args.mysql_user,
        password=args.mysql_pass,
        database=args.mysql_db,
        autocommit=False,
    )

    try:
        ensure_mysql_tables_exist(conn)

        last_wm: Optional[datetime] = get_last_watermark(conn, args.state_key)
        if last_wm is None:
            # Full load baseline
            last_wm = datetime(1970, 1, 1)

        # Reprocess late window
        low_wm = last_wm - timedelta(days=max(args.late_days, 0))
        high_wm = datetime.utcnow()

        print(f"[WM] last={last_wm}, low={low_wm}, high={high_wm}")

        # Extract (predicate pushdown via subquery)
        orders_df, refunds_df = read_orders_and_refunds(spark, jdbc_url, jdbc_props, low_wm, high_wm)

        # Transform
        daily_df = transform_daily_aggregates(orders_df, refunds_df)

        # DQ checks
        run_dq_checks(spark, orders_df, refunds_df, daily_df)

        # Load (upsert into MySQL)
        upsert_daily_into_mysql(
            daily_df,
            host=args.mysql_host,
            port=args.mysql_port,
            db=args.mysql_db,
            user=args.mysql_user,
            password=args.mysql_pass,
            batch_size=args.batch_size,
        )

        # Persist new watermark (append-only state)
        insert_new_watermark(conn, args.state_key, high_wm)

        conn.commit()
        print("[ETL] Completed successfully")
    finally:
        try:
            conn.close()
        except Exception:
            pass
        spark.stop()


if __name__ == "__main__":
    main()

