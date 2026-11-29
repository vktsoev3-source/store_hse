import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = 'de-course'
INT_ORDERS_PATH = f"s3a://{BUCKET}/intermediate/int_orders_with_payments"


spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")

    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True, help="Дата запуска загрузки, ГГГГ-ММ-ДД")
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

df_orders = spark.read.parquet(f"s3a://{BUCKET}/staging/stg_orders")
df_orders = df_orders.filter((F.col("order_date") >= start_date) & (F.col("order_date") < load_date))

df_payments = spark.read.parquet(f"s3a://{BUCKET}/staging/stg_payments")
paid_dt = F.col("paid_dt")
df_payments = df_payments.filter(((paid_dt >= start_date) & (paid_dt < load_date)) | paid_dt.isNull())

successful_payment = (F.col("payment_status") == "success") & ~F.col("is_refund")
df_order_payments = df_payments.groupBy("order_id").agg(
    F.count(F.when(successful_payment, 1)).alias("successful_payments_count"),
    F.sum(F.when(successful_payment, F.col("amount"))).alias("paid_amount"),
    (-F.sum(F.when(F.col("is_refund"), F.col("amount")))).alias("refunded_amount"),
    F.min(F.when(successful_payment, F.col("paid_at"))).alias("first_paid_at"),
    F.count(F.when(F.col("payment_status") == "success", 1)).alias("success_operations_count"),
    F.count(F.when(F.col("payment_status") == "failed", 1)).alias("failed_operations_count"),
    F.count(F.when(F.col("payment_status") == "pending", 1)).alias("pending_operations_count"),
)
successful_payments_count = F.coalesce("successful_payments_count", F.lit(0))
paid_amount = F.coalesce("paid_amount", F.lit(0))
refunded_amount = F.coalesce("refunded_amount", F.lit(0))

df_int_orders = df_orders.join(df_order_payments, on="order_id", how="left").select(
    F.col("order_id"),
    F.col("customer_id"),
    F.col("ordered_at"),
    F.col("order_date"),
    F.col("order_status"),
    F.col("order_amount"),
    F.col("is_test_order"),
    successful_payments_count.alias("successful_payments_count"),
    paid_amount.alias("paid_amount"),
    refunded_amount.alias("refunded_amount"),
    (paid_amount - refunded_amount).alias("net_paid_amount"),
    F.col("first_paid_at"),
    ((F.col("order_status") == "paid") & (successful_payments_count > 0)).alias("is_confirmed"),
    F.coalesce(F.col("success_operations_count"), F.lit(0)).alias("success_operations_count"),
    F.coalesce(F.col("failed_operations_count"), F.lit(0)).alias("failed_operations_count"),
    F.coalesce(F.col("pending_operations_count"), F.lit(0)).alias("pending_operations_count"),
)

df_int_orders.write.format("parquet").mode("overwrite").partitionBy("order_date").save(INT_ORDERS_PATH)

print(f"Сохранено: {INT_ORDERS_PATH}")