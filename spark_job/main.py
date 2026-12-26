from __future__ import annotations

import os
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import StringType, StructField, StructType


INPUT_DIR = Path("/workspace/data/REF_SMS")
REF_XLSX_PATH = INPUT_DIR / "Ref.xlsx"
BUCKET = os.environ.get("MINIO_BUCKET", "reports")
CHECKPOINT_DIR = f"s3a://{BUCKET}/_checkpoints/ref_sms_reports"
MILLI_RIALS_PER_TOMAN = 10000

CSV_COLUMNS = (
    "ROAMSTATE_519",
    "CUST_LOCAL_START_DATE_15",
    "CDR_ID_1",
    "CDR_SUB_ID_2",
    "CDR_TYPE_3",
    "SPLIT_CDR_REASON_4",
    "RECORD_DATE",
    "PAYTYPE_515",
    "DEBIT_AMOUNT_42",
    "SERVICEFLOW_498",
    "EVENTSOURCE_CATE_17",
    "USAGE_SERVICE_TYPE_19",
    "SPECIALNUMBERINDICATOR_534",
    "BE_ID_30",
    "CALLEDPARTYIMSI_495",
    "CALLINGPARTYIMSI_494",
)

CSV_SCHEMA = StructType(
    [StructField(column, StringType(), nullable=True) for column in CSV_COLUMNS]
)


def build_spark() -> SparkSession:
    minio_endpoint = os.environ["MINIO_ENDPOINT"]
    minio_user = os.environ["MINIO_ROOT_USER"]
    minio_password = os.environ["MINIO_ROOT_PASSWORD"]

    spark = (
        SparkSession.builder.appName("mohaymen-ref-sms-reports")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_user)
        .config("spark.hadoop.fs.s3a.secret.key", minio_password)
        # MinIO expects path-style URLs (http://minio:9000/<bucket>/...).
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_paytype_ref(spark: SparkSession, xlsx_path: Path) -> DataFrame:
    if not xlsx_path.is_file():
        raise FileNotFoundError(f"Reference file does not exist: {xlsx_path}")

    pdf = pd.read_excel(xlsx_path, usecols=[0, 1], dtype=str).dropna()
    data_rows = [
        (str(code).strip(), str(label).strip())
        for code, label in pdf.itertuples(index=False, name=None)
        if str(code).strip() and str(label).strip()
    ]
    if not data_rows:
        raise ValueError(f"No paytype mappings found in {xlsx_path}")

    return spark.createDataFrame(data_rows, ["paytype_code", "paytype_label"])


def prepare_events(batch: DataFrame) -> DataFrame:
    event_ts = F.to_timestamp(F.col("RECORD_DATE"), "yyyy/MM/dd HH:mm:ss")
    paytype_code = F.trim(F.col("PAYTYPE_515"))
    # Keep negative debit amounts so revenue reflects net billed amount.
    debit_toman = F.col("DEBIT_AMOUNT_42").cast("decimal(20, 6)") / F.lit(
        MILLI_RIALS_PER_TOMAN
    )
    return batch.withColumns(
        {
            "event_ts": event_ts,
            "paytype_code": paytype_code,
            "debit_toman": debit_toman,
        }
    )


def _money_sum(column: str):
    return F.round(F.sum(column), 4).cast("decimal(20, 4)")


def build_reports(events: DataFrame, ref_df: DataFrame) -> dict[str, DataFrame]:
    daily_revenue = (
        events.groupBy(F.to_date("event_ts").alias("date"))
        .agg(_money_sum("debit_toman").alias("revenue"))
        .orderBy("date")
    )

    window_15m = F.window("event_ts", "15 minutes").start
    revenue_15m_by_code = (
        events.groupBy(
            window_15m.alias("RECORD_DATE"), F.col("paytype_code").alias("Pay type")
        )
        .agg(_money_sum("debit_toman").alias("revenue"))
        .orderBy("RECORD_DATE", "Pay type")
    )

    w_asc = Window.partitionBy("Pay type").orderBy(
        F.col("revenue").asc(), F.col("RECORD_DATE").asc()
    )
    w_desc = Window.partitionBy("Pay type").orderBy(
        F.col("revenue").desc(), F.col("RECORD_DATE").asc()
    )
    min_rows = (
        revenue_15m_by_code.withColumn("rn", F.row_number().over(w_asc))
        .filter(F.col("rn") == 1)
        .select(
            "Pay type",
            F.col("revenue").alias("min_revenue"),
            F.col("RECORD_DATE").alias("min_time"),
        )
    )
    max_rows = (
        revenue_15m_by_code.withColumn("rn", F.row_number().over(w_desc))
        .filter(F.col("rn") == 1)
        .select(
            "Pay type",
            F.col("revenue").alias("max_revenue"),
            F.col("RECORD_DATE").alias("max_time"),
        )
    )
    min_max_15m = min_rows.join(max_rows, on="Pay type", how="inner").orderBy(
        "Pay type"
    )

    revenue_and_count_15m = (
        events.join(F.broadcast(ref_df), on="paytype_code", how="left")
        .groupBy(
            window_15m.alias("RECORD_DATE"),
            F.coalesce(F.col("paytype_label"), F.col("paytype_code")).alias("Pay type"),
        )
        .agg(
            F.count("*").alias("Record_Count"),
            _money_sum("debit_toman").alias("revenue"),
        )
        .orderBy("RECORD_DATE", "Pay type")
    )

    return {
        "report_1_daily_revenue": daily_revenue,
        "report_2_15m_revenue": revenue_15m_by_code,
        "report_3_15m_min_max": min_max_15m,
        "report_4_15m_count_revenue_named": revenue_and_count_15m,
    }


def write_reports(batch: DataFrame, batch_id: int, ref_df: DataFrame) -> None:
    if batch.isEmpty():
        return

    events = prepare_events(batch).cache()
    try:
        reports = build_reports(events, ref_df)
        for name, df in reports.items():
            output_path = f"s3a://{BUCKET}/{name}"
            # shortcut: foreachBatch overwrites per micro-batch; switch to streaming watermark/state for multi-batch incremental updates.
            (
                df.coalesce(1)
                .write.mode("overwrite")
                .option("header", "true")
                .option("timestampFormat", "yyyy/MM/dd HH:mm:ss")
                .csv(output_path)
            )
            print(f"Batch {batch_id}: wrote {output_path}")
    finally:
        events.unpersist()


def main() -> None:
    if not INPUT_DIR.is_dir():
        raise FileNotFoundError(f"Input directory does not exist: {INPUT_DIR}")
    if not any(INPUT_DIR.glob("*.csv")):
        raise FileNotFoundError(f"No CSV source file found in {INPUT_DIR}")

    spark = build_spark()
    try:
        ref_df = load_paytype_ref(spark, REF_XLSX_PATH)
        source = (
            spark.readStream.format("csv")
            .option("header", "true")
            .option("pathGlobFilter", "*.csv")
            .schema(CSV_SCHEMA)
            .load(str(INPUT_DIR))
        )

        query = (
            source.writeStream.foreachBatch(
                lambda df, bid: write_reports(df, bid, ref_df)
            )
            .option("checkpointLocation", CHECKPOINT_DIR)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
