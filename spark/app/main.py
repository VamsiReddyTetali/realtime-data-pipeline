import os
import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count, approx_count_distinct, expr, current_timestamp, to_timestamp, min as spark_min, max as spark_max
from pyspark.sql.types import StructType, StructField, StringType

# Environment Variables
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
DB_URL = os.getenv("DB_URL")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
# Extract Host/Port/DB from JDBC URL for psycopg2
DB_HOST = "db"
DB_NAME = "stream_data"

# Schema Definition
schema = StructType([
    StructField("event_time", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("page_url", StringType(), True),
    StructField("event_type", StringType(), True)
])

def get_db_connection():
    return psycopg2.connect(
        host=DB_HOST,
        database=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD
    )

def write_upsert_generic(df, batch_id, table_name, conflict_columns, update_columns):
    """
    Writes a batch to Postgres using INSERT ON CONFLICT (Idempotent)[cite: 133].
    """
    data = df.collect()
    if not data:
        return

    conn = get_db_connection()
    cursor = conn.cursor()
    
    try:
        for row in data:
            cols = list(row.asDict().keys())
            vals = [row[c] for c in cols]
            
            # Construct dynamic SQL
            col_str = ", ".join(cols)
            val_placeholders = ", ".join(["%s"] * len(vals))
            
            conflict_target = ", ".join(conflict_columns)
            update_set = ", ".join([f"{c} = EXCLUDED.{c}" for c in update_columns])
            
            sql = f"""
                INSERT INTO {table_name} ({col_str}) 
                VALUES ({val_placeholders})
                ON CONFLICT ({conflict_target}) 
                DO UPDATE SET {update_set};
            """
            cursor.execute(sql, vals)
        conn.commit()
    except Exception as e:
        print(f"Error writing to DB: {e}")
        conn.rollback()
    finally:
        cursor.close()
        conn.close()

def process_pipeline():
    spark = SparkSession.builder \
        .appName("RealTimePipeline") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # 1. Read from Kafka
    raw_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("subscribe", "user_activity") \
        .option("startingOffsets", "latest") \
        .load()

    # 2. Transform & Watermark
    parsed_df = raw_df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")
    
    events_df = parsed_df \
        .withColumn("event_time", to_timestamp("event_time")) \
        .withWatermark("event_time", "2 minutes")

    # --- SINK 1: Data Lake (Parquet) ---
    query_lake = events_df.writeStream \
        .format("parquet") \
        .option("path", "/opt/spark/data/lake") \
        .option("checkpointLocation", "/opt/spark/data/checkpoints/lake") \
        .partitionBy("event_time") \
        .outputMode("append") \
        .start()

    # --- SINK 2: Enriched Kafka Topic ---
    enriched_df = events_df.withColumn("processing_time", current_timestamp())
    query_kafka = enriched_df.select(expr("to_json(struct(*))").alias("value")) \
        .writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("topic", "enriched_activity") \
        .option("checkpointLocation", "/opt/spark/data/checkpoints/kafka_enriched") \
        .start()

    # --- SINK 3: Page View Counts (1 min tumbling) ---
    pv_counts = events_df.filter(col("event_type") == "page_view") \
        .groupBy(window("event_time", "1 minute"), "page_url") \
        .count().withColumnRenamed("count", "view_count")

    pv_final = pv_counts.select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("page_url"),
        col("view_count")
    )

    query_pv = pv_final.writeStream \
        .foreachBatch(lambda df, bid: write_upsert_generic(df, bid, "page_view_counts", ["window_start", "page_url"], ["view_count"])) \
        .outputMode("update") \
        .option("checkpointLocation", "/opt/spark/data/checkpoints/pv_counts") \
        .start()

    # --- SINK 4: Active Users (5 min sliding) ---
    active_users = events_df \
        .groupBy(window("event_time", "5 minutes", "1 minute")) \
        .agg(approx_count_distinct("user_id").alias("active_user_count"))
    
    au_final = active_users.select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("active_user_count")
    )

    query_au = au_final.writeStream \
        .foreachBatch(lambda df, bid: write_upsert_generic(df, bid, "active_users", ["window_start"], ["active_user_count"])) \
        .outputMode("update") \
        .option("checkpointLocation", "/opt/spark/data/checkpoints/active_users") \
        .start()

    # --- SINK 5: Session Duration (Stateful) ---
    # We calculate session duration by grouping by user and finding the difference between 
    # the 'session_start' timestamp and the 'session_end' timestamp.
    session_events = events_df.filter(col("event_type").isin("session_start", "session_end"))
    
    sessions_df = session_events \
        .groupBy("user_id") \
        .agg(
            spark_min(expr("case when event_type='session_start' then event_time end")).alias("session_start_time"),
            spark_max(expr("case when event_type='session_end' then event_time end")).alias("session_end_time")
        ) \
        .withColumn("session_duration_seconds", col("session_end_time").cast("long") - col("session_start_time").cast("long")) \
        .filter(col("session_duration_seconds").isNotNull())

    query_sessions = sessions_df.writeStream \
        .foreachBatch(lambda df, bid: write_upsert_generic(df, bid, "user_sessions", ["user_id"], ["session_end_time", "session_duration_seconds"])) \
        .outputMode("complete") \
        .option("checkpointLocation", "/opt/spark/data/checkpoints/sessions") \
        .start()

    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    process_pipeline()