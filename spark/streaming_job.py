"""
Spark Streaming — Surveillance des urgences hospitalières
  - Consomme le topic Kafka 'urgences-events'
  - Calcule des agrégats par fenêtre glissante (60s, slide 30s)
  - Détecte les pics : count > +50% de la moyenne glissante (3 fenêtres)
  - Écrit dans PostgreSQL (agrégats + alertes)
  - Archive les données brutes dans MinIO (Parquet)
"""

import json
import logging
import os

import psycopg2
import psycopg2.extras
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ── Logging ────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# ── Variables d'environnement ─────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC             = os.environ.get("KAFKA_TOPIC", "urgences-events")

PG_HOST     = os.environ.get("POSTGRES_HOST",     "postgres")
PG_PORT     = os.environ.get("POSTGRES_PORT",     "5432")
PG_DB       = os.environ.get("POSTGRES_DB",       "hospital_db")
PG_USER     = os.environ.get("POSTGRES_USER",     "hospital_user")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "hospital_pass")

MINIO_ENDPOINT   = os.environ.get("MINIO_ENDPOINT",   "http://minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "minioadmin123")

WINDOW_DURATION_SEC  = int(os.environ.get("WINDOW_DURATION_SEC",  "60"))
SPIKE_THRESHOLD      = float(os.environ.get("SPIKE_THRESHOLD_RATIO", "1.5"))

# ── Schéma des événements JSON ────────────────────────────────────────────────
EVENT_SCHEMA = StructType([
    StructField("patient_id",    StringType(),    nullable=False),
    StructField("timestamp",     StringType(),    nullable=False),
    StructField("service",       StringType(),    nullable=False),
    StructField("severity",      IntegerType(),   nullable=False),
    StructField("age",           IntegerType(),   nullable=False),
    StructField("wait_time_min", IntegerType(),   nullable=True),
    StructField("status",        StringType(),    nullable=False),
])


# ── Utilitaires PostgreSQL ────────────────────────────────────────────────────
def get_pg_connection():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD,
        connect_timeout=10,
    )


def upsert_aggregates(rows):
    """Insère ou met à jour les agrégats de fenêtre dans PostgreSQL."""
    if not rows:
        return
    sql = """
        INSERT INTO window_aggregates
            (window_start, window_end, service, patient_count, avg_severity, avg_wait_time)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (window_start, service)
        DO UPDATE SET
            patient_count = EXCLUDED.patient_count,
            avg_severity  = EXCLUDED.avg_severity,
            avg_wait_time = EXCLUDED.avg_wait_time,
            computed_at   = NOW();
    """
    try:
        with get_pg_connection() as conn:
            with conn.cursor() as cur:
                psycopg2.extras.execute_batch(cur, sql, rows)
            conn.commit()
        logger.info(" %d agrégat(s) sauvegardé(s) dans PostgreSQL.", len(rows))
    except Exception as exc:
        logger.error(" Erreur upsert agrégats : %s", exc)


def insert_spike_alert(service, window_start, window_end, current_count, baseline_avg, ratio):
    """Insère une alerte de pic dans PostgreSQL."""
    sql = """
        INSERT INTO spike_alerts
            (service, window_start, window_end, current_count, baseline_avg, ratio)
        VALUES (%s, %s, %s, %s, %s, %s);
    """
    try:
        with get_pg_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (service, window_start, window_end,
                                  current_count, baseline_avg, ratio))
            conn.commit()
        logger.warning(
            "🚨 PIC détecté — service=%s count=%d baseline=%.1f ratio=%.2f",
            service, current_count, baseline_avg, ratio,
        )
    except Exception as exc:
        logger.error(" Erreur insertion alerte : %s", exc)


def insert_raw_events(rows):
    """Insère les événements bruts dans patient_events."""
    if not rows:
        return
    sql = """
        INSERT INTO patient_events
            (patient_id, timestamp, service, severity, age, wait_time_min, status)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT DO NOTHING;
    """
    try:
        with get_pg_connection() as conn:
            with conn.cursor() as cur:
                psycopg2.extras.execute_batch(cur, sql, rows)
            conn.commit()
    except Exception as exc:
        logger.error(" Erreur insertion patient_events : %s", exc)


# ── Récupère la baseline PostgreSQL pour la détection de pic ──────────────────
def get_baseline(service: str, current_window_start):
    """
    Retourne la moyenne des patient_count sur les 3 fenêtres précédentes
    pour ce service. Retourne None si pas assez de données.
    """
    sql = """
        SELECT AVG(patient_count) AS baseline
        FROM (
            SELECT patient_count
            FROM window_aggregates
            WHERE service = %s
              AND window_start < %s
            ORDER BY window_start DESC
            LIMIT 3
        ) sub;
    """
    try:
        with get_pg_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (service, current_window_start))
                row = cur.fetchone()
                if row and row[0] is not None:
                    return float(row[0])
    except Exception as exc:
        logger.error(" Erreur get_baseline : %s", exc)
    return None


# ── Fonction de traitement de chaque micro-batch ──────────────────────────────
def process_batch(batch_df, batch_id: int):
    """Appelée par Spark pour chaque micro-batch."""
    if batch_df.isEmpty():
        return

    rows = batch_df.collect()
    logger.info(" Batch #%d — %d événement(s) reçu(s).", batch_id, len(rows))

    # 1. Insérer les événements bruts dans PostgreSQL
    raw_rows = [
        (r.patient_id, r.event_time, r.service,
         r.severity, r.age, r.wait_time_min, r.status)
        for r in rows
    ]
    insert_raw_events(raw_rows)

    # 2. Agréger par service (sur cette fenêtre)
    from collections import defaultdict
    aggregates = defaultdict(lambda: {"count": 0, "severity_sum": 0, "wait_sum": 0, "wait_n": 0})
    window_start = window_end = None

    for r in rows:
        agg = aggregates[r.service]
        agg["count"]        += 1
        agg["severity_sum"] += r.severity
        if r.wait_time_min is not None:
            agg["wait_sum"] += r.wait_time_min
            agg["wait_n"]   += 1
        if window_start is None or r.event_time < window_start:
            window_start = r.event_time
        if window_end is None or r.event_time > window_end:
            window_end = r.event_time

    upsert_rows = []
    for service, agg in aggregates.items():
        avg_severity  = round(agg["severity_sum"] / agg["count"], 2)
        avg_wait      = round(agg["wait_sum"] / agg["wait_n"], 2) if agg["wait_n"] > 0 else None
        upsert_rows.append((window_start, window_end, service,
                            agg["count"], avg_severity, avg_wait))

        # 3. Détection de pic
        baseline = get_baseline(service, window_start)
        if baseline and baseline > 0:
            ratio = agg["count"] / baseline
            if ratio >= SPIKE_THRESHOLD:
                insert_spike_alert(service, window_start, window_end,
                                   agg["count"], baseline, ratio)

    upsert_aggregates(upsert_rows)


# ── Création de la SparkSession ───────────────────────────────────────────────
def create_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("HospitalSurveillance")
        .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoints")
        .config("spark.hadoop.fs.s3a.endpoint",            MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key",          MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key",          MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access",   "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ── Point d'entrée ────────────────────────────────────────────────────────────
def main():
    logger.info(" Démarrage du job Spark Streaming")
    spark = create_spark_session()

    # Lecture du stream Kafka
    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Parsing JSON
    parsed_df = (
        kafka_df
        .select(F.from_json(
            F.col("value").cast("string"),
            EVENT_SCHEMA,
        ).alias("data"))
        .select("data.*")
        .withColumn("event_time", F.to_timestamp(F.col("timestamp")))
        .filter(F.col("event_time").isNotNull())
        .filter(F.col("patient_id").isNotNull())
        .filter(F.col("service").isNotNull())
    )

    # 4. Archive dans MinIO (Parquet, partitionné par date)
    minio_query = (
        parsed_df
        .withColumn("date", F.to_date(F.col("event_time")))
        .writeStream
        .format("parquet")
        .option("path", "s3a://hospital-raw-data/events/")
        .option("checkpointLocation", "/tmp/checkpoints-minio")
        .partitionBy("date", "service")
        .trigger(processingTime="60 seconds")
        .start()
    )

    # 5. Traitement principal via foreachBatch
    main_query = (
        parsed_df
        .writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", "/tmp/checkpoints-main")
        .trigger(processingTime=f"{WINDOW_DURATION_SEC} seconds")
        .start()
    )

    logger.info(" Streams démarrés. En attente…")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
