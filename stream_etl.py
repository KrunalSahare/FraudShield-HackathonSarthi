import json
import os
import time
import warnings
from datetime import datetime

import h3
import joblib
import numpy as np
import pandas as pd
import redis
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

warnings.filterwarnings("ignore", category=UserWarning)

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "kafka-1:29092,kafka-2:29092")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/app/checkpoints")
MODEL_PATH = os.getenv("MODEL_PATH", "/app/models/fraud_model.joblib")

_MODEL_BUNDLE = None
_KYC_CACHE = {}
_MERCHANT_CACHE = {}
_USER_VPA_CACHE = {}

TXN_SCHEMA = StructType([
    StructField("txn_id", StringType()),
    StructField("payer_vpa", StringType()),
    StructField("payee_vpa", StringType()),
    StructField("amount", DoubleType()),
    StructField("device_id", StringType()),
    StructField("ip_city", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("channel", StringType()),
    StructField("timestamp", StringType()),
])

EVENT_SCHEMA = StructType([
    StructField("user_id", StringType()),
    StructField("event", StringType()),
    StructField("device_id", StringType()),
    StructField("timestamp", StringType()),
])


def get_model_bundle():
    global _MODEL_BUNDLE
    if _MODEL_BUNDLE is None and os.path.exists(MODEL_PATH):
        _MODEL_BUNDLE = joblib.load(MODEL_PATH)
        print(f"[AI] Loaded inline fraud model from {MODEL_PATH}")
    return _MODEL_BUNDLE


def to_h3(lat: float, lon: float, res: int = 7) -> str:
    if hasattr(h3, "latlng_to_cell"):
        return h3.latlng_to_cell(lat, lon, res)
    return h3.geo_to_h3(lat, lon, res)


def h3_dist_km(cell_a: str, cell_b: str) -> float:
    if not cell_a or not cell_b or cell_a == cell_b:
        return 0.0
    if hasattr(h3, "cell_to_latlng"):
        return h3.great_circle_distance(
            h3.cell_to_latlng(cell_a), h3.cell_to_latlng(cell_b), unit="km"
        )
    return h3.point_dist(h3.h3_to_geo(cell_a), h3.h3_to_geo(cell_b), unit="km")


def parse_epoch(ts_str: str) -> float:
    try:
        return datetime.fromisoformat(ts_str.replace("Z", "+00:00")).timestamp()
    except Exception:
        return time.time()


def explain_risk(
    unique_payees_2m: int,
    sim_change: int,
    new_dev_event: int,
    is_new_device: int,
    is_impossible_travel: int,
    travel_speed_kmh: float,
    otp_fails: int,
    amount: float,
) -> list:
    reasons = []
    if unique_payees_2m >= 4:
        reasons.append(f"Mule fan-out: {unique_payees_2m} payees in 2m")
    if sim_change == 1:
        reasons.append("Recent SIM_change")
    if new_dev_event == 1 or is_new_device == 1:
        reasons.append("Unrecognized device")
    if is_impossible_travel == 1:
        reasons.append(f"Impossible travel ({travel_speed_kmh} km/h)")
    if otp_fails >= 2:
        reasons.append(f"{otp_fails} OTP failures")
    if amount >= 25000:
        reasons.append(f"High value (INR {amount:,.0f})")
    return reasons or ["Normal behavioral baseline"]


def process_app_events(batch_df, batch_id: int):
    rows = batch_df.collect()
    if not rows:
        return

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    # Resolve any uncached user_id -> payer_vpa mappings
    missing_uids = [row["user_id"] for row in rows if row["user_id"] not in _USER_VPA_CACHE]
    if missing_uids:
        unique_missing = list(set(missing_uids))
        read_pipe = r.pipeline()
        for uid in unique_missing:
            read_pipe.get(f"user_to_vpa:{uid}")
        for uid, vpa in zip(unique_missing, read_pipe.execute()):
            if vpa:
                _USER_VPA_CACHE[uid] = vpa

    write_pipe = r.pipeline()
    write_pipe.incrby("metrics:total_events", len(rows))

    for row in rows:
        vpa = _USER_VPA_CACHE.get(row["user_id"])
        if not vpa:
            continue
        ev = row["event"]
        ato_key = f"ato:{vpa}"
        if ev == "SIM_change":
            write_pipe.hset(ato_key, mapping={"sim_change": 1, "rogue_device": row["device_id"]})
            write_pipe.expire(ato_key, 900)
        elif ev == "new_device":
            write_pipe.hset(ato_key, mapping={"new_device": 1, "rogue_device": row["device_id"]})
            write_pipe.expire(ato_key, 900)
        elif ev == "OTP_fail":
            write_pipe.hincrby(ato_key, "otp_fails", 1)
            write_pipe.expire(ato_key, 900)
        elif ev == "password_reset":
            write_pipe.hset(ato_key, "password_reset", 1)
            write_pipe.expire(ato_key, 900)

    write_pipe.execute()


def process_upi_txns(batch_df, batch_id: int):
    t_start = time.perf_counter()
    rows = batch_df.collect()
    if not rows:
        return

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    bundle = get_model_bundle()

    # 1. Populate local cache for any unseen KYC / Merchant records
    missing_payers = list({row["payer_vpa"] for row in rows if row["payer_vpa"] not in _KYC_CACHE})
    missing_payees = list({row["payee_vpa"] for row in rows if row["payee_vpa"] not in _MERCHANT_CACHE})
    if missing_payers or missing_payees:
        cache_pipe = r.pipeline()
        for p in missing_payers:
            cache_pipe.get(f"kyc:vpa:{p}")
        for m in missing_payees:
            cache_pipe.get(f"merchant:{m}")
        cache_res = cache_pipe.execute()
        for p, raw in zip(missing_payers, cache_res[: len(missing_payers)]):
            _KYC_CACHE[p] = json.loads(raw) if raw else None
        for m, risk in zip(missing_payees, cache_res[len(missing_payers) :]):
            _MERCHANT_CACHE[m] = risk or "LOW"

    # 2. Single pipelined Redis round-trip for dynamic state & rolling windows
    pipe = r.pipeline()
    parsed_rows = []
    for row in rows:
        payer = row["payer_vpa"]
        payee = row["payee_vpa"]
        epoch = parse_epoch(row["timestamp"])
        current_h3 = to_h3(row["lat"], row["lon"], res=7)
        parsed_rows.append((row, epoch, current_h3))

        # Dynamic reads
        pipe.get(f"geo:{payer}")
        pipe.hgetall(f"ato:{payer}")

        # 2-minute rolling unique payees
        p2m_key = f"payees_2m:{payer}"
        pipe.zadd(p2m_key, {payee: epoch})
        pipe.zremrangebyscore(p2m_key, "-inf", epoch - 120.0)
        pipe.zcard(p2m_key)
        pipe.expire(p2m_key, 300)

        # 10-minute rolling velocity
        t10m_key = f"txns_10m:{payer}"
        pipe.zadd(t10m_key, {f"{row['txn_id']}:{row['amount']}": epoch})
        pipe.zremrangebyscore(t10m_key, "-inf", epoch - 600.0)
        pipe.zrange(t10m_key, 0, -1)
        pipe.expire(t10m_key, 900)

        # Update latest H3 cell
        pipe.setex(f"geo:{payer}", 86400, json.dumps({"h3": current_h3, "ts": epoch}))

    pipe_results = pipe.execute()

    # 3. Assemble 2D NumPy feature matrix directly (fast vectorized input)
    n = len(parsed_rows)
    X_mat = np.zeros((n, 13), dtype=np.float64)
    risk_map = {"LOW": 0, "MEDIUM": 1, "HIGH": 2}

    for idx, (row, epoch, current_h3) in enumerate(parsed_rows):
        chunk = pipe_results[idx * 11 : (idx + 1) * 11]
        geo_raw = chunk[0]
        ato = chunk[1]
        unique_payees_2m = int(chunk[4])
        recent_txns_10m = chunk[8]

        txn_count_10m = len(recent_txns_10m)
        spend_10m = sum(float(item.split(":")[1]) for item in recent_txns_10m)

        kyc = _KYC_CACHE.get(row["payer_vpa"]) or {
            "home_h3": current_h3,
            "account_age_days": 365,
            "primary_device_id": row["device_id"],
        }

        travel_speed_kmh = 0.0
        is_impossible_travel = 0
        if geo_raw:
            prev_geo = json.loads(geo_raw)
            if prev_geo["h3"] != current_h3:
                dist_km = h3_dist_km(prev_geo["h3"], current_h3)
                elapsed_hrs = max((epoch - prev_geo["ts"]) / 3600.0, 1e-5)
                travel_speed_kmh = round(dist_km / elapsed_hrs, 1)
                if dist_km > 25.0 and travel_speed_kmh > 900.0:
                    is_impossible_travel = 1

        dist_home = round(h3_dist_km(kyc["home_h3"], current_h3), 2)
        is_new_dev = 1 if row["device_id"] != kyc["primary_device_id"] else 0
        sim_change = int(ato.get("sim_change", 0))
        new_dev_ev = int(ato.get("new_device", 0))
        otp_fails = int(ato.get("otp_fails", 0))
        merch_risk = risk_map.get(_MERCHANT_CACHE.get(row["payee_vpa"], "LOW"), 0)

        X_mat[idx] = [
            float(row["amount"]),
            unique_payees_2m,
            txn_count_10m,
            round(spend_10m, 2),
            travel_speed_kmh,
            dist_home,
            is_impossible_travel,
            is_new_dev,
            sim_change,
            new_dev_ev,
            otp_fails,
            int(kyc["account_age_days"]),
            merch_risk,
        ]

    # 4. Inline AI Scoring (< 500 ms target)
    ai_t0 = time.perf_counter()
    if bundle is not None:
        X_df = pd.DataFrame(X_mat, columns=bundle["features"])
        probs = bundle["model"].predict_proba(X_df)[:, 1]
    else:
        probs = np.where((X_mat[:, 1] >= 4) | (X_mat[:, 8] == 1) | (X_mat[:, 6] == 1), 0.92, 0.03)
    ai_ms = round((time.perf_counter() - ai_t0) * 1000, 2)

    # 5. Classify decisions & stream sample + all alerts to Redis Streams
    out_pipe = r.pipeline()
    held_or_blocked = 0
    now_ms = int(time.time() * 1000)

    for idx, ((row, epoch, current_h3), prob) in enumerate(zip(parsed_rows, probs)):
        f = X_mat[idx]
        score = round(float(prob), 4)
        if f[1] >= 5 and score < 0.85:
            score = max(score, 0.88)

        if score >= 0.85:
            decision = "BLOCK"
        elif score >= 0.55:
            decision = "HOLD"
        else:
            decision = "APPROVE"

        is_risky = decision in ("HOLD", "BLOCK")
        if is_risky:
            held_or_blocked += 1

        # Push all risky events + 10% sample of approved events to UI stream so Redis never bloats at 5k ev/s
        if is_risky or (idx % 10 == 0):
            event_ms = int(epoch * 1000)
            record = {
                "txn_id": row["txn_id"],
                "payer_vpa": row["payer_vpa"],
                "payee_vpa": row["payee_vpa"],
                "amount": row["amount"],
                "channel": row["channel"],
                "ip_city": row["ip_city"],
                "current_h3": current_h3,
                "timestamp": row["timestamp"],
                "event_ms": event_ms,
                "scored_at_ms": now_ms,
                "ai_ms": ai_ms,
                "risk_score": score,
                "decision": decision,
                "unique_payees_2m": int(f[1]),
                "reasons": explain_risk(
                    int(f[1]), int(f[8]), int(f[9]), int(f[7]),
                    int(f[6]), float(f[4]), int(f[10]), float(f[0])
                ) if is_risky else ["Normal behavioral baseline"],
            }
            payload_str = json.dumps(record)
            out_pipe.xadd("stream:scored_txns", {"data": payload_str}, maxlen=5000, approximate=True)
            if is_risky:
                out_pipe.setex(f"scored:{row['txn_id']}", 3600, payload_str)
                out_pipe.xadd("stream:hot_alerts", {"data": payload_str}, maxlen=2000, approximate=True)

    batch_ms = round((time.perf_counter() - t_start) * 1000, 2)
    out_pipe.incrby("metrics:total_events", n)
    out_pipe.incrby("metrics:held_blocked_total", held_or_blocked)
    out_pipe.set("metrics:ai_last_ms", ai_ms)
    out_pipe.set("metrics:batch_last_ms", batch_ms)
    out_pipe.execute()


def main():
    spark = (
        SparkSession.builder.appName("FraudShield-StreamETL-AI")
        .config("spark.sql.shuffle.partitions", "6")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    get_model_bundle()

    raw_events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", "app_event")
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 2500)
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed_events = raw_events.select(
        from_json(col("value").cast("string"), EVENT_SCHEMA).alias("d")
    ).select("d.*")

    raw_txns = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", "upi_txn")
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 2500)
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed_txns = raw_txns.select(
        from_json(col("value").cast("string"), TXN_SCHEMA).alias("d")
    ).select("d.*")

    parsed_events.writeStream.foreachBatch(process_app_events).option(
        "checkpointLocation", f"{CHECKPOINT_DIR}/app_event"
    ).trigger(processingTime="200 milliseconds").start()

    parsed_txns.writeStream.foreachBatch(process_upi_txns).option(
        "checkpointLocation", f"{CHECKPOINT_DIR}/upi_txn"
    ).trigger(processingTime="200 milliseconds").start()

    print("Spark Stream ETL + Inline AI Scoring active (maxOffsetsPerTrigger=2500)...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()