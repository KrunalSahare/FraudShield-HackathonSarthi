import argparse
import json
import multiprocessing as mp
import random
import subprocess
import time
from datetime import datetime, timezone

import pandas as pd
import redis
from confluent_kafka import Producer

BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094"


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def producer_worker(
    worker_id: int,
    data_dir: str,
    worker_rate: int,
    duration_sec: int,
    acked_counter,
):
    customers = pd.read_csv(f"{data_dir}/customer_kyc.csv").to_dict("records")
    merchants = pd.read_csv(f"{data_dir}/merchant_categories.csv").to_dict("records")

    local_acks = 0

    def delivery_cb(err, msg):
        nonlocal local_acks
        if err is None:
            local_acks += 1

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "acks": "all",
        "linger.ms": 15,
        "batch.size": 131072,
        "compression.type": "lz4",
        "retries": 10,
        "retry.backoff.ms": 100,
    })

    # Spread across ALL 60,000 customers with fixed favorite merchants so legit users don't look like mule rings
    txn_pool = []
    ev_pool = []
    num_cust = len(customers)
    num_merch = len(merchants)

    for i in range(15000):
        c_idx = (worker_id * 15000 + i) % num_cust
        c = customers[c_idx]
        m = merchants[c_idx % num_merch]
        is_fraud = (i % 65 == 0)  # ~1.54% fraud rate
        txn_pool.append((
            c["payer_vpa"].encode("utf-8"),
            {
                "payer_vpa": c["payer_vpa"],
                "payee_vpa": f"mule.{i}@okaxis" if is_fraud else m["merchant_vpa"],
                "amount": round(random.uniform(25000, 48000), 2) if is_fraud else round(random.uniform(80, 3500), 2),
                "device_id": f"DEV_STRESS_{i % 300}" if is_fraud else c["primary_device_id"],
                "ip_city": c["city"],
                "lat": c["lat"],
                "lon": c["lon"],
                "channel": "app" if is_fraud else "QR",
            },
        ))
        ev_pool.append((
            c["user_id"].encode("utf-8"),
            {
                "user_id": c["user_id"],
                "event": "SIM_change" if is_fraud else "login",
                "device_id": c["primary_device_id"],
            },
        ))

    tick = 0.05
    per_tick = max(1, int(worker_rate * tick))
    end_time = time.perf_counter() + duration_sec
    seq = 0

    while time.perf_counter() < end_time:
        t0 = time.perf_counter()
        ts = now_iso()
        for _ in range(per_tick):
            seq += 1
            if seq % 4 != 0:  # 75% upi_txn
                key_b, base = txn_pool[seq % len(txn_pool)]
                payload = dict(base, txn_id=f"STRESS_W{worker_id}_{seq}", timestamp=ts)
                producer.produce(
                    "upi_txn",
                    key=key_b,
                    value=json.dumps(payload).encode("utf-8"),
                    on_delivery=delivery_cb,
                )
            else:  # 25% app_event
                key_b, base = ev_pool[seq % len(ev_pool)]
                payload = dict(base, timestamp=ts)
                producer.produce(
                    "app_event",
                    key=key_b,
                    value=json.dumps(payload).encode("utf-8"),
                    on_delivery=delivery_cb,
                )

        producer.poll(0)
        if local_acks >= 500:
            with acked_counter.get_lock():
                acked_counter.value += local_acks
            local_acks = 0

        elapsed = time.perf_counter() - t0
        if elapsed < tick:
            time.sleep(tick - elapsed)

    producer.flush(15)
    if local_acks > 0:
        with acked_counter.get_lock():
            acked_counter.value += local_acks


def main():
    parser = argparse.ArgumentParser(description="FraudShield 5,000 events/s & Chaos Audit")
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--rate", type=int, default=5200, help="Target combined events/s")
    parser.add_argument("--duration", type=int, default=600, help="Duration in seconds (600 = 10 mins)")
    parser.add_argument("--workers", type=int, default=4, help="Parallel producer processes")
    parser.add_argument("--auto-kill-broker", action="store_true", help="Automatically stop/start kafka-2 mid-run")
    args = parser.parse_args()

    r = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True)
    start_redis_total = int(r.get("metrics:total_events") or 0)
    acked_counter = mp.Value("L", 0)

    per_worker_rate = args.rate // args.workers
    print(f"Starting {args.workers} producer workers (~{per_worker_rate} ev/s each = ~{args.rate} ev/s) for {args.duration}s...")

    procs = [
        mp.Process(
            target=producer_worker,
            args=(w, args.data_dir, per_worker_rate, args.duration, acked_counter),
        )
        for w in range(args.workers)
    ]
    for p in procs:
        p.start()

    t_start = time.perf_counter()
    prev_acked = 0
    prev_t = t_start
    killed = False
    restarted = False

    while any(p.is_alive() for p in procs):
        time.sleep(5.0)
        now = time.perf_counter()
        elapsed = int(now - t_start)
        cur_acked = acked_counter.value
        inst_rate = (cur_acked - prev_acked) / (now - prev_t)
        prev_acked = cur_acked
        prev_t = now

        ai_ms = r.get("metrics:ai_last_ms") or "0"
        batch_ms = r.get("metrics:batch_last_ms") or "0"
        print(f"[{elapsed:3d}s / {args.duration}s] Produced={cur_acked:,} | Rate={inst_rate:,.0f} ev/s | AI={ai_ms}ms | SparkBatch={batch_ms}ms")

        if args.auto_kill_broker and elapsed >= 45 and not killed:
            print("\n[CHAOS TEST] Killing kafka-2 live (`docker stop kafka-2`)...")
            subprocess.run(["docker", "stop", "kafka-2"], check=False)
            killed = True

        if args.auto_kill_broker and elapsed >= 90 and killed and not restarted:
            print("\n[CHAOS RECOVERY] Restarting kafka-2 (`docker start kafka-2`)...")
            subprocess.run(["docker", "start", "kafka-2"], check=False)
            restarted = True

    for p in procs:
        p.join()

    total_acked = acked_counter.value
    print("\nWaiting for Spark micro-batches to drain remaining queue...")
    for _ in range(20):
        time.sleep(1.0)
        processed_delta = int(r.get("metrics:total_events") or 0) - start_redis_total
        if processed_delta >= total_acked:
            break

    end_redis_total = int(r.get("metrics:total_events") or 0)
    processed_delta = end_redis_total - start_redis_total
    diff = max(0, total_acked - processed_delta)

    print("\n=== BENCHMARK & ZERO-DATA-LOSS AUDIT ===")
    print(f"Total Kafka-Acknowledged Events : {total_acked:,}")
    print(f"Total Redis-Processed Events    : {processed_delta:,}")
    print(f"Unaccounted / Lost Messages     : {diff}")


if __name__ == "__main__":
    main()