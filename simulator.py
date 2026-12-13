import argparse
import json
import random
import threading
import time
from datetime import datetime, timezone

import h3
import pandas as pd
from confluent_kafka import Producer
from faker import Faker

fake = Faker("en_IN")

BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094"
TXN_TOPIC = "upi_txn"
EVENT_TOPIC = "app_event"


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def latlon_to_h3(lat: float, lon: float, res: int = 7) -> str:
    if hasattr(h3, "latlng_to_cell"):
        return h3.latlng_to_cell(lat, lon, res)
    return h3.geo_to_h3(lat, lon, res)


def build_producer() -> Producer:
    return Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "acks": "all",
        "linger.ms": 10,
        "batch.size": 65536,
        "compression.type": "lz4",
        "retries": 5,
    })


def launch_mule_ring_demo(producer: Producer, customers: list):
    """
    Demo Story Trigger:
    One stolen account triggers SIM_change + new_device, then fans money out
    to 15 new payees within 2 minutes (~105 seconds).
    """
    victim = random.choice(customers)
    rogue_device = f"DEV_STOLEN_{fake.bothify(text='??####').upper()}"

    print(f"\n[MULE RING STARTED] Victim: {victim['payer_vpa']} ({victim['user_id']})")

    for ev_name in ("SIM_change", "new_device"):
        ev_payload = {
            "user_id": victim["user_id"],
            "event": ev_name,
            "device_id": rogue_device,
            "timestamp": now_iso(),
        }
        producer.produce(
            EVENT_TOPIC,
            key=victim["user_id"].encode("utf-8"),
            value=json.dumps(ev_payload).encode("utf-8"),
        )
        producer.flush()
        time.sleep(1.5)

    # 15 distinct new mule payees created live with Faker
    for hop in range(1, 16):
        mule_vpa = f"mule.{fake.first_name().lower()}{random.randint(100,999)}@okaxis"
        lat = round(victim["lat"] + random.uniform(-0.02, 0.02), 6)
        lon = round(victim["lon"] + random.uniform(-0.02, 0.02), 6)

        txn_payload = {
            "txn_id": f"MULE_{int(time.time())}_{hop:02d}",
            "payer_vpa": victim["payer_vpa"],
            "payee_vpa": mule_vpa,
            "amount": round(random.uniform(22000, 49500), 2),
            "device_id": rogue_device,
            "ip_city": victim["city"],
            "lat": lat,
            "lon": lon,
            "channel": "app",
            "timestamp": now_iso(),
        }
        producer.produce(
            TXN_TOPIC,
            key=victim["payer_vpa"].encode("utf-8"),
            value=json.dumps(txn_payload).encode("utf-8"),
        )
        producer.poll(0)
        print(f"  -> Hop {hop}/15: {victim['payer_vpa']} -> {mule_vpa} | INR {txn_payload['amount']} | H3={latlon_to_h3(lat, lon)}")
        time.sleep(7.0)  # 15 * 7s = 105 seconds (< 2 minutes)

    producer.flush()
    print("[MULE RING FINISHED] All 15 mule transactions emitted.\n")


def run_live_stream(data_dir: str, rate: int, trigger_mule: bool):
    customers = pd.read_csv(f"{data_dir}/customer_kyc.csv").to_dict("records")
    merchants = pd.read_csv(f"{data_dir}/merchant_categories.csv").to_dict("records")
    hist_txns = pd.read_csv(f"{data_dir}/historical_upi_txns_90d.csv", usecols=["amount", "channel"]).to_dict("records")

    producer = build_producer()
    print(f"Loaded {len(customers)} Faker profiles & {len(hist_txns)} PaySim-shaped amounts.")
    print(f"Streaming live at ~{rate} events/s to Kafka ({BOOTSTRAP_SERVERS})...")

    if trigger_mule:
        threading.Thread(
            target=launch_mule_ring_demo,
            args=(producer, customers),
            daemon=True,
        ).start()

    seq = 0
    tick_sec = 0.05  # 20 ticks/sec
    per_tick = max(1, int(rate * tick_sec))

    try:
        while True:
            t0 = time.perf_counter()
            for _ in range(per_tick):
                seq += 1
                cust = customers[seq % len(customers)]
                template = hist_txns[seq % len(hist_txns)]

                # 75% upi_txn, 25% app_event
                if random.random() < 0.75:
                    is_fraud = random.random() < 0.015  # 1.5% background fraud
                    if template["channel"] == "QR":
                        payee_vpa = merchants[seq % len(merchants)]["merchant_vpa"]
                    else:
                        payee_vpa = customers[(seq + 17) % len(customers)]["payer_vpa"]

                    lat = round(cust["lat"] + random.uniform(-0.015, 0.015), 6)
                    lon = round(cust["lon"] + random.uniform(-0.015, 0.015), 6)

                    txn = {
                        "txn_id": f"LIVE_{int(time.time() * 1000)}_{seq}",
                        "payer_vpa": cust["payer_vpa"],
                        "payee_vpa": payee_vpa,
                        "amount": round(template["amount"] * random.uniform(4.5, 8.5), 2) if is_fraud else template["amount"],
                        "device_id": f"DEV_ANOM_{seq % 400:03d}" if is_fraud else cust["primary_device_id"],
                        "ip_city": cust["city"],
                        "lat": lat,
                        "lon": lon,
                        "channel": template["channel"],
                        "timestamp": now_iso(),
                    }
                    producer.produce(
                        TXN_TOPIC,
                        key=txn["payer_vpa"].encode("utf-8"),
                        value=json.dumps(txn).encode("utf-8"),
                    )
                else:
                    ev = {
                        "user_id": cust["user_id"],
                        "event": random.choices(
                            ["login", "OTP_fail", "SIM_change", "new_device", "password_reset"],
                            weights=[86, 7, 2, 3, 2],
                        )[0],
                        "device_id": cust["primary_device_id"],
                        "timestamp": now_iso(),
                    }
                    producer.produce(
                        EVENT_TOPIC,
                        key=ev["user_id"].encode("utf-8"),
                        value=json.dumps(ev).encode("utf-8"),
                    )

            producer.poll(0)
            elapsed = time.perf_counter() - t0
            if elapsed < tick_sec:
                time.sleep(tick_sec - elapsed)

    except KeyboardInterrupt:
        print("\nFlushing Kafka producer...")
    finally:
        producer.flush()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="FraudShield Live Stream Simulator")
    parser.add_argument("--data-dir", default="data", help="Directory containing generated KYC/PaySim files")
    parser.add_argument("--rate", type=int, default=300, help="Combined events/sec (use 5000 for stress test)")
    parser.add_argument("--mule-ring", action="store_true", help="Trigger 15-payee mule ring attack")
    args = parser.parse_args()

    run_live_stream(args.data_dir, args.rate, args.mule_ring)