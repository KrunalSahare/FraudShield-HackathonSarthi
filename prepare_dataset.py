import argparse
import os
import random
from datetime import datetime, timedelta, timezone

import h3
import pandas as pd
from faker import Faker

fake = Faker("en_IN")
Faker.seed(42)
random.seed(42)

UPI_HANDLES = ["@okaxis", "@oksbi", "@okicici", "@okhdfcbank", "@ybl", "@ibl", "@paytm"]
AGE_BANDS = ["18-24", "25-34", "35-44", "45-54", "55+"]

CITIES = [
    ("Mumbai", 19.0760, 72.8777),
    ("Pune", 18.5204, 73.8567),
    ("Bengaluru", 12.9716, 77.5946),
    ("Delhi", 28.7041, 77.1025),
    ("Hyderabad", 17.3850, 78.4867),
    ("Chennai", 13.0827, 80.2707),
    ("Kolkata", 22.5726, 88.3639),
    ("Ahmedabad", 23.0225, 72.5714),
]

MERCHANT_CATEGORIES = [
    ("5411", "Groceries & Supermarkets", "LOW"),
    ("5812", "Restaurants & Food Delivery", "LOW"),
    ("5541", "Fuel & EV Charging", "LOW"),
    ("4121", "Cab & Transit", "LOW"),
    ("5912", "Pharmacy & Healthcare", "LOW"),
    ("5732", "Electronics & Gadgets", "MEDIUM"),
    ("7995", "Online Gaming & Betting", "HIGH"),
    ("6051", "Crypto & Wallet Topup", "HIGH"),
    ("5944", "Jewelry & Bullion", "HIGH"),
]


def latlon_to_h3(lat: float, lon: float, res: int = 7) -> str:
    """Compatible with both h3 v4 (latlng_to_cell) and h3 v3 (geo_to_h3)."""
    if hasattr(h3, "latlng_to_cell"):
        return h3.latlng_to_cell(lat, lon, res)
    return h3.geo_to_h3(lat, lon, res)


def jitter(lat: float, lon: float, km: float = 6.0):
    deg = km / 111.0
    return round(lat + random.uniform(-deg, deg), 6), round(lon + random.uniform(-deg, deg), 6)


def iso_ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def build_datasets(paysim_path: str, output_dir: str, sample_rows: int):
    os.makedirs(output_dir, exist_ok=True)
    print(f"Reading PaySim dataset from {paysim_path}...")

    df = pd.read_csv(paysim_path)

    # Preserve 1.6% fraud ratio (matching the 1-2% hackathon spec)
    fraud_df = df[df["isFraud"] == 1]
    normal_df = df[df["isFraud"] == 0]

    target_fraud = min(len(fraud_df), max(500, int(sample_rows * 0.016)))
    target_normal = sample_rows - target_fraud

    sampled = pd.concat([
        fraud_df.sample(n=target_fraud, random_state=42),
        normal_df.sample(n=target_normal, random_state=42),
    ]).sort_values("step").reset_index(drop=True)

    # 1. Build Customer KYC Profiles using Faker
    unique_orig = sampled["nameOrig"].unique()
    customer_map = {}
    customers_list = []

    for idx, orig_id in enumerate(unique_orig, start=1):
        name = fake.name()
        clean_name = "".join(ch for ch in name.lower() if ch.isalnum())[:12]
        vpa = f"{clean_name}{idx}{random.choice(UPI_HANDLES)}"
        city, base_lat, base_lon = random.choice(CITIES)
        lat, lon = jitter(base_lat, base_lon, km=10.0)
        h3_home = latlon_to_h3(lat, lon, res=7)
        acc_age = random.randint(10, 2000)

        profile = {
            "user_id": f"USR_{idx:06d}",
            "orig_ref": orig_id,
            "payer_vpa": vpa,
            "full_name": name,
            "age_band": random.choices(AGE_BANDS, weights=[22, 38, 22, 12, 6])[0],
            "city": city,
            "lat": lat,
            "lon": lon,
            "home_h3": h3_home,
            "account_age_days": acc_age,
            "primary_device_id": f"DEV_{fake.bothify(text='??######').upper()}",
            "kyc_tier": "FULL" if acc_age > 60 else "MIN_KYC",
        }
        customer_map[orig_id] = profile
        customers_list.append(profile)

    # 2. Build Merchant Category List using Faker
    merchants_list = []
    merchant_vpas = []
    for idx in range(1, 301):
        mcc, category, risk = random.choice(MERCHANT_CATEGORIES)
        city, base_lat, base_lon = random.choice(CITIES)
        lat, lon = jitter(base_lat, base_lon, km=8.0)
        company = fake.company()
        slug = "".join(ch for ch in company.lower() if ch.isalnum())[:12]
        m_vpa = f"{slug}{idx}@okicici"
        merchant_vpas.append(m_vpa)
        merchants_list.append({
            "merchant_id": f"MER_{idx:04d}",
            "merchant_vpa": m_vpa,
            "merchant_name": company,
            "mcc": mcc,
            "category": category,
            "risk_level": risk,
            "city": city,
            "lat": lat,
            "lon": lon,
            "h3_index": latlon_to_h3(lat, lon, res=7),
        })

    # 3. Map PaySim Transactions to 90-Day UPI History + App Events
    now = datetime.now(timezone.utc)
    start_90d = now - timedelta(days=90)
    max_step = max(1, int(sampled["step"].max()))

    txns_out = []
    events_out = []
    all_customer_vpas = [c["payer_vpa"] for c in customers_list]

    for row_idx, row in sampled.iterrows():
        cust = customer_map[row["nameOrig"]]
        is_fraud = int(row["isFraud"])
        ps_type = row["type"]

        # Map PaySim step (hours) across 90 days
        offset_sec = int((row["step"] / max_step) * (90 * 86400)) + random.randint(0, 3599)
        txn_dt = start_90d + timedelta(seconds=offset_sec)

        # Map PaySim type to UPI channel & payee
        if ps_type in ("PAYMENT", "DEBIT"):
            channel = "QR"
            payee_vpa = random.choice(merchant_vpas)
        elif ps_type == "CASH_OUT":
            channel = "collect"
            payee_vpa = random.choice(all_customer_vpas)
        else:
            channel = "app"
            payee_vpa = random.choice(all_customer_vpas)

        # Cap/scale PaySim amounts realistically for UPI (INR 10 to 1,00,000)
        raw_amt = float(row["amount"])
        amount = round(min(max(raw_amt / 10.0, 15.0), 99500.0), 2)

        if is_fraud == 1:
            rogue_device = f"DEV_ROGUE_{row_idx % 900:03d}"
            # Impossible travel / far city jump 50% of the time, local ATO 50%
            if random.random() < 0.5:
                jump_city, j_lat, j_lon = random.choice(CITIES)
                lat, lon = jitter(j_lat, j_lon, km=3.0)
                ip_city = jump_city
            else:
                lat, lon = cust["lat"], cust["lon"]
                ip_city = cust["city"]

            device_id = rogue_device
            # Inject preceding suspicious app_events
            events_out.append({
                "user_id": cust["user_id"],
                "event": random.choice(["SIM_change", "OTP_fail"]),
                "device_id": rogue_device,
                "timestamp": iso_ts(txn_dt - timedelta(seconds=random.randint(40, 110))),
            })
            events_out.append({
                "user_id": cust["user_id"],
                "event": random.choice(["new_device", "password_reset"]),
                "device_id": rogue_device,
                "timestamp": iso_ts(txn_dt - timedelta(seconds=random.randint(10, 35))),
            })
        else:
            device_id = cust["primary_device_id"]
            ip_city = cust["city"]
            lat, lon = jitter(cust["lat"], cust["lon"], km=3.5)
            if random.random() < 0.30:
                events_out.append({
                    "user_id": cust["user_id"],
                    "event": "login",
                    "device_id": device_id,
                    "timestamp": iso_ts(txn_dt - timedelta(seconds=random.randint(5, 90))),
                })

        txns_out.append({
            "txn_id": f"TXN_{row_idx + 1:07d}",
            "payer_vpa": cust["payer_vpa"],
            "payee_vpa": payee_vpa,
            "amount": amount,
            "device_id": device_id,
            "ip_city": ip_city,
            "lat": lat,
            "lon": lon,
            "h3_index": latlon_to_h3(lat, lon, res=7),
            "channel": channel,
            "paysim_type": ps_type,
            "timestamp": iso_ts(txn_dt),
            "is_fraud": is_fraud,
        })

    pd.DataFrame(customers_list).to_csv(os.path.join(output_dir, "customer_kyc.csv"), index=False)
    pd.DataFrame(merchants_list).to_csv(os.path.join(output_dir, "merchant_categories.csv"), index=False)
    pd.DataFrame(txns_out).to_csv(os.path.join(output_dir, "historical_upi_txns_90d.csv"), index=False)
    pd.DataFrame(events_out).to_csv(os.path.join(output_dir, "historical_app_events_90d.csv"), index=False)

    print(f"Saved reference & 90-day training files to ./{output_dir}/:")
    print(f"  - customer_kyc.csv              ({len(customers_list)} rows)")
    print(f"  - merchant_categories.csv       ({len(merchants_list)} rows)")
    print(f"  - historical_upi_txns_90d.csv   ({len(txns_out)} rows, fraud={sum(t['is_fraud'] for t in txns_out)})")
    print(f"  - historical_app_events_90d.csv ({len(events_out)} rows)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build FraudShield reference & 90d files from PaySim + Faker + H3")
    parser.add_argument("--paysim", default="PS_20174392719_1491204439457_log.csv", help="Path to Kaggle PaySim CSV")
    parser.add_argument("--out", default="data", help="Output directory")
    parser.add_argument("--rows", type=int, default=60000, help="Number of 90-day transactions to build")
    args = parser.parse_args()

    build_datasets(args.paysim, args.out, args.rows)