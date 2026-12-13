import json
import pandas as pd
import redis

r = redis.Redis(
    host="127.0.0.1",
    port=6379,
    decode_responses=True,
    socket_connect_timeout=10,
    socket_timeout=30,
)

BATCH_SIZE = 2000


def load_reference_data(data_dir: str = "data"):
    # Fail fast if Redis container is stopped
    r.ping()

    customers = pd.read_csv(f"{data_dir}/customer_kyc.csv").to_dict("records")
    merchants = pd.read_csv(f"{data_dir}/merchant_categories.csv").to_dict("records")

    # 1. Load Customer KYC profiles in chunks of 2,000
    total_cust = len(customers)
    for start in range(0, total_cust, BATCH_SIZE):
        chunk = customers[start : start + BATCH_SIZE]
        mapping = {}
        for row in chunk:
            vpa = row["payer_vpa"]
            uid = row["user_id"]
            mapping[f"user_to_vpa:{uid}"] = vpa
            mapping[f"kyc:vpa:{vpa}"] = json.dumps({
                "user_id": uid,
                "home_h3": row["home_h3"],
                "account_age_days": int(row["account_age_days"]),
                "primary_device_id": row["primary_device_id"],
                "kyc_tier": row["kyc_tier"],
                "city": row["city"],
            })
        r.mset(mapping)
        print(f"Loaded {min(start + BATCH_SIZE, total_cust)}/{total_cust} customers...")

    # 2. Load Merchant risk levels in one MSET
    merchant_mapping = {
        f"merchant:{row['merchant_vpa']}": row["risk_level"] for row in merchants
    }
    if merchant_mapping:
        r.mset(merchant_mapping)

    print(f"Done! Stored {total_cust} customer profiles and {len(merchants)} merchants in Redis.")


if __name__ == "__main__":
    load_reference_data()