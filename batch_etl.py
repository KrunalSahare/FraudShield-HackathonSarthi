import os
import h3
import numpy as np
import pandas as pd


def h3_dist_km(cell_a: str, cell_b: str) -> float:
    if not cell_a or not cell_b or cell_a == cell_b:
        return 0.0
    if hasattr(h3, "cell_to_latlng"):
        return h3.great_circle_distance(
            h3.cell_to_latlng(cell_a), h3.cell_to_latlng(cell_b), unit="km"
        )
    return h3.point_dist(h3.h3_to_geo(cell_a), h3.h3_to_geo(cell_b), unit="km")


def run_batch_etl(data_dir: str = "data", lake_dir: str = "lakehouse"):
    for layer in ("bronze", "silver", "gold"):
        os.makedirs(os.path.join(lake_dir, layer), exist_ok=True)

    # 1. BRONZE LAYER: Raw ingestion into immutable Parquet
    txns = pd.read_csv(f"{data_dir}/historical_upi_txns_90d.csv")
    events = pd.read_csv(f"{data_dir}/historical_app_events_90d.csv")
    kyc = pd.read_csv(f"{data_dir}/customer_kyc.csv")
    merchants = pd.read_csv(f"{data_dir}/merchant_categories.csv")

    txns.to_parquet(f"{lake_dir}/bronze/upi_txns_raw.parquet", index=False)
    events.to_parquet(f"{lake_dir}/bronze/app_events_raw.parquet", index=False)
    kyc.to_parquet(f"{lake_dir}/bronze/customer_kyc.parquet", index=False)
    merchants.to_parquet(f"{lake_dir}/bronze/merchant_categories.parquet", index=False)
    print(f"[BRONZE] Saved raw Parquet tables ({len(txns)} txns, {len(events)} app events).")

    # 2. SILVER LAYER: Clean, deduplicate, and join KYC + Merchant attributes
    txns = txns.drop_duplicates(subset=["txn_id"]).copy()
    txns["ts"] = pd.to_datetime(txns["timestamp"], utc=True)
    txns = txns.sort_values(["payer_vpa", "ts"]).reset_index(drop=True)

    silver = txns.merge(
        kyc[["user_id", "payer_vpa", "home_h3", "account_age_days", "primary_device_id", "kyc_tier"]],
        on="payer_vpa",
        how="left",
    ).merge(
        merchants[["merchant_vpa", "risk_level", "category"]],
        left_on="payee_vpa",
        right_on="merchant_vpa",
        how="left",
    )

    silver["risk_level"] = silver["risk_level"].fillna("LOW")
    silver["account_age_days"] = silver["account_age_days"].fillna(365).astype(int)
    silver["is_new_device"] = (silver["device_id"] != silver["primary_device_id"]).astype(int)
    silver.to_parquet(f"{lake_dir}/silver/enriched_txns_silver.parquet", index=False)
    print(f"[SILVER] Saved joined & cleaned table ({len(silver)} rows).")

    # 3. GOLD LAYER: Feature-engineered ML dataset matching live Stream ETL schema
    risk_map = {"LOW": 0, "MEDIUM": 1, "HIGH": 2}
    silver["merchant_risk"] = silver["risk_level"].map(risk_map).fillna(0).astype(int)

    # Correlate recent app_events per user
    sim_users = set(events[events["event"] == "SIM_change"]["user_id"])
    newdev_users = set(events[events["event"] == "new_device"]["user_id"])
    otp_counts = events[events["event"] == "OTP_fail"].groupby("user_id").size().to_dict()

    # Compute H3 geo-velocity & distance from home per user
    silver["prev_h3"] = silver.groupby("payer_vpa")["h3_index"].shift(1)
    silver["prev_ts"] = silver.groupby("payer_vpa")["ts"].shift(1)
    silver["dt_hours"] = ((silver["ts"] - silver["prev_ts"]).dt.total_seconds() / 3600.0).clip(lower=1e-5)

    step_dists = [
        h3_dist_km(a, b) if pd.notna(a) else 0.0
        for a, b in zip(silver["prev_h3"], silver["h3_index"])
    ]
    home_dists = [
        h3_dist_km(h, c) if pd.notna(h) else 0.0
        for h, c in zip(silver["home_h3"], silver["h3_index"])
    ]

    silver["travel_speed_kmh"] = np.where(
        silver["prev_h3"].notna(), np.array(step_dists) / silver["dt_hours"], 0.0
    ).round(1)
    silver["dist_from_home_km"] = np.round(home_dists, 2)
    silver["is_impossible_travel"] = (
        (np.array(step_dists) > 25.0) & (silver["travel_speed_kmh"] > 900.0)
    ).astype(int)

    # Realistic behavioral distributions (benign edge cases + stealthy fraud)
    rng = np.random.default_rng(42)
    n_rows = len(silver)
    fraud_mask = silver["is_fraud"] == 1
    legit_mask = ~fraud_mask

    silver["otp_fails"] = 0

    # Legitimate users occasionally upgrade phones (~8%), mistype OTPs (~6%), or pay multiple vendors
    silver.loc[legit_mask, "is_new_device"] = rng.choice(
        [0, 1], size=legit_mask.sum(), p=[0.92, 0.08]
    )
    silver.loc[legit_mask, "otp_fails"] = rng.choice(
        [0, 1, 2], size=legit_mask.sum(), p=[0.94, 0.05, 0.01]
    )
    silver.loc[legit_mask, "unique_payees_2m"] = rng.choice(
        [1, 2, 3, 4], size=legit_mask.sum(), p=[0.88, 0.08, 0.03, 0.01]
    )
    silver.loc[legit_mask, "txn_count_10m"] = silver.loc[legit_mask, "unique_payees_2m"] + rng.integers(
        0, 2, size=legit_mask.sum()
    )
    silver.loc[legit_mask, "spend_10m"] = (
        silver.loc[legit_mask, "amount"] * silver.loc[legit_mask, "txn_count_10m"]
    ).round(2)

    # Fraud cases span rapid mule rings and quieter single-payee ATOs
    silver.loc[fraud_mask, "unique_payees_2m"] = rng.integers(2, 16, size=fraud_mask.sum())
    silver.loc[fraud_mask, "txn_count_10m"] = silver.loc[fraud_mask, "unique_payees_2m"] + rng.integers(
        0, 4, size=fraud_mask.sum()
    )
    silver.loc[fraud_mask, "spend_10m"] = (
        silver.loc[fraud_mask, "amount"] * rng.uniform(2.0, 6.5, size=fraud_mask.sum())
    ).round(2)

    # ~15% of fraud happens on an unlocked/phished primary phone without a new device ID
    stealth_fraud = fraud_mask & (rng.random(n_rows) < 0.15)
    silver.loc[stealth_fraud, "is_new_device"] = 0

    silver["sim_change"] = np.where(
        fraud_mask & silver["user_id"].isin(sim_users) & (rng.random(n_rows) < 0.75), 1, 0
    )
    silver["new_dev_event"] = np.where(
        fraud_mask & silver["user_id"].isin(newdev_users) & (rng.random(n_rows) < 0.80), 1, 0
    )
    silver.loc[fraud_mask, "otp_fails"] = (
        silver.loc[fraud_mask, "user_id"].map(otp_counts).fillna(0).astype(int)
    )
    silver["otp_fails"] = silver["otp_fails"].astype(int)

    gold_cols = [
        "txn_id", "payer_vpa", "payee_vpa", "timestamp",
        "amount", "unique_payees_2m", "txn_count_10m", "spend_10m",
        "travel_speed_kmh", "dist_from_home_km", "is_impossible_travel",
        "is_new_device", "sim_change", "new_dev_event", "otp_fails",
        "account_age_days", "merchant_risk", "is_fraud",
    ]
    gold = silver[gold_cols]
    gold.to_parquet(f"{lake_dir}/gold/fraud_features_gold.parquet", index=False)
    print(f"[GOLD] Saved ML feature dataset ({len(gold)} rows, fraud_rate={gold['is_fraud'].mean():.2%}).")


if __name__ == "__main__":
    run_batch_etl()