import os
import time
import joblib
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import classification_report, roc_auc_score
from sklearn.model_selection import train_test_split

FEATURE_COLS = [
    "amount",
    "unique_payees_2m",
    "txn_count_10m",
    "spend_10m",
    "travel_speed_kmh",
    "dist_from_home_km",
    "is_impossible_travel",
    "is_new_device",
    "sim_change",
    "new_dev_event",
    "otp_fails",
    "account_age_days",
    "merchant_risk",
]


def train_and_evaluate(gold_path: str = "lakehouse/gold/fraud_features_gold.parquet"):
    df = pd.read_parquet(gold_path)

    # Merge human-in-the-loop analyst feedback labels before splitting & training
    feedback_file = os.path.join("lakehouse", "feedback", "analyst_labels.parquet")
    if os.path.exists(feedback_file):
        fb_df = pd.read_parquet(feedback_file)
        if "ground_truth_fraud" in fb_df.columns and not fb_df.empty:
            fb_df["is_fraud"] = fb_df["ground_truth_fraud"].astype(int)
            for col in FEATURE_COLS:
                if col not in fb_df.columns:
                    fb_df[col] = 0
            keep_cols = (["txn_id"] if "txn_id" in df.columns and "txn_id" in fb_df.columns else []) + FEATURE_COLS + ["is_fraud"]
            df = pd.concat([df[keep_cols], fb_df[keep_cols]], ignore_index=True)
            if "txn_id" in df.columns:
                df = df.drop_duplicates(subset=["txn_id"], keep="last")
            print(f"Merged {len(fb_df)} analyst feedback labels into training dataset.")

    X = df[FEATURE_COLS]
    y = df["is_fraud"]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )

    model = HistGradientBoostingClassifier(
        max_iter=150,
        learning_rate=0.08,
        max_depth=6,
        class_weight="balanced",
        random_state=42,
    )
    model.fit(X_train, y_train)

    preds = model.predict(X_test)
    probs = model.predict_proba(X_test)[:, 1]

    print("=== Offline Fraud Model Evaluation ===")
    print(f"ROC-AUC Score: {roc_auc_score(y_test, probs):.4f}")
    print(classification_report(y_test, preds, digits=4))

    # Benchmark inference speed (must be well under 500 ms target)
    sample_row = X_test.iloc[:1]
    t0 = time.perf_counter()
    for _ in range(100):
        model.predict_proba(sample_row)
    avg_ms = ((time.perf_counter() - t0) / 100) * 1000
    print(f"Single-event AI inference latency: {avg_ms:.2f} ms (Target: < 500 ms)")

    os.makedirs("models", exist_ok=True)
    artifact = {"model": model, "features": FEATURE_COLS}
    joblib.dump(artifact, "models/fraud_model.joblib")
    print("Saved trained model to models/fraud_model.joblib")


if __name__ == "__main__":
    train_and_evaluate()