"""
Generates a 1,000-row synthetic dataset in the PaySim schema.
Run once: python data/generate_sample.py
Output:  data/sample/transactions_sample.csv
"""

import csv
import random
import math
import os

random.seed(42)

TRANSACTION_TYPES = ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]
TYPE_WEIGHTS      = [0.20, 0.35, 0.10, 0.22, 0.13]   # mirrors PaySim distribution
HIGH_RISK_TYPES   = {"CASH_OUT", "TRANSFER"}
FRAUD_THRESHOLD   = 200_000.0

def _account_id(prefix="C"):
    return prefix + str(random.randint(1_000_000_000, 9_999_999_999))

def _round2(v):
    return round(v, 2)

rows = []
for i in range(1, 1001):
    step        = random.randint(1, 744)
    txn_type    = random.choices(TRANSACTION_TYPES, weights=TYPE_WEIGHTS, k=1)[0]
    amount      = _round2(random.uniform(1.0, 500_000.0))

    old_bal_orig = _round2(random.uniform(0.0, 1_000_000.0))
    if txn_type in ("CASH_IN", "PAYMENT"):
        new_bal_orig = _round2(old_bal_orig + amount)
    else:
        new_bal_orig = _round2(max(0.0, old_bal_orig - amount))

    dest_prefix  = "M" if txn_type == "PAYMENT" else "C"
    old_bal_dest = _round2(random.uniform(0.0, 500_000.0))
    if txn_type in ("CASH_IN", "TRANSFER"):
        new_bal_dest = _round2(old_bal_dest + amount)
    else:
        new_bal_dest = old_bal_dest   # merchants don't update in PaySim

    # Fraud: only on CASH_OUT / TRANSFER, amount > threshold, ~1.3% rate
    is_fraud = 0
    is_flagged = 0
    if txn_type in HIGH_RISK_TYPES and amount > FRAUD_THRESHOLD:
        is_fraud   = 1 if random.random() < 0.15 else 0
        is_flagged = 1 if (is_fraud and amount > FRAUD_THRESHOLD) else 0

    rows.append({
        "step":            step,
        "type":            txn_type,
        "amount":          amount,
        "nameOrig":        _account_id("C"),
        "oldbalanceOrg":   old_bal_orig,
        "newbalanceOrig":  new_bal_orig,
        "nameDest":        _account_id(dest_prefix),
        "oldbalanceDest":  old_bal_dest,
        "newbalanceDest":  new_bal_dest,
        "isFraud":         is_fraud,
        "isFlaggedFraud":  is_flagged,
    })

out_path = os.path.join(os.path.dirname(__file__), "sample", "transactions_sample.csv")
fieldnames = list(rows[0].keys())

with open(out_path, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)

fraud_count = sum(r["isFraud"] for r in rows)
print(f"Written {len(rows)} rows to {out_path}")
print(f"Fraud transactions: {fraud_count} ({fraud_count/len(rows)*100:.1f}%)")
print(f"Transaction types: { {t: sum(1 for r in rows if r['type']==t) for t in TRANSACTION_TYPES} }")
