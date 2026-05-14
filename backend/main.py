"""
Financial Analytics Backend - FastAPI + Pandas
Handles CSV upload, analytics, ML anomaly detection, and advisor endpoints.
Optimized for Banking_Transactions_USA_2023_2024 dataset format.
"""

import os
import sys
import io
import json
import math
import warnings
from io import BytesIO
from datetime import datetime
from typing import Optional, List, Dict, Any

warnings.filterwarnings("ignore")

# UTF-8 stdout fix (prevents Unicode crash on Windows cp1252)
if sys.stdout.encoding and sys.stdout.encoding.lower() not in ("utf-8", "utf-8-sig"):
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding="utf-8", errors="replace")

import pandas as pd
import numpy as np
import uvicorn
from fastapi import FastAPI, UploadFile, File, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

SPARK_AVAILABLE = False
spark = None
try:
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[*]").appName("FinancialAnalytics").getOrCreate()
    SPARK_AVAILABLE = True
    print("[INFO] PySpark available. Spark engine enabled.")
except Exception:
    spark = None
    SPARK_AVAILABLE = False
    print("[INFO] Using pandas engine (PySpark unavailable).")

# ═══════════════════════════════════════════════════════════════════════════════
# APP SETUP
# ═══════════════════════════════════════════════════════════════════════════════

app = FastAPI(title="Financial Analytics API", version="2.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

SCRIPT_DIR   = os.path.dirname(os.path.abspath(__file__))
FRONTEND_DIR = os.path.join(SCRIPT_DIR, "..", "frontend")
DATA_DIR     = os.path.join(SCRIPT_DIR, "..", "data")
os.makedirs(DATA_DIR, exist_ok=True)

if os.path.exists(FRONTEND_DIR):
    app.mount("/static", StaticFiles(directory=FRONTEND_DIR), name="static")

# In-memory store
_store: Dict[str, Any] = {
    "df": None,
    "records": 0,
    "columns": [],
    "filename": "",
}


def _set_store_from_df(df: pd.DataFrame, filename: str = "") -> None:
    _store["df"]       = df
    _store["records"]  = len(df)
    _store["columns"]  = df.columns.tolist()
    _store["filename"] = filename


def _ensure_spark(engine: str) -> bool:
    if engine == "spark" and not SPARK_AVAILABLE:
        raise HTTPException(503, "Spark engine is unavailable. Install PySpark and Java to enable it.")
    return engine == "spark"


def _spark_rdd_from_df(df: pd.DataFrame):
    if not SPARK_AVAILABLE or spark is None:
        raise RuntimeError("Spark engine is unavailable.")
    return spark.createDataFrame(df).rdd


def _spark_dashboard(df: pd.DataFrame) -> dict:
    rdd = _spark_rdd_from_df(df)
    if "status" in df.columns:
        rdd = rdd.filter(lambda row: getattr(row, "status", "") == "Success")
    income = rdd.filter(lambda row: getattr(row, "type", "") == "income").map(lambda row: float(getattr(row, "amount_abs", 0) or 0)).sum() or 0.0
    expense = rdd.filter(lambda row: getattr(row, "type", "") == "expense").map(lambda row: float(getattr(row, "amount_abs", 0) or 0)).sum() or 0.0
    return {
        "total_income":  round(float(income), 2),
        "total_expense": round(float(expense), 2),
        "net_balance":   round(float(income - expense), 2),
        "engine": "spark",
    }


def _spark_category(df: pd.DataFrame) -> dict:
    rdd = _spark_rdd_from_df(df).filter(lambda row: getattr(row, "type", "") == "expense")
    totals = (
        rdd
        .map(lambda row: (str(getattr(row, "category", "Other") or "Other"), float(getattr(row, "amount_abs", 0) or 0)))
        .reduceByKey(lambda a, b: a + b)
        .sortBy(lambda pair: -pair[1])
        .collect()
    )
    return {
        "categories": [pair[0] for pair in totals],
        "amounts":    [round(float(pair[1]), 2) for pair in totals],
        "engine": "spark",
    }


def _spark_cashflow(df: pd.DataFrame) -> dict:
    rdd = _spark_rdd_from_df(df)
    if "status" in df.columns:
        rdd = rdd.filter(lambda row: getattr(row, "status", "") == "Success")
    totals = (
        rdd
        .map(lambda row: ((str(getattr(row, "month", "")), str(getattr(row, "type", ""))), float(getattr(row, "amount_abs", 0) or 0)))
        .reduceByKey(lambda a, b: a + b)
        .collect()
    )
    summary = {}
    for (month, tx_type), amount in totals:
        summary.setdefault(month, {})[tx_type] = float(amount)
    months = sorted(summary.keys())
    return {
        "months":   months,
        "income":   [round(float(summary[m].get("income", 0.0)), 2) for m in months],
        "expenses": [round(float(summary[m].get("expense", 0.0)), 2) for m in months],
        "engine": "spark",
    }


def _spark_payment_methods(df: pd.DataFrame) -> dict:
    if "payment_method" not in df.columns:
        return {"methods": [], "amounts": [], "engine": "spark"}
    totals = (
        _spark_rdd_from_df(df)
        .map(lambda row: (str(getattr(row, "payment_method", "Unknown") or "Unknown"), float(getattr(row, "amount_abs", 0) or 0)))
        .reduceByKey(lambda a, b: a + b)
        .sortBy(lambda pair: -pair[1])
        .collect()
    )
    return {
        "methods": [pair[0] for pair in totals],
        "amounts": [round(float(pair[1]), 2) for pair in totals],
        "engine": "spark",
    }


def _spark_city_spending(df: pd.DataFrame) -> dict:
    if "city" not in df.columns:
        return {"cities": [], "amounts": [], "engine": "spark"}
    totals = (
        _spark_rdd_from_df(df)
        .filter(lambda row: getattr(row, "type", "") == "expense")
        .map(lambda row: (str(getattr(row, "city", "Unknown") or "Unknown"), float(getattr(row, "amount_abs", 0) or 0)))
        .reduceByKey(lambda a, b: a + b)
        .sortBy(lambda pair: -pair[1])
        .take(10)
    )
    return {
        "cities":  [pair[0] for pair in totals],
        "amounts": [round(float(pair[1]), 2) for pair in totals],
        "engine": "spark",
    }


def _spark_fraud_stats(df: pd.DataFrame) -> dict:
    if "fraud_flag" not in df.columns:
        return {"fraud_count": 0, "normal_count": len(df), "fraud_amount": 0, "fraud_pct": 0.0, "engine": "spark"}
    rdd = _spark_rdd_from_df(df)
    fraud_rdd = rdd.filter(lambda row: str(getattr(row, "fraud_flag", "")).lower() == "yes")
    normal_rdd = rdd.filter(lambda row: str(getattr(row, "fraud_flag", "")).lower() != "yes")
    fraud_count = int(fraud_rdd.count())
    normal_count = int(normal_rdd.count())
    fraud_amount = float(fraud_rdd.map(lambda row: float(getattr(row, "amount_abs", 0) or 0)).sum() or 0.0)
    return {
        "fraud_count": fraud_count,
        "normal_count": normal_count,
        "fraud_amount": round(fraud_amount, 2),
        "fraud_pct": round(float(fraud_count / max(len(df), 1) * 100), 1),
        "engine": "spark",
    }


def _spark_status(df: pd.DataFrame) -> dict:
    if "status" not in df.columns:
        return {"statuses": [], "counts": [], "engine": "spark"}
    totals = (
        _spark_rdd_from_df(df)
        .map(lambda row: (str(getattr(row, "status", "Unknown")), 1))
        .reduceByKey(lambda a, b: a + b)
        .sortBy(lambda pair: -pair[1])
        .collect()
    )
    return {
        "statuses": [pair[0] for pair in totals],
        "counts":   [int(pair[1]) for pair in totals],
        "engine":   "spark",
    }


def _spark_summary(df: pd.DataFrame) -> dict:
    dashboard = _spark_dashboard(df)
    fraud = _spark_fraud_stats(df)
    category = _spark_category(df)
    income = dashboard["total_income"]
    expense = dashboard["total_expense"]
    net = income - expense
    ratio = (expense / income * 100) if income > 0 else 0.0
    savings = ((income - expense) / income * 100) if income > 0 else 0.0
    return {
        "total_income": round(float(income), 2),
        "total_expense": round(float(expense), 2),
        "net_balance": round(float(net), 2),
        "expense_ratio": round(float(ratio), 1),
        "savings_rate": round(float(savings), 1),
        "n_transactions": int(_store["records"]),
        "top_category": category["categories"][0] if category["categories"] else "N/A",
        "fraud_count": fraud["fraud_count"],
        "fraud_pct": fraud["fraud_pct"],
        "engine": "spark",
    }


# ═══════════════════════════════════════════════════════════════════════════════
# CSV PARSING UTILITIES
# ═══════════════════════════════════════════════════════════════════════════════

INFLOW_KEYWORDS  = {"credit", "income", "inflow", "deposit", "salary",
                    "refund", "interest", "cashback", "bonus", "received"}
OUTFLOW_KEYWORDS = {"debit", "expense", "outflow", "withdrawal", "purchase",
                    "payment", "bill", "rent", "emi", "fee", "sent"}


def classify_type(val: str, amount: float) -> str:
    v = str(val).lower().strip()
    if any(k in v for k in INFLOW_KEYWORDS):
        return "income"
    if any(k in v for k in OUTFLOW_KEYWORDS):
        return "expense"
    return "income" if amount >= 0 else "expense"


def normalize_df(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize any CSV format into standard columns: date, amount, amount_abs, type, category, month."""
    df = df.copy()
    # Normalize column names for lookup (keep originals too)
    df.columns = df.columns.str.strip()
    lower_cols = {c.lower().replace(" ", "_").replace("/", "_"): c for c in df.columns}

    def find(*keys) -> Optional[str]:
        for k in keys:
            if k in lower_cols:
                return lower_cols[k]
        return None

    # ── Amount ────────────────────────────────────────────────────────────────
    amount_col = find("transaction_amount", "amount", "txn_amount", "amt")
    if amount_col is None:
        # Try debit/credit pair
        debit_col  = find("debit")
        credit_col = find("credit")
        if debit_col or credit_col:
            df["_amount"] = (
                pd.to_numeric(df.get(credit_col, pd.Series([0]*len(df))), errors="coerce").fillna(0) -
                pd.to_numeric(df.get(debit_col,  pd.Series([0]*len(df))), errors="coerce").fillna(0)
            )
            amount_col = "_amount"
        else:
            raise ValueError("CSV must have an amount column (Transaction_Amount / amount / debit / credit).")

    df["amount"] = pd.to_numeric(df[amount_col], errors="coerce").fillna(0)

    # ── Date ──────────────────────────────────────────────────────────────────
    date_col = find("transaction_date", "date", "txn_date", "timestamp")
    if date_col:
        df["date"] = pd.to_datetime(df[date_col], errors="coerce")
    else:
        df["date"] = pd.Timestamp(datetime.today())

    df["month"] = df["date"].dt.to_period("M").astype(str)

    # ── Type ──────────────────────────────────────────────────────────────────
    type_col = find("transaction_type", "type", "txn_type", "mode")
    if type_col:
        df["type"] = df.apply(lambda r: classify_type(str(r[type_col]), r["amount"]), axis=1)
    else:
        df["type"] = df["amount"].apply(lambda a: "income" if a >= 0 else "expense")

    # ── Category ──────────────────────────────────────────────────────────────
    cat_col = find("category", "expense_category", "merchant_name", "merchantname", "narration")
    if cat_col:
        df["category"] = df[cat_col].fillna("Other").astype(str)
    else:
        desc_col = find("description", "transaction_description", "detail", "narration")
        if desc_col:
            df["category"] = df[desc_col].fillna("Other").astype(str)
        else:
            df["category"] = "Other"

    # ── Amount absolute ───────────────────────────────────────────────────────
    df["amount_abs"] = df["amount"].abs()

    # ── Extra enrichment columns from this dataset ────────────────────────────
    city_col   = find("city")
    method_col = find("payment_method")
    status_col = find("transaction_status")
    fraud_col  = find("fraud_flag")
    merchant_col = find("merchant_name")

    if city_col:       df["city"]           = df[city_col].fillna("Unknown")
    if method_col:     df["payment_method"] = df[method_col].fillna("Unknown")
    if status_col:     df["status"]         = df[status_col].fillna("Unknown")
    if fraud_col:      df["fraud_flag"]     = df[fraud_col].fillna("No").astype(str)
    if merchant_col:   df["merchant"]       = df[merchant_col].fillna("Unknown")

    # Keep only successful transactions for analytics (if status col exists)
    # We include all statuses but tag them

    return df


def read_csv_bytes(contents: bytes) -> pd.DataFrame:
    for enc in ("utf-8-sig", "utf-8", "cp1252", "latin-1"):
        try:
            return pd.read_csv(BytesIO(contents), encoding=enc, engine="python", on_bad_lines="skip")
        except Exception:
            continue
    raise ValueError("Unable to decode CSV file.")


def _jsonify_cell(v: Any) -> Any:
    if v is None:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if isinstance(v, np.generic):
        return v.item()
    if isinstance(v, pd.Timestamp):
        return v.strftime("%Y-%m-%d")
    if isinstance(v, pd.Period):
        return str(v)
    return v


def _jsonify_records(rows: List[dict]) -> List[dict]:
    return [{k: _jsonify_cell(v) for k, v in r.items()} for r in rows]


def _load_csv_from_disk(path: str) -> bool:
    if not os.path.isfile(path):
        return False
    try:
        with open(path, "rb") as f:
            raw_df = read_csv_bytes(f.read())
        df = normalize_df(raw_df)
        _set_store_from_df(df, os.path.basename(path))
        return True
    except Exception as e:
        print(f"[WARN] Could not load {path}: {e}")
        return False


# ═══════════════════════════════════════════════════════════════════════════════
# ANALYTICS — PANDAS
# ═══════════════════════════════════════════════════════════════════════════════

def pandas_dashboard(df: pd.DataFrame) -> dict:
    # Use only successful transactions for KPIs if status exists
    adf = df[df["status"] == "Success"] if "status" in df.columns else df
    if adf.empty:
        adf = df  # fallback: use all if none are "Success"

    income  = float(adf[adf["type"] == "income"]["amount_abs"].sum())
    expense = float(adf[adf["type"] == "expense"]["amount_abs"].sum())
    return {
        "total_income":  round(income, 2),
        "total_expense": round(expense, 2),
        "net_balance":   round(income - expense, 2),
        "engine": "pandas",
    }


def pandas_category(df: pd.DataFrame) -> dict:
    adf = df[df["status"] == "Success"] if "status" in df.columns else df
    if adf.empty:
        adf = df

    g = (
        adf[adf["type"] == "expense"]
        .groupby("category")["amount_abs"]
        .sum()
        .sort_values(ascending=False)
    )
    return {
        "categories": g.index.tolist(),
        "amounts":    [round(float(v), 2) for v in g.values],
        "engine": "pandas",
    }


def pandas_cashflow(df: pd.DataFrame) -> dict:
    adf = df[df["status"] == "Success"] if "status" in df.columns else df
    if adf.empty:
        adf = df

    g = (
        adf.groupby(["month", "type"])["amount_abs"]
        .sum()
        .unstack(fill_value=0)
    )
    months = sorted(g.index.tolist())
    return {
        "months":   [str(m) for m in months],
        "income":   [round(float(g.loc[m, "income"]),  2) if "income"  in g.columns else 0.0 for m in months],
        "expenses": [round(float(g.loc[m, "expense"]), 2) if "expense" in g.columns else 0.0 for m in months],
        "engine": "pandas",
    }


def pandas_payment_methods(df: pd.DataFrame) -> dict:
    if "payment_method" not in df.columns:
        return {"methods": [], "amounts": []}
    g = df.groupby("payment_method")["amount_abs"].sum().sort_values(ascending=False)
    return {
        "methods": g.index.tolist(),
        "amounts": [round(float(v), 2) for v in g.values],
    }


def pandas_city_spending(df: pd.DataFrame) -> dict:
    if "city" not in df.columns:
        return {"cities": [], "amounts": []}
    adf = df[df["type"] == "expense"]
    g = adf.groupby("city")["amount_abs"].sum().sort_values(ascending=False).head(10)
    return {
        "cities":  g.index.tolist(),
        "amounts": [round(float(v), 2) for v in g.values],
    }


def pandas_fraud_stats(df: pd.DataFrame) -> dict:
    if "fraud_flag" not in df.columns:
        return {"fraud_count": 0, "normal_count": len(df), "fraud_amount": 0, "fraud_pct": 0.0}
    fraud_df  = df[df["fraud_flag"].str.lower() == "yes"]
    normal_df = df[df["fraud_flag"].str.lower() != "yes"]
    return {
        "fraud_count":  int(len(fraud_df)),
        "normal_count": int(len(normal_df)),
        "fraud_amount": round(float(fraud_df["amount_abs"].sum()), 2),
        "fraud_pct":    round(float(len(fraud_df) / max(len(df), 1) * 100), 1),
    }


# ═══════════════════════════════════════════════════════════════════════════════
# ANOMALY DETECTION
# ═══════════════════════════════════════════════════════════════════════════════

def detect_anomalies(df: pd.DataFrame) -> dict:
    exp = df[df["type"] == "expense"][["date", "category", "amount_abs"]].copy()
    if exp.empty:
        return {"anomalies": [], "total_checked": 0}

    mean = exp["amount_abs"].mean()
    std  = exp["amount_abs"].std(ddof=0) or 1.0
    exp["z_score"] = ((exp["amount_abs"] - mean) / std).abs()
    flagged = exp[exp["z_score"] > 2.0].copy()
    flagged["date"] = flagged["date"].astype(str)

    rows = _jsonify_records(
        flagged.sort_values("z_score", ascending=False).head(20).to_dict("records")
    )
    return {
        "anomalies":        rows,
        "total_checked":    int(len(exp)),
        "mean_expense":     round(float(mean), 2),
        "threshold_2sigma": round(float(mean + 2 * std), 2),
    }


# ═══════════════════════════════════════════════════════════════════════════════
# ADVISOR HELPERS
# ═══════════════════════════════════════════════════════════════════════════════

def _build_metrics(df: pd.DataFrame) -> dict:
    adf = df[df["status"] == "Success"] if "status" in df.columns else df
    if adf.empty:
        adf = df

    income  = adf[adf["type"] == "income"]["amount_abs"].sum()
    expense = adf[adf["type"] == "expense"]["amount_abs"].sum()
    net     = income - expense
    ratio   = (expense / income * 100) if income > 0 else 0
    savings = ((income - expense) / income * 100) if income > 0 else 0

    top_cats = (
        adf[adf["type"] == "expense"]
        .groupby("category")["amount_abs"]
        .sum()
        .sort_values(ascending=False)
    )
    return {
        "income": income, "expense": expense, "net": net,
        "ratio": ratio, "savings_rate": savings,
        "top_cats": top_cats,
        "n_transactions": len(adf),
    }


def advisor_savings(m: dict) -> list:
    advice = []
    sr = m["savings_rate"]
    if sr >= 20:
        advice.append(f"Excellent! You're saving {sr:.1f}% of your income. Keep automating contributions to a high-yield savings account.")
    elif sr >= 10:
        advice.append(f"Your savings rate is {sr:.1f}%. Target 20% by cutting one discretionary category per month.")
    else:
        advice.append(f"Your savings rate is only {sr:.1f}%. Start with saving just 5% automatically each payday and increase by 1% monthly.")

    monthly_exp = m["expense"] / 12 if m["expense"] > 0 else m["expense"] / max(1, m["n_transactions"] / 30)
    advice.append(f"Build an emergency fund of ${monthly_exp * 6:,.0f} (6 months of expenses).")
    advice.append("Use the 50/30/20 rule: 50% needs, 30% wants, 20% savings & investments.")
    advice.append("Review subscriptions quarterly — most people overpay by $150–$300/year on unused services.")

    if m["top_cats"].shape[0] > 0:
        top = m["top_cats"].index[0]
        amt = m["top_cats"].iloc[0]
        advice.append(f"Your top spending category is '{top}' (${amt:,.0f}). A 10% reduction saves ${amt * 0.1:,.0f}.")

    return advice


def advisor_investment(m: dict) -> list:
    net = m["net"]
    advice = []
    if net > 0:
        advice.append(f"You have ${net:,.0f} surplus available. Consider investing 70% and keeping 30% liquid.")
        monthly_invest = net / 12
        advice.append(f"Start a SIP of ${monthly_invest:,.0f}/month in diversified index funds (S&P 500 ETF or equivalent).")
    else:
        advice.append("Focus on eliminating the deficit before investing. Reduce expenses by 10% this month.")

    advice.append("Asset allocation for long-term growth: 60% equities, 30% bonds, 10% alternatives.")
    advice.append("Max out tax-advantaged accounts (401k, IRA) before taxable brokerage accounts.")
    advice.append("Avoid timing the market — consistent monthly investments beat lump sums most of the time.")
    fv = max(net / 12, 0) * 12 * ((1.07 ** 10 - 1) / 0.07)
    advice.append(f"At a 7% annual return, ${max(net/12,0):,.0f}/month invested for 10 years grows to ${fv:,.0f}.")
    return advice


def advisor_alerts(m: dict, df: pd.DataFrame) -> list:
    alerts = []
    ratio = m["ratio"]

    if ratio > 100:
        alerts.append(f"CRITICAL: You're spending {ratio:.0f}% of income. Immediate action required to prevent debt.")
    elif ratio > 80:
        alerts.append(f"WARNING: Expense ratio is {ratio:.0f}%. Reduce discretionary spending to below 70%.")
    else:
        alerts.append(f"Cash flow is healthy at {ratio:.0f}% expense ratio. Maintain this discipline.")

    # Fraud alert
    fraud = pandas_fraud_stats(df)
    if fraud["fraud_count"] > 0:
        alerts.append(f"ALERT: {fraud['fraud_count']} potentially fraudulent transactions detected totaling ${fraud['fraud_amount']:,.2f} ({fraud['fraud_pct']}% of all transactions).")

    anomaly_info = detect_anomalies(df)
    n_anomalies  = len(anomaly_info["anomalies"])
    if n_anomalies > 0:
        alerts.append(f"{n_anomalies} unusually large transactions detected. Review these for errors or fraud.")
        top_anon = anomaly_info["anomalies"][0]
        alerts.append(f"Largest anomaly: ${top_anon['amount_abs']:,.2f} in '{top_anon['category']}' — verify this is legitimate.")

    if m["net"] < 0:
        top_cat = m["top_cats"].index[0] if m["top_cats"].shape[0] > 0 else "top"
        alerts.append(f"Deficit of ${abs(m['net']):,.0f} detected. Increase income or cut '{top_cat}' spending immediately.")

    alerts.append("Set up low-balance alerts on your bank account (threshold: 1 month of expenses).")
    alerts.append("Review all recurring charges monthly — unauthorized subscriptions are the #1 silent budget killer.")
    return alerts


def advisor_seasonal(m: dict, df: pd.DataFrame) -> list:
    advice = []
    net = m["net"]
    now = datetime.now()

    if now.month in (10, 11, 12):
        advice.append(f"Holiday season ahead! Budget ${net * 0.15:,.0f} for gifts & festivities — set this aside now.")
    elif now.month in (1, 2):
        advice.append("Post-holiday financial detox: track every expense for 30 days and cut any new habits from the holidays.")
    elif now.month in (3, 4, 5):
        advice.append("Spring is ideal for a financial review — update your budget, check insurance renewals, and rebalance investments.")
    elif now.month in (6, 7, 8, 9):
        advice.append("Summer travel season: create a dedicated travel fund to avoid credit card debt for vacations.")

    advice.append(f"Annual expense projection: ${m['expense'] * 12:,.0f}. Plan for 10% variance for unexpected costs.")
    advice.append(f"Reserve ${net * 0.1:,.0f} annually for education, certifications, or skill upgrades.")
    advice.append("Review insurance policies (health, life, vehicle) before annual renewal — you may be over-insured.")
    advice.append("File taxes early; use any refund to pay down high-interest debt before investing.")

    if m["top_cats"].shape[0] >= 3:
        cats3 = ", ".join(m["top_cats"].index[:3].tolist())
        advice.append(f"Your top 3 expense categories are: {cats3}. Budget specifically for these each quarter.")

    return advice


# ═══════════════════════════════════════════════════════════════════════════════
# ROUTES
# ═══════════════════════════════════════════════════════════════════════════════

@app.get("/")
async def serve_index():
    idx = os.path.join(FRONTEND_DIR, "index.html")
    if os.path.exists(idx):
        return FileResponse(idx, headers={"Cache-Control": "no-store"})
    return JSONResponse({"message": "Financial Analytics API v2.1 — visit /docs"})


@app.get("/health")
def health():
    return {
        "status": "ok",
        "spark": SPARK_AVAILABLE,
        "spark_session": bool(SPARK_AVAILABLE and spark is not None),
        "records_loaded": _store["records"],
        "filename": _store["filename"],
    }


@app.post("/upload")
async def upload_csv(file: UploadFile = File(...)):
    if not file.filename.lower().endswith(".csv"):
        raise HTTPException(400, "Only CSV files are accepted.")
    try:
        contents = await file.read()
        raw_df   = read_csv_bytes(contents)
        df       = normalize_df(raw_df)
        _set_store_from_df(df, file.filename)

        save_path = os.path.join(DATA_DIR, "latest.csv")
        df.to_csv(save_path, index=False)

        return {
            "message": "File uploaded and processed successfully.",
            "records": len(df),
            "columns": df.columns.tolist(),
            "engine":  "pandas",
            "sample":  _jsonify_records(df.head(3).to_dict("records")),
        }
    except Exception as e:
        raise HTTPException(400, f"Upload failed: {e}")


@app.get("/dashboard")
def get_dashboard(engine: str = Query("pandas", regex="^(pandas|spark)$")):
    df = _store.get("df")
    if df is None:
        return {"total_income": 0, "total_expense": 0, "net_balance": 0, "records": 0}
    if _ensure_spark(engine):
        result = _spark_dashboard(df)
    else:
        result = pandas_dashboard(df)
    result["records"] = int(_store["records"])
    return result


@app.get("/analytics/spending")
def analytics_spending(engine: str = Query("pandas", regex="^(pandas|spark)$")):
    df = _store.get("df")
    if df is None:
        return {"categories": [], "amounts": []}
    return _spark_category(df) if _ensure_spark(engine) else pandas_category(df)


@app.get("/analytics/cashflow")
def analytics_cashflow(engine: str = Query("pandas", regex="^(pandas|spark)$")):
    df = _store.get("df")
    if df is None:
        return {"months": [], "income": [], "expenses": []}
    return _spark_cashflow(df) if _ensure_spark(engine) else pandas_cashflow(df)


@app.get("/analytics/anomalies")
def analytics_anomalies():
    df = _store.get("df")
    if df is None:
        return {"anomalies": [], "total_checked": 0}
    return detect_anomalies(df)


@app.get("/analytics/payment-methods")
def analytics_payment_methods(engine: str = Query("pandas", regex="^(pandas|spark)$")):
    df = _store.get("df")
    if df is None:
        return {"methods": [], "amounts": []}
    return _spark_payment_methods(df) if _ensure_spark(engine) else pandas_payment_methods(df)


@app.get("/analytics/cities")
def analytics_cities(engine: str = Query("pandas", regex="^(pandas|spark)$")):
    df = _store.get("df")
    if df is None:
        return {"cities": [], "amounts": []}
    return _spark_city_spending(df) if _ensure_spark(engine) else pandas_city_spending(df)


@app.get("/analytics/fraud")
def analytics_fraud(engine: str = Query("pandas", regex="^(pandas|spark)$")):
    df = _store.get("df")
    if df is None:
        return {"fraud_count": 0, "normal_count": 0, "fraud_amount": 0}
    return _spark_fraud_stats(df) if _ensure_spark(engine) else pandas_fraud_stats(df)


@app.get("/analytics/status")
def analytics_status(engine: str = Query("pandas", regex="^(pandas|spark)$")):
    df = _store.get("df")
    if df is None or "status" not in df.columns:
        return {"statuses": [], "counts": []}
    if _ensure_spark(engine):
        return _spark_status(df)
    g = df["status"].value_counts()
    return {
        "statuses": g.index.tolist(),
        "counts":   [int(v) for v in g.values],
        "engine": "pandas",
    }


@app.get("/analytics/summary")
def analytics_summary(engine: str = Query("pandas", regex="^(pandas|spark)$")):
    df = _store.get("df")
    if df is None:
        return {}
    if _ensure_spark(engine):
        return _spark_summary(df)
    m = _build_metrics(df)
    fraud = pandas_fraud_stats(df)
    return {
        "total_income":   round(float(m["income"]), 2),
        "total_expense":  round(float(m["expense"]), 2),
        "net_balance":    round(float(m["net"]), 2),
        "expense_ratio":  round(float(m["ratio"]), 1),
        "savings_rate":   round(float(m["savings_rate"]), 1),
        "n_transactions": int(m["n_transactions"]),
        "top_category":   m["top_cats"].index[0] if m["top_cats"].shape[0] > 0 else "N/A",
        "fraud_count":    fraud["fraud_count"],
        "fraud_pct":      fraud["fraud_pct"],
        "engine": "pandas",
    }


@app.get("/advisor/savings")
def adv_savings():
    df = _store.get("df")
    if df is None:
        return {"advisor": "Savings", "advice": ["Upload your CSV to get personalized savings advice."]}
    m = _build_metrics(df)
    return {"advisor": "Savings Advisor", "advice": advisor_savings(m)}


@app.get("/advisor/investment")
def adv_investment():
    df = _store.get("df")
    if df is None:
        return {"advisor": "Investment", "advice": ["Upload your CSV to get personalized investment advice."]}
    m = _build_metrics(df)
    return {"advisor": "Investment Advisor", "advice": advisor_investment(m)}


@app.get("/advisor/alerts")
def adv_alerts():
    df = _store.get("df")
    if df is None:
        return {"advisor": "Alerts", "advice": ["Upload your CSV to see financial alerts."]}
    m = _build_metrics(df)
    return {"advisor": "Alerts & Warnings", "advice": advisor_alerts(m, df)}


@app.get("/advisor/seasonal")
def adv_seasonal():
    df = _store.get("df")
    if df is None:
        return {"advisor": "Seasonal", "advice": ["Upload your CSV to get seasonal financial insights."]}
    m = _build_metrics(df)
    return {"advisor": "Seasonal Insights", "advice": advisor_seasonal(m, df)}


@app.get("/advisor/all")
def adv_all():
    df = _store.get("df")
    if df is None:
        return {"status": "no_data", "advisors": {}}
    m = _build_metrics(df)
    return {
        "status": "ok",
        "advisors": {
            "savings":    {"name": "Savings Advisor",    "advice": advisor_savings(m)},
            "investment": {"name": "Investment Advisor", "advice": advisor_investment(m)},
            "alerts":     {"name": "Alerts & Warnings",  "advice": advisor_alerts(m, df)},
            "seasonal":   {"name": "Seasonal Insights",  "advice": advisor_seasonal(m, df)},
        },
    }


@app.get("/filter-options")
def filter_options():
    df = _store.get("df")
    if df is None:
        return {"categories": [], "types": [], "months": []}
    cats   = sorted(df["category"].dropna().unique().tolist())
    types  = sorted(df["type"].dropna().unique().tolist())
    months = sorted(df["month"].dropna().unique().tolist())
    extra  = {}
    if "city" in df.columns:
        extra["cities"] = sorted(df["city"].dropna().unique().tolist())
    if "payment_method" in df.columns:
        extra["payment_methods"] = sorted(df["payment_method"].dropna().unique().tolist())
    if "status" in df.columns:
        extra["statuses"] = sorted(df["status"].dropna().unique().tolist())
    return {"categories": cats, "types": types, "months": months, **extra}


@app.post("/clear")
def clear_data():
    _store["df"] = None
    _store["records"] = 0
    _store["columns"] = []
    _store["filename"] = ""
    return {"message": "Data cleared."}


# ═══════════════════════════════════════════════════════════════════════════════
# STARTUP
# ═══════════════════════════════════════════════════════════════════════════════

@app.on_event("startup")
def startup_bootstrap_data():
    latest = os.path.join(DATA_DIR, "latest.csv")
    sample = os.path.join(DATA_DIR, "sample_transactions.csv")
    if _load_csv_from_disk(latest):
        print(f"[INFO] Loaded data from latest.csv ({_store['records']} rows).")
        return
    if _load_csv_from_disk(sample):
        print(f"[INFO] Loaded demo data from sample_transactions.csv ({_store['records']} rows).")
        return
    print("[WARN] No CSV found in data/; upload a file via the dashboard.")


if __name__ == "__main__":
    host = os.getenv("HOST", "127.0.0.1")
    port = int(os.getenv("PORT", "8001"))
    print(f"[INFO] Starting Financial Analytics API on http://{host}:{port}")
    print(f"[INFO] Open http://127.0.0.1:{port}/ in your browser")
    uvicorn.run("main:app", host=host, port=port, reload=False)
