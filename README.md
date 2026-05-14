# Financial Analytics Dashboard
## FastAPI + Pandas + Chart.js

A fully functional financial analytics web application built around the **Banking Transactions USA 2023–2024** dataset.

---

## Features

- **8 interactive charts** — Income/Expense bar, Category doughnut, Monthly cashflow line, Payment methods, City spending, Transaction status, Fraud breakdown
- **KPI cards** — Income, Expenses, Net Balance, Fraud count
- **ML anomaly detection** using Z-score statistical analysis
- **4 Smart Financial Advisors** — Savings, Investment, Alerts, Seasonal
- **Fraud detection stats** from the dataset's `Fraud_Flag` column
- **Transaction status** breakdown (Success / Failed / Pending)
- **FastAPI** REST backend with 14+ endpoints

---

## Project Structure

```
financial_app/
├── backend/
│   └── main.py              # FastAPI backend
├── frontend/
│   └── index.html           # Dashboard UI
├── data/
│   └── sample_transactions.csv   # Pre-loaded dataset (Banking USA 2023–2024)
├── requirements.txt
├── start_unix.sh            # macOS / Linux launcher
├── start_windows.bat        # Windows launcher
└── README.md
```

---

## Quick Start

### macOS / Linux
```bash
chmod +x start_unix.sh
./start_unix.sh
```

### Windows
Double-click `start_windows.bat`

### Manual
```bash
python -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt
cd backend
python main.py
```

Then open **http://127.0.0.1:8001/** in your browser.

The dashboard auto-loads `data/sample_transactions.csv` on startup — no upload needed.

---

## Dataset Columns Used

| Column | Used For |
|--------|----------|
| `Transaction_Amount` | Income / expense amounts |
| `Transaction_Date` | Date axis, monthly grouping |
| `Transaction_Type` | Credit → income, Debit → expense |
| `Category` | Category spending chart & table |
| `Payment_Method` | Payment method chart |
| `City` | City spending chart |
| `Transaction_Status` | Status breakdown chart |
| `Fraud_Flag` | Fraud detection KPI & chart |
| `Merchant_Name` | Description fallback |

---

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/upload` | Upload CSV file |
| GET  | `/dashboard` | Income, expense, balance totals |
| GET  | `/analytics/spending` | Category spending breakdown |
| GET  | `/analytics/cashflow` | Monthly income vs expense trend |
| GET  | `/analytics/anomalies` | ML-detected unusual transactions |
| GET  | `/analytics/payment-methods` | Spending by payment method |
| GET  | `/analytics/cities` | Top 10 cities by spending |
| GET  | `/analytics/fraud` | Fraud flag statistics |
| GET  | `/analytics/status` | Transaction status counts |
| GET  | `/analytics/summary` | All key financial metrics |
| GET  | `/advisor/savings` | Personalized savings advice |

> Add `?engine=spark` to analytics endpoints to run Spark RDD-based aggregation when PySpark is installed.
| GET  | `/advisor/investment` | Investment guidance |
| GET  | `/advisor/alerts` | Spending risk alerts |
| GET  | `/advisor/seasonal` | Seasonal financial insights |
| GET  | `/filter-options` | Available filter values |
| GET  | `/health` | Backend health check |
| POST | `/clear` | Clear loaded data |

**Interactive API docs:** http://127.0.0.1:8001/docs

---

## Requirements

- Python 3.9+
- Java is required only for Spark mode; the app works with pandas by default

```
fastapi>=0.110.0
uvicorn[standard]>=0.29.0
pandas>=2.0.0
numpy>=1.26.0
scikit-learn>=1.4.0
python-multipart>=0.0.9
pyspark>=3.5.0
```
