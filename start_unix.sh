#!/usr/bin/env bash
set -e

echo "============================================"
echo "  Financial Analytics Dashboard"
echo "  FastAPI + Pandas"
echo "============================================"
echo

# Create venv if needed
if [ ! -d "venv" ]; then
    echo "[SETUP] Creating virtual environment..."
    python3 -m venv venv
fi

source venv/bin/activate

echo "[SETUP] Installing dependencies..."
pip install -q fastapi "uvicorn[standard]" pandas numpy scikit-learn python-multipart

echo ""
echo "[START] Launching backend on http://127.0.0.1:8001/"
echo "[INFO]  Dashboard will auto-load sample data on startup."
echo ""

# Open browser (best-effort)
(sleep 2 && (open http://127.0.0.1:8001/ 2>/dev/null || xdg-open http://127.0.0.1:8001/ 2>/dev/null || true)) &

cd backend
python main.py
