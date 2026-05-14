@echo off
echo ============================================
echo   Financial Analytics Dashboard
echo   FastAPI + Pandas
echo ============================================
echo.

:: Check Python
python --version >nul 2>&1
if errorlevel 1 (
    echo [ERROR] Python not found. Install from https://www.python.org/
    pause & exit /b 1
)

:: Create venv if needed
if not exist "venv\" (
    echo [SETUP] Creating virtual environment...
    python -m venv venv
)

:: Activate venv
call venv\Scripts\activate.bat

:: Install deps
echo [SETUP] Installing dependencies...
pip install -q fastapi "uvicorn[standard]" pandas numpy scikit-learn python-multipart

:: Start server
echo.
echo [START] Launching backend on http://127.0.0.1:8001/
echo [INFO]  Dashboard will auto-load sample data on startup.
echo.
timeout /t 2 /nobreak >nul
start http://127.0.0.1:8001/

cd backend
python main.py

pause
