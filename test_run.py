#!/usr/bin/env python3
import sys
import subprocess

# Try to start the application
try:
    print("[INFO] Attempting to start the Financial Analytics Application...")
    subprocess.run([sys.executable, "backend/main.py"], cwd=r"C:\Users\Anand\Desktop\financial_app")
except Exception as e:
    print(f"[ERROR] Failed to start: {e}")
    sys.exit(1)
