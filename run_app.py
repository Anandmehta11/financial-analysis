#!/usr/bin/env python3
"""
Diagnostic and startup script for Financial Analytics Dashboard
"""
import sys
import os
import subprocess

def check_python():
    """Check Python version"""
    version = sys.version_info
    print(f"[INFO] Python {version.major}.{version.minor}.{version.micro}")
    if version.major < 3 or (version.major == 3 and version.minor < 9):
        print("[ERROR] Python 3.9+ required")
        return False
    return True

def check_dependencies():
    """Check if all required packages are installed"""
    required = ["fastapi", "uvicorn", "pandas", "numpy", "scikit-learn"]
    missing = []
    
    for pkg in required:
        try:
            __import__(pkg)
            print(f"[OK] {pkg}")
        except ImportError:
            missing.append(pkg)
            print(f"[MISSING] {pkg}")
    
    if missing:
        print(f"\n[INFO] Installing missing packages: {', '.join(missing)}")
        subprocess.run([sys.executable, "-m", "pip", "install", "-q"] + missing, check=False)
        return False
    return True

def main():
    print("=" * 50)
    print("Financial Analytics Dashboard - Diagnostics")
    print("=" * 50)
    
    if not check_python():
        sys.exit(1)
    
    if not check_dependencies():
        print("[INFO] Retrying dependency check...")
        if not check_dependencies():
            print("[WARNING] Some dependencies could not be installed")
    
    print("\n" + "=" * 50)
    print("Attempting to start backend...")
    print("=" * 50 + "\n")
    
    os.chdir(os.path.join(os.path.dirname(__file__), "backend"))
    exec(open("main.py").read())

if __name__ == "__main__":
    main()
