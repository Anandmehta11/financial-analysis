#!/usr/bin/env python3
"""Test if all imports work correctly"""
import sys

try:
    print("Testing imports...")
    import os
    print("✓ os")
    import io
    print("✓ io")
    import json
    print("✓ json")
    import math
    print("✓ math")
    import warnings
    print("✓ warnings")
    from io import BytesIO
    print("✓ BytesIO")
    from datetime import datetime
    print("✓ datetime")
    from typing import Optional, List, Dict, Any
    print("✓ typing")
    import pandas as pd
    print("✓ pandas")
    import numpy as np
    print("✓ numpy")
    import uvicorn
    print("✓ uvicorn")
    from fastapi import FastAPI, UploadFile, File, HTTPException, Query
    print("✓ fastapi basics")
    from fastapi.middleware.cors import CORSMiddleware
    print("✓ CORSMiddleware")
    from fastapi.staticfiles import StaticFiles
    print("✓ StaticFiles")
    from fastapi.responses import FileResponse, JSONResponse
    print("✓ Responses")
    from pydantic import BaseModel
    print("✓ pydantic")
    
    print("\nAll imports successful!")
except ImportError as e:
    print(f"✗ Import failed: {e}")
    sys.exit(1)
