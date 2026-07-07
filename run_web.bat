@echo off
title CDC ActionZone V3

where python >nul 2>&1
if errorlevel 1 (
    echo [ERROR] Python not found.
    echo Install from https://www.python.org/downloads/
    pause
    exit /b 1
)

python -c "import flask"    >nul 2>&1 || python -m pip install flask -q
python -c "import yfinance" >nul 2>&1 || python -m pip install yfinance pandas numpy -q
python -c "import lxml"     >nul 2>&1 || python -m pip install lxml -q

echo.
start "" http://localhost:5000
python "%~dp0launcher.py"
pause
