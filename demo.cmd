@echo off
setlocal
cd /d "%~dp0"
title P2P - ISB-123
set "PYTHONUTF8=1"
set "DEST=runs\stand-%RANDOM%-%RANDOM%"
if exist "%DEST%" goto problem
echo Creating a fresh local clone at defense-v1...
git -c advice.detachedHead=false clone --quiet --branch defense-v1 --single-branch --no-hardlinks . "%DEST%"
if errorlevel 1 goto problem
cd /d "%DEST%"
if errorlevel 1 goto problem
python -c "import cryptography, msgpack, pytest" >nul 2>nul
if errorlevel 1 goto packages
python scripts\defend.py --windows
if errorlevel 1 goto problem
exit /b 0
:packages
echo Install dependencies first: python -m pip install -r requirements.txt
:problem
echo See the error above. No existing files were removed.
pause
exit /b 1
