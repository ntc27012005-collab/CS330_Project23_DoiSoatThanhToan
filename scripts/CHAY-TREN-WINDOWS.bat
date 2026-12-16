@echo off
chcp 65001 >nul
REM Chay Project 23 tren Windows. Can: Python 3.11/3.12 + Java 17 (JDK/JRE).
REM Cai Java: winget install EclipseAdoptium.Temurin.17.JRE
cd /d "%~dp0.."
set PYSPARK_PYTHON=python

echo == Cai thu vien ==
python -m pip install -r requirements.txt
if errorlevel 1 goto :err

set N=%1
if "%N%"=="" set N=1000000
echo == Sinh du lieu N=%N% giao dich (mac dinh 1000000, muc L: 5000000) ==
python generator\generate_data.py --n %N% --seed 42 --output data\raw --batch-size 100000
if errorlevel 1 goto :err

echo == Doi soat bang Spark ==
python src\reconcile.py --raw data\raw --output data\serving --as-of 2026-12-02T00:00:00Z --ground-truth data\raw\ground_truth\expected_issue.csv
if errorlevel 1 goto :err

echo == Kiem thu tu dong ==
python -m pytest tests\ -q
if errorlevel 1 goto :err

echo XONG. Xem data\serving\kpi.json
echo Dashboard: streamlit run dashboard\app.py -- --data data\serving\dashboard_data
pause
exit /b 0
:err
echo CO LOI. Kiem tra Java 17: java -version
pause
exit /b 1
