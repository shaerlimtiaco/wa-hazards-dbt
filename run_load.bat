@echo off
cd /d "C:\Users\Regression Room\wa-hazards-dbt"
echo ===== %date% %time% >> logs\load_log.txt
"C:\Users\Regression Room\Documents\GIS Project\envs\dbt\python.exe" extract_load.py >> logs\load_log.txt 2>&1