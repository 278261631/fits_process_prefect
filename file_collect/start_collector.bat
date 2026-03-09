@echo off
setlocal

REM 切换到脚本所在目录
cd /d "%~dp0"

echo [INFO] Starting file collector...
python collector.py --config ".\config.json"

if errorlevel 1 (
  echo [ERROR] collector exited with code %errorlevel%
) else (
  echo [INFO] collector stopped.
)

pause
