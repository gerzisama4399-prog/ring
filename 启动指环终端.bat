@echo off
chcp 65001 >nul
setlocal
cd /d "%~dp0"
if exist ".venv\Scripts\python.exe" goto ready
py -3.12 -c "import sys;assert sys.version_info[:2]==(3,12)" >nul 2>&1
if not errorlevel 1 (
  set "PYTHON_COMMAND=py -3.12"
  goto create
)
py -3.11 -c "import sys;assert sys.version_info[:2]==(3,11)" >nul 2>&1
if not errorlevel 1 (
  set "PYTHON_COMMAND=py -3.11"
  goto create
)
python -c "import sys;assert (3,11)<=sys.version_info[:2]<(3,13)" >nul 2>&1
if errorlevel 1 (
  echo 请先安装 Python 3.11 或 3.12，并勾选添加到 PATH。
  goto failed
)
set "PYTHON_COMMAND=python"
:create
%PYTHON_COMMAND% -m venv ".venv"
if errorlevel 1 goto failed
:ready
".venv\Scripts\python.exe" -c "import fastapi,uvicorn,mcp,openai,faster_whisper,opencc,multipart,dotenv" >nul 2>&1
if errorlevel 1 (
  ".venv\Scripts\python.exe" -m pip install -r requirements.txt
  if errorlevel 1 goto failed
)
".venv\Scripts\python.exe" -B bootstrap.py
if errorlevel 1 goto failed
".venv\Scripts\python.exe" -B web_app.py --launch
if errorlevel 1 goto failed
exit /b 0
:failed
echo 启动未完成，请查看上方提示。
pause
exit /b 1
