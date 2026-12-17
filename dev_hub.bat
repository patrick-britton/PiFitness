@echo off
cd /d "%~dp0"

set "PYTHON_EXE=.venv\Scripts\pythonw.exe"
if not exist "%PYTHON_EXE%" set "PYTHON_EXE=pythonw.exe"

start "" "%PYTHON_EXE%" tools\workflow\dev_hub_gui.py
exit /b 0
