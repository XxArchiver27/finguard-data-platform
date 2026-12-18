@echo off
setlocal
cd /d "%~dp0"
set PYTHONUTF8=1
if not exist .venv\Scripts\python.exe (
  py -3.12 -m venv .venv || python -m venv .venv || goto fail
)
call .venv\Scripts\activate.bat || goto fail
python -m pip install -r requirements.txt || goto fail
python run.py || goto fail
python -m pytest -q || goto fail
start "" "out\FinGuard.html"
exit /b 0
:fail
echo FinGuard could not start. Check Python 3.12 and the error above.
pause
exit /b 1
