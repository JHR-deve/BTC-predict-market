@echo off
setlocal
cd /d "%~dp0"
python -c "import sys; sys.exit(sys.version_info < (3,11))" >nul 2>&1
if not errorlevel 1 (
    python start.py %*
    goto finish
)
for %%V in (3 3.14 3.13 3.12 3.11) do (
    py -%%V -c "import sys; sys.exit(sys.version_info < (3,11))" >nul 2>&1
    if not errorlevel 1 (
        py -%%V start.py %*
        goto finish
    )
)
echo Python 3.11+ is required. Install from https://www.python.org/downloads/
pause
exit /b 1
:finish
if errorlevel 1 (
    echo Startup failed. Check the message above.
    pause
    exit /b 1
)
