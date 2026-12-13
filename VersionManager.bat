@echo off
setlocal
cd /d "%~dp0"
where py >nul 2>&1
if not errorlevel 1 (
    py -3 "%~dp0VersionManager.py"
) else (
    python "%~dp0VersionManager.py"
)
if errorlevel 1 pause
