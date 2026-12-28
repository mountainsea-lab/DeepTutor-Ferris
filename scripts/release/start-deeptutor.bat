@echo off
chcp 65001 >nul
setlocal enabledelayedexpansion

set "SCRIPT_DIR=%~dp0"
if "%SCRIPT_DIR:~-1%"=="\" set "SCRIPT_DIR=%SCRIPT_DIR:~0,-1%"

if not defined DEEPTUTOR_HOME set "DEEPTUTOR_HOME=%SCRIPT_DIR%"
if not defined DEEPTUTOR_STANDALONE_RUST set "DEEPTUTOR_STANDALONE_RUST=1"
if not defined BACKEND_PORT set "BACKEND_PORT=8001"
if not defined FRONTEND_PORT set "FRONTEND_PORT=3000"
if not defined FRONTEND_HOST set "FRONTEND_HOST=0.0.0.0"

set "BACKEND_BIN=%SCRIPT_DIR%\bin\deeptutor-server.exe"
set "WEB_SERVER=%SCRIPT_DIR%\web\server.js"

if not exist "%BACKEND_BIN%" (
  echo [ERROR] Missing binary: "%BACKEND_BIN%"
  pause
  exit /b 1
)

set "NODE_BIN="
if exist "%SCRIPT_DIR%\runtime\node.exe" (
  set "NODE_BIN=%SCRIPT_DIR%\runtime\node.exe"
) else (
  where node >nul 2>&1
  if !errorlevel! equ 0 set "NODE_BIN=node"
)

if not defined NODE_BIN (
  echo [ERROR] Node.js runtime not found ^(neither runtime\node.exe nor system node^).
  pause
  exit /b 1
)

if not exist "%DEEPTUTOR_HOME%\data" mkdir "%DEEPTUTOR_HOME%\data"

echo ============================================================
echo   DeepTutor-Ferris ^(Pure Rust Standalone^)
echo   Data Dir : %DEEPTUTOR_HOME%\data
echo   Backend  : http://localhost:%BACKEND_PORT%
echo   Web UI   : http://localhost:%FRONTEND_PORT%
echo   Close both windows or press Ctrl+C to stop.
echo ============================================================

echo [1/2] Starting Rust backend server on port %BACKEND_PORT%...
set "PORT=%BACKEND_PORT%"
start "DeepTutor-Ferris Backend (%BACKEND_PORT%)" /D "%DEEPTUTOR_HOME%" "%BACKEND_BIN%"

rem Wait briefly for backend to bind
powershell -NoProfile -Command "$ok=$false; for($i=0;$i -lt 30;$i++){ try { $r=Invoke-WebRequest -UseBasicParsing -TimeoutSec 2 -Uri 'http://127.0.0.1:%BACKEND_PORT%/health/live'; if($r.StatusCode -eq 200){ $ok=$true; break } } catch {} Start-Sleep -Milliseconds 500 }; if(-not $ok){ Write-Host '[WARN] Backend health probe timed out, continuing...' }"

if not exist "%WEB_SERVER%" (
  echo [INFO] Web bundle not found; backend server is running in its own window.
  pause
  exit /b 0
)

echo [2/2] Starting Web UI on http://localhost:%FRONTEND_PORT% ...
if not "%DEEPTUTOR_OPEN_BROWSER%"=="0" (
  start "" powershell -NoProfile -Command "Start-Sleep -Seconds 2; Start-Process 'http://localhost:%FRONTEND_PORT%'"
)

pushd "%SCRIPT_DIR%\web"
set "PORT=%FRONTEND_PORT%"
set "HOSTNAME=%FRONTEND_HOST%"
set "NEXT_PUBLIC_API_BASE=http://localhost:%BACKEND_PORT%"
"%NODE_BIN%" "%WEB_SERVER%"
set "EXIT_CODE=%ERRORLEVEL%"
popd

echo Stopping DeepTutor-Ferris Backend...
taskkill /FI "WINDOWTITLE eq DeepTutor-Ferris Backend (%BACKEND_PORT%)*" /T /F >nul 2>&1
exit /b %EXIT_CODE%
