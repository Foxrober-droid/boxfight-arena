@echo off
chcp 65001 >nul
title Boxfight Arena Server
cd /d "%~dp0"

where node >nul 2>nul
if errorlevel 1 (
  echo.
  echo   Node.js ist nicht installiert.
  echo   Bitte die LTS-Version von https://nodejs.org installieren und Starten.bat erneut oeffnen.
  echo.
  start "" https://nodejs.org
  pause
  exit /b 1
)

if not exist "Boxfight-Arena.html" (
  echo.
  echo   Boxfight-Arena.html fehlt. Sie muss im selben Ordner wie Starten.bat liegen.
  echo.
  pause
  exit /b 1
)

if exist "cloudflared.exe" goto run
where cloudflared >nul 2>nul
if not errorlevel 1 goto run

echo.
echo   Lade einmalig den Cloudflare-Tunnel herunter, ca. 60 MB ...
echo   Quelle: github.com/cloudflare/cloudflared
powershell -NoProfile -ExecutionPolicy Bypass -Command "$ProgressPreference='SilentlyContinue'; [Net.ServicePointManager]::SecurityProtocol='Tls12'; try { Invoke-WebRequest -UseBasicParsing -Uri 'https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-windows-amd64.exe' -OutFile 'cloudflared.exe' } catch { exit 1 }"
if not exist "cloudflared.exe" (
  echo   Download fehlgeschlagen. Spielen im selben WLAN geht trotzdem.
)

:run
node server.js
echo.
echo   Server beendet.
pause
