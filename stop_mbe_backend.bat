@echo off
setlocal EnableExtensions
chcp 65001 >nul
title Stop MBE Backend

powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\stop_mbe_backend.ps1" %*
set "EXIT_CODE=%ERRORLEVEL%"
echo.
pause
exit /b %EXIT_CODE%
