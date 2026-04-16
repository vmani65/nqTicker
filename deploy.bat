@echo off
setlocal
set DEPLOY_DIR=C:\novaquant\nq-ticker
set JAR=nq-ticker-1.0.0.jar

echo ============================================================
echo  nQ-Ticker -- Build and Deploy
echo ============================================================
echo.

cd /d "%~dp0"

echo [1/3] Building...
call mvn clean package -q
if %errorlevel% neq 0 (
    echo ERROR: Maven build failed.
    pause & exit /b 1
)

echo [2/3] Creating deployment folder...
if not exist "%DEPLOY_DIR%"       mkdir "%DEPLOY_DIR%"
if not exist "C:\novaquant\data\ticks"           mkdir "C:\novaquant\data\ticks"
if not exist "C:\novaquant\data\sqlite"          mkdir "C:\novaquant\data\sqlite"
if not exist "C:\novaquant\novaquant-v3"         mkdir "C:\novaquant\novaquant-v3"
if not exist "C:\novaquant\amibroker-automator"  mkdir "C:\novaquant\amibroker-automator"

echo [3/3] Deploying jar...
copy /y "target\%JAR%" "%DEPLOY_DIR%\%JAR%"

echo.
echo ============================================================
echo  Deployed to %DEPLOY_DIR%\%JAR%
echo  Run with:  %DEPLOY_DIR%\run.bat
echo ============================================================
echo.

REM Write the run script next to the jar if it doesn't already exist
if not exist "%DEPLOY_DIR%\run.bat" (
    echo Writing run.bat...
    (
        echo @echo off
        echo cd /d C:\novaquant\nq-ticker
        echo java -jar %JAR%
    ) > "%DEPLOY_DIR%\run.bat"
)

pause
