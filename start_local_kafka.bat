@echo off
echo ==============================================================
echo  Local Kafka + Zookeeper Startup Script for Windows
echo ==============================================================
echo.

:: We moved Kafka to D:\kafka to fix the Windows MAX_PATH limits
set KAFKA_DIR=D:\kafka

echo Starting Zookeeper in a new window...
start "Zookeeper" cmd /c "%KAFKA_DIR%\bin\windows\zookeeper-server-start.bat %KAFKA_DIR%\config\zookeeper.properties"

echo Waiting 5 seconds for Zookeeper to initialize...
timeout /t 5 /nobreak

echo.
echo Starting Kafka Broker in a new window...
start "Kafka_Broker" cmd /c "%KAFKA_DIR%\bin\windows\kafka-server-start.bat %KAFKA_DIR%\config\server.properties"

echo.
echo Both Zookeeper and Kafka should be running shortly!
echo Make sure to permit them through the Windows Firewall if asked.
echo Press any key to close this window...
pause >nul
