@echo off
echo ============================================
echo   文件传输客户端
echo ============================================
cd /d "%~dp0client"
if not exist "node_modules" (
    echo 正在安装客户端依赖...
    call npm install
)
echo.
if "%~1"=="" (
    echo 用法: start-client.bat ^<文件路径^> [分片大小MB] [初始并发数]
    echo 示例: start-client.bat "D:\test\largefile.zip" 5 3
    echo.
    set /p FILE="请输入要上传的文件路径: "
) else (
    set FILE=%~1
)
call node client.js "%FILE%" %2 %3
pause
