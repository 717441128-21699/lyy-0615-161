@echo off
echo ============================================
echo   启动文件传输服务端
echo ============================================
cd /d "%~dp0server"
if not exist "node_modules" (
    echo 正在安装服务端依赖...
    call npm install
)
echo.
call npm start
pause
