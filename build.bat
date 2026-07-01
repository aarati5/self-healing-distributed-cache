@echo off
REM Compiles the project on Windows (no Maven / external deps needed).
if not exist out mkdir out
setlocal enabledelayedexpansion
set FILES=
for /r src %%f in (*.java) do set FILES=!FILES! "%%f"
javac -d out %FILES%
echo Done. Class files are in out\
