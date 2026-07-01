#!/usr/bin/env bash
# Compiles the project on macOS/Linux (no Maven / external deps needed).
set -e
mkdir -p out
javac -d out $(find src -name "*.java")
echo "Done. Class files are in out/"
