#!/usr/bin/env bash
cd "$(dirname "$0")"
for f in n1.pid n2.pid n3.pid; do
  if [ -f "$f" ]; then
    kill -9 "$(cat "$f")" 2>/dev/null || true
    rm -f "$f"
  fi
done
echo "Cluster stopped."
