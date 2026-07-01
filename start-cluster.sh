#!/usr/bin/env bash
# Launches a 3-node cluster, each node's logs in its own file, so you can
# demo self-healing without juggling 3 manual terminals.
# Run ./build.sh first. Stop everything with ./stop-cluster.sh
set -e
cd "$(dirname "$0")/out"
PEERS="n1@localhost:8081,n2@localhost:8082,n3@localhost:8083"

java -cp . com.yatin.selfheal.CacheNode --id=n1 --port=8081 --peers=$PEERS --rf=2 > ../n1.log 2>&1 &
echo $! > ../n1.pid
java -cp . com.yatin.selfheal.CacheNode --id=n2 --port=8082 --peers=$PEERS --rf=2 > ../n2.log 2>&1 &
echo $! > ../n2.pid
java -cp . com.yatin.selfheal.CacheNode --id=n3 --port=8083 --peers=$PEERS --rf=2 > ../n3.log 2>&1 &
echo $! > ../n3.pid

echo "Started n1 (pid $(cat ../n1.pid)), n2 (pid $(cat ../n2.pid)), n3 (pid $(cat ../n3.pid))"
echo "Logs: n1.log, n2.log, n3.log"
echo "Try:  curl -X PUT \"http://localhost:8081/cache/hello?ttlMs=60000\" -d world"
echo "Kill a node to demo self-healing:  kill -9 \$(cat n2.pid)"
echo "Stop everything:  ./stop-cluster.sh"
