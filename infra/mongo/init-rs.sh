#!/bin/bash
set -euo pipefail

echo "Waiting for MongoDB nodes to accept connections..."
for host in mongo1 mongo2 mongo3; do
  until mongosh --host "$host" --port 27017 --quiet --eval "db.adminCommand('ping').ok" >/dev/null 2>&1; do
    sleep 1
  done
  echo "  $host is up"
done

echo "Checking replica set rs0 status..."
if mongosh --host mongo1 --port 27017 --quiet --eval "rs.status().ok" >/dev/null 2>&1; then
  echo "Replica set rs0 already initialized."
else
  echo "Initializing replica set rs0..."
  mongosh --host mongo1 --port 27017 --quiet --eval '
    rs.initiate({
      _id: "rs0",
      members: [
        { _id: 0, host: "mongo1:27017", priority: 3 },
        { _id: 1, host: "mongo2:27017", priority: 2 },
        { _id: 2, host: "mongo3:27017", priority: 1 }
      ],
      settings: {
        electionTimeoutMillis: 3000,
        heartbeatIntervalMillis: 500
      }
    });
  '
fi

echo "Waiting for PRIMARY election..."
for i in $(seq 1 45); do
  IS_PRIMARY=$(mongosh --host mongo1 --port 27017 --quiet --eval "rs.isMaster().ismaster || rs.hello().isWritablePrimary" 2>/dev/null || echo "false")
  PRIMARY=$(mongosh --host mongo1 --port 27017 --quiet --eval "rs.hello().primary || ''" 2>/dev/null || echo "")
  if [ -n "$PRIMARY" ]; then
    echo "Replica set ready! Primary is: $PRIMARY"
    exit 0
  fi
  sleep 1
done

echo "Timed out waiting for replica set primary!"
exit 1
