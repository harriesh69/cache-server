#!/usr/bin/env bash
set -e

echo "=== Running Standard Tests (Port 6379) ==="
sed '/^#/d' << 'EOF' | redis-cli -p 6379
# 1) Start clean
FLUSHALL

# 2) Common Commands
PING
ECHO Hello

# 3) Key/Value Operations
SET mykey myvalue
GET mykey
KEYS *
TYPE mykey
DEL mykey
SET session1 foo
EXPIRE session1 1
# after ~1s should return (nil)
GET session1         
RENAME session1 session2
GET session2

# 4) List Operations
RPUSH mylist a b c
LGET mylist
LLEN mylist
LPUSH mylist start
RPUSH mylist end
LPOP mylist
RPOP mylist
RPUSH mylist x y x z x
LREM mylist 2 x
LREM mylist 0 x
LINDEX mylist 1
LINDEX mylist -1
LSET mylist 1 new_val
LGET mylist

# 5) Hash Operations
HSET user:1 name Alice age 30 email alice@example.com
HGET user:1 email
HEXISTS user:1 address
HEXISTS user:1 name
HDEL user:1 age
HEXISTS user:1 age
HLEN user:1
HKEYS user:1
HVALS user:1
HGETALL user:1
HMSET user:2 name Bob age 25 city Paris
HGETALL user:2
EOF

echo ""
echo "=== Running LRU Eviction Tests (Port 6380, Capacity 3) ==="
# Start temporary server on port 6380, capacity 3, LRU policy, 1 worker
./my_redis_server 6380 3 lru 1 > /dev/null 2>&1 &
SERVER_PID=$!
sleep 1 # wait for server to start

sed '/^#/d' << 'EOF' | redis-cli -p 6380
SET A 1
SET B 2
SET C 3
# Access A so A becomes MRU. Now B is LRU.
GET A
# Add D. B should be evicted.
SET D 4
# B should return (nil)
GET B
# A, C, D should exist
GET A
GET C
GET D
EOF

kill $SERVER_PID
wait $SERVER_PID 2>/dev/null || true

echo ""
echo "=== Running LFU Eviction Tests (Port 6380, Capacity 3) ==="
# Start temporary server on port 6380, capacity 3, LFU policy, 1 worker
./my_redis_server 6380 3 lfu 1 > /dev/null 2>&1 &
SERVER_PID=$!
sleep 1

sed '/^#/d' << 'EOF' | redis-cli -p 6380
SET A 1
SET B 2
SET C 3
# Access A and B so their frequency becomes 2. C's frequency is 1.
GET A
GET B
# Add D. C should be evicted as the LFU.
SET D 4
# C should return (nil)
GET C
# A, B, D should exist
GET A
GET B
GET D
EOF

kill $SERVER_PID
wait $SERVER_PID 2>/dev/null || true

echo ""
echo "All tests completed!"
