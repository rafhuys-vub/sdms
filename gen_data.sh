#!/usr/bin/env bash
# Create e5.events and fill it with synthetic rows, generated inside StarRocks
# (INSERT ... SELECT FROM generate_series).
#
#   ROWS=10000000 DAYS=30 BUCKETS=12 SKEW=0 ./gen_data.sh
#
#   ROWS     number of rows                                   (default 10M)
#   DAYS     number of daily range partitions, from 2026-01-01 (default 30)
#   BUCKETS  hash buckets (= tablets) per partition            (default 12)
#   REPLICAS replication_num                                   (default 3)
#   USERS    distinct user_id values                           (default 1M)
#   WRITE_QUORUM  MAJORITY | ONE | ALL                         (default MAJORITY)
#   USERS_TABLE   1 = also create the dimension table e5.users(user_id, ...), same
#                 BUCKETS / REPLICAS / HASH(user_id), unpartitioned  (default 0)
#   COLOCATE      colocation group name; puts e5.events (and e5.users) in that group
#                 ("colocate_with" property). Implies USERS_TABLE=1.  (default: none)
set -euo pipefail
cd "$(dirname "$0")"

ROWS=${ROWS:-10000000}
DAYS=${DAYS:-30}
BUCKETS=${BUCKETS:-12}
REPLICAS=${REPLICAS:-3}
USERS=${USERS:-1000000}
SKEW=${SKEW:-0}
WRITE_QUORUM=${WRITE_QUORUM:-MAJORITY}
COLOCATE=${COLOCATE:-}
USERS_TABLE=${USERS_TABLE:-0}
[[ -n "$COLOCATE" ]] && USERS_TABLE=1
COLO_PROP=""
[[ -n "$COLOCATE" ]] && COLO_PROP=", \"colocate_with\" = \"${COLOCATE}\""

sql() { docker compose exec -T starrocks-fe mysql -h127.0.0.1 -P9030 -uroot "$@"; }

END_DATE=$(date -d "2024-01-01 + ${DAYS} days" +%F)

# u_x: deterministic uniform number in [0,1) derived from the row number g
u() { echo "((CAST(murmur_hash3_32(concat('$1', CAST(g AS VARCHAR))) AS DOUBLE) + 2147483648) / 4294967296)"; }

if [[ "$SKEW" == "0" ]]; then
  USER_EXPR="CAST(floor($(u user) * ${USERS}) + 1 AS BIGINT)"
else
  # SKEW% of rows go to user_id = 1; the rest spread uniformly across 2..USERS
  USER_EXPR="CASE
    WHEN $(u user) * 100 < ${SKEW} THEN 1
    ELSE CAST(floor($(u user_tail) * (${USERS} - 1)) + 2 AS BIGINT)
  END"
fi

echo "creating e5.events: ${DAYS} partitions x ${BUCKETS} buckets x ${REPLICAS} replicas"
sql <<SQL
CREATE DATABASE IF NOT EXISTS e5;
DROP TABLE IF EXISTS e5.events FORCE;
CREATE TABLE e5.events (
    event_date DATE         NOT NULL,
    user_id    BIGINT       NOT NULL,
    event_id   BIGINT       NOT NULL,
    category   VARCHAR(16)  NOT NULL,
    amount     DECIMAL(12,2) NOT NULL,
    payload    VARCHAR(128) NOT NULL
)
DUPLICATE KEY (event_date, user_id)
PARTITION BY RANGE (event_date) (
    START ("2024-01-01") END ("${END_DATE}") EVERY (INTERVAL 1 DAY)
)
DISTRIBUTED BY HASH (user_id) BUCKETS ${BUCKETS}
PROPERTIES ("replication_num" = "${REPLICAS}", "write_quorum" = "${WRITE_QUORUM}"${COLO_PROP});
DROP TABLE IF EXISTS e5.users FORCE;
SQL

if [[ "$USERS_TABLE" == "1" ]]; then
  echo "creating e5.users: ${USERS} rows, ${BUCKETS} buckets, colocate_with='${COLOCATE}'"
  sql <<SQL
CREATE TABLE e5.users (
    user_id  BIGINT      NOT NULL,
    segment  VARCHAR(16) NOT NULL,
    country  VARCHAR(4)  NOT NULL,
    signup   DATE        NOT NULL
)
DUPLICATE KEY (user_id)
DISTRIBUTED BY HASH (user_id) BUCKETS ${BUCKETS}
PROPERTIES ("replication_num" = "${REPLICAS}"${COLO_PROP});
INSERT INTO e5.users
SELECT g,
       concat('seg_', CAST(CAST(floor($(u seg) * 8) AS INT) AS VARCHAR)),
       concat('c', CAST(CAST(floor($(u cty) * 50) AS INT) AS VARCHAR)),
       date_add('2020-01-01', CAST(floor($(u sig) * 1000) AS INT))
FROM TABLE(generate_series(1, ${USERS})) AS t(g);
SQL
fi

echo "generating ${ROWS} rows (users=${USERS}, skew=${SKEW}) ..."
start=$(date +%s)
sql <<SQL
INSERT INTO e5.events
SELECT
    date_add('2024-01-01', CAST(floor($(u day) * ${DAYS}) AS INT)),
    ${USER_EXPR},
    g,
    concat('cat_', CAST(CAST(floor($(u cat) * 20) AS INT) AS VARCHAR)),
    CAST($(u amt) * 1000 AS DECIMAL(12,2)),
    repeat(md5(CAST(g AS VARCHAR)), 4)
FROM TABLE(generate_series(1, ${ROWS})) AS t(g);
SQL
echo "done in $(( $(date +%s) - start ))s"

sql -t <<'SQL'
SELECT count(*) AS row_count, count(DISTINCT user_id) AS users FROM e5.events;
ADMIN SHOW REPLICA DISTRIBUTION FROM e5.events;
SQL
