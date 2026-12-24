#!/bin/sh
# Demo writer for the compose quick start: creates the tenant databases,
# then keeps adding and updating orders in them. herdlake polls the
# directory and installs its capture triggers itself (auto_install).
set -u

DIR=${DEMO_DIR:-/demo}
TENANTS=${DEMO_TENANTS:-20}
INTERVAL=${DEMO_INTERVAL_S:-0.5}

sql() {
    sqlite3 -cmd ".timeout 10000" "$1" "$2" >/dev/null || echo "demo writer: a write to $1 failed, going on"
}

i=1
while [ "$i" -le "$TENANTS" ]; do
    name=$(printf 'tenant%02d' "$i")
    if [ ! -f "$DIR/$name.db" ]; then
        # Built under a name herdlake ignores, then renamed, so herdlake
        # never sees a database without its table.
        tmp="$DIR/.$name.tmp"
        rm -f "$tmp"
        sqlite3 "$tmp" "CREATE TABLE orders (
            id INTEGER PRIMARY KEY,
            customer TEXT NOT NULL,
            amount_cents INTEGER NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT (datetime('now')));
          INSERT INTO orders (customer, amount_cents, status) VALUES ('customer 0', 1000, 'new');"
        mv "$tmp" "$DIR/$name.db"
    fi
    i=$((i + 1))
done
echo "demo writer: $TENANTS tenant databases in $DIR"

while true; do
    n=$((RANDOM % TENANTS + 1))
    db="$DIR/$(printf 'tenant%02d' "$n").db"
    if [ $((RANDOM % 4)) -eq 0 ]; then
        sql "$db" "UPDATE orders SET status = CASE status WHEN 'new' THEN 'paid' WHEN 'paid' THEN 'shipped' ELSE status END
                   WHERE id = (SELECT id FROM orders ORDER BY random() LIMIT 1);"
    else
        sql "$db" "INSERT INTO orders (customer, amount_cents, status)
                   VALUES ('customer $((RANDOM % 500))', $((RANDOM % 20000 + 100)), 'new');"
    fi
    sleep "$INTERVAL"
done
