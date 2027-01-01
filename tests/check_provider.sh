#!/usr/bin/env bash
# Run only against the migrated synthetic CI stack.
set -euo pipefail
export COMPOSE_FILE=compose.yml:compose.ci.yml:compose.provider.yml
export PROVIDER_IMAGE="${TRACKER_IMAGE:-financetracker-tracker}"
export PROVIDER_DB_CONTAINER=financetracker-ci-db-1
export PROVIDER_NETWORK="${COMPOSE_PROJECT_NAME:-financetracker}-provider-ci"
export PROVIDER_UID="$(id -u)" PROVIDER_GID="$(id -g)"
export POSTGRES_DB=financetracker_ci
export TINKOFF_ACCOUNT_ID=demo TIMEZONE=Europe/Moscow
scratch="$(mktemp -d)"
export PROVIDER_SECRETS="$scratch/access"
compose=(docker compose --env-file "${APP_ENV_FILE:?}")
service=financetracker-provider
db="$("${compose[@]}" ps -q db)"
[[ "$(docker inspect -f '{{.Name}}' "$db")" == "/$PROVIDER_DB_CONTAINER" ]]
sql() {
  docker exec -i "$db" psql -XAtq -v ON_ERROR_STOP=1 -U financetracker_ci -d financetracker_ci
}
[[ "$(echo 'SELECT current_database()' | sql)" == financetracker_ci ]]
cleanup() {
  "${compose[@]}" rm -fs "$service"
  if [[ "$(docker network inspect -f '{{index .Labels "com.docker.compose.network"}}' "$PROVIDER_NETWORK" 2>/dev/null)" = provider ]]; then
    docker network rm "$PROVIDER_NETWORK" >/dev/null
  fi
  rm -rf -- "$scratch"
}
trap cleanup EXIT
bash scripts/provider_access.sh
sql <<'SQL'
INSERT INTO portfolio_snapshots(account_id,snapshot_date,snapshot_at,currency,total_value)
VALUES ('demo',CURRENT_DATE,now(),'RUB',100);
INSERT INTO portfolio_positions(snapshot_id,figi,ticker,instrument_type,quantity,currency,current_price,position_value)
SELECT id,'synthetic','DEMO','share',1,'RUB',100,100 FROM portfolio_snapshots;
INSERT INTO payout_calendar_events(account_id,figi,event_type,event_uid,payment_date,quantity,fetched_at,amount_per_unit,currency,source_event_type)
VALUES ('demo','synthetic','dividend','due',CURRENT_DATE+2,1,now(),10,'RUB','regular'),
       ('demo','synthetic','dividend','cancel',CURRENT_DATE+2,1,now(),10,'RUB','CANCELLED');
ALTER TABLE portfolio_snapshots ADD COLUMN private_extra text DEFAULT 'never-share';
SQL
"${compose[@]}" up -d --no-deps --no-build --pull never --wait --wait-timeout 60 "$service"
id="$("${compose[@]}" ps -q "$service")"
[[ -z "$(docker port "$id")" && "$(docker network inspect -f '{{.Internal}}' "$PROVIDER_NETWORK")" == true ]]
docker exec -i "$id" python - <<'PY'
from financetracker.provider.source import connect
from financetracker.provider.server import secret
import psycopg2
import os
assert os.getuid()!=0 and not {"TELEGRAM_BOT_TOKEN","TINVEST_API_TOKEN","REPORTER_SERVICE_KEY","DB_PASSWORD"} & os.environ.keys()
conn=connect(secret("password").decode())
with conn.cursor() as cur:
    cur.execute("SHOW transaction_read_only")
    assert cur.fetchone()[0]=="on"
    cur.execute("SHOW transaction_isolation")
    assert cur.fetchone()[0]=="repeatable read"
    conn.rollback()
    conn.set_session(readonly=False)
    for statement in ("UPDATE portfolio_snapshots SET currency='USD' WHERE false","SELECT private_extra FROM portfolio_snapshots","SELECT raw_payload_json FROM portfolio_positions","SELECT * FROM bot_notification_deliveries"):
        try:
            cur.execute(statement)
        except psycopg2.errors.InsufficientPrivilege:
            conn.rollback()
        else:
            raise AssertionError
PY
probe() {
  docker run --rm -i --pull never --network "$PROVIDER_NETWORK" --user "$PROVIDER_UID:$PROVIDER_GID" \
    -v "$PROVIDER_SECRETS/bearer:/run/secrets/bearer:ro" --entrypoint python "$PROVIDER_IMAGE" - "$1" < tests/check_provider.py
}
# HTTP must not listen on the database network.
docker exec -i "$id" python - <<'PY'
import socket
with socket.socket() as sock:
    sock.connect(("db",5432))
    host=sock.getsockname()[0]
with socket.socket() as sock:
    assert sock.connect_ex((host,8080))!=0
PY
probe 100.00
[[ "$(echo 'SELECT total_value FROM portfolio_snapshots' | sql)" == 100.00 ]]
echo "UPDATE portfolio_snapshots SET total_value=125 WHERE account_id='demo'" | sql
probe 125.00
# Regression checks for SQL bounds under the actual column grants.
sql <<'SQL'
INSERT INTO portfolio_snapshots(account_id,snapshot_date,snapshot_at,currency,total_value)
VALUES ('demo','2024-12-30','2024-12-30 16:00Z','RUB',100),
       ('demo','2025-01-01','2025-01-01 16:00Z','RUB',125);
INSERT INTO operations(account_id,operation_id,operation_type,state,date,amount,currency,figi,parent_operation_id)
SELECT 'demo',id,'OPERATION_TYPE_'||kind,'OPERATION_STATE_EXECUTED',at_time::timestamptz,amount,'RUB',issue,parent
FROM (VALUES ('base','INPUT','2024-12-30 16:00Z',300,NULL,NULL),
             ('early','INPUT','2024-12-30 16:01Z',20,NULL,NULL),
             ('pay','DIVIDEND','2024-12-31 21:00Z',100,'synthetic',NULL),
             ('fee','BROKER_FEE','2025-01-01 16:00Z',-1,NULL,'pay'),
             ('late','INPUT','2025-01-01 16:01Z',30,NULL,NULL),
             ('tax','DIVIDEND_TAX','2025-01-02 12:00Z',-13,NULL,'pay'),
             ('refund','TAX','2025-01-03 12:00Z',2,NULL,'tax'),
             ('cycle-a','TAX','2025-01-04 12:00Z',1,NULL,'cycle-b'),
             ('cycle-b','TAX','2025-01-05 12:00Z',1,NULL,'cycle-a'))
 AS t(id,kind,at_time,amount,issue,parent);
INSERT INTO operation_sync(account_id,synced_through) VALUES ('demo','2025-01-03 00:00Z');
SQL
docker exec -i "$id" python - <<'PY'
from datetime import datetime,UTC
from financetracker.provider.source import read
from financetracker.provider.server import secret
from financetracker.provider.protocol import execute
from financetracker.provider.common import Fault
period={"from":"2025-01-01","to":"2025-01-01"}
def check(name,p):
    method="portfolio_"+name
    db=read(secret("password").decode(),method,p)
    data,_,_=execute(method,p,db,b"test",datetime.now(UTC))
    return db,data
db,result=check("snapshot",{"date":"2025-01-01"})
assert len(db.snapshots)==1 and result["value"]==125
try:
    check("snapshot",{"date":"2024-12-31"})
except Fault as error:
    assert error.code=="no_snapshot" and str(error.details["before"])=="2024-12-30" and str(error.details["after"])=="2025-01-01"
else:
    raise AssertionError
db,result=check("performance",period)
assert len(db.snapshots)==2 and result["profit"]==5 and result["deposits"]==20
db,result=check("operations",period)
assert len(db.operations)==4 and result["total_count"]==3 and result["items"][0]["net"]==87
db,result=check("operations",dict(after_at="2025-01-01T15:00:00Z",through_at="2025-01-01T16:00:00Z",assets=["DEMO"]))
assert len(db.operations)==2 and result["total_count"]==1 and result["items"][0]["amount"]==-1
for day,n in (("2025-01-03",3),("2025-01-04",2)):
    db,data=check("operations",{"from":day,"to":day,"assets":["DEMO"]})
    assert len(db.operations)==n
    if n==3:
        assert data["total_count"]==1 and data["totals"][0]["amount"]==2
    else:
        assert data["total_count"]==0
PY
docker logs "$id" 2>&1 | python3 -c '
import json,sys,pathlib
for line in sys.stdin:
    row=json.loads(line)
    assert set(row.get("ctx",{})) <= {"method","status"}
    assert not any(v in line for v in ("synthetic-other","never-share","Authorization",pathlib.Path(sys.argv[1]).read_text().strip()))
' "$PROVIDER_SECRETS/bearer"
docker kill --signal=KILL "$id" >/dev/null
for unit in db tracker reporter bot; do
  [[ "$(docker inspect -f '{{.State.Health.Status}}' "$("${compose[@]}" ps -q "$unit")")" == healthy ]]
done
"${compose[@]}" up -d --no-deps --no-build --pull never --wait --wait-timeout 60 "$service"
probe 125.00
# Exercise the native exporter with no site packages against the isolated CI bridge.
sql <<'SQL'
SET TIME ZONE 'Europe/Moscow';
INSERT INTO portfolio_snapshots(account_id,snapshot_date,snapshot_at,currency,total_value)
SELECT 'demo',d::date,d,'RUB',CASE WHEN d < date_trunc('month',now()) THEN 100 ELSE 160 END
FROM generate_series(date_trunc('month',now()) - interval '2 days',now(),interval '1 day') AS d
ON CONFLICT (account_id,snapshot_date) DO UPDATE
SET snapshot_at=EXCLUDED.snapshot_at,total_value=EXCLUDED.total_value;
INSERT INTO portfolio_snapshots(account_id,snapshot_date,snapshot_at,currency,total_value)
VALUES ('another',CURRENT_DATE,now(),'RUB',999);
INSERT INTO operations(account_id,operation_id,operation_type,state,date,amount,currency)
VALUES ('demo','input','OPERATION_TYPE_INPUT','OPERATION_STATE_EXECUTED',date_trunc('month',now()),50,'RUB');
UPDATE operation_sync SET synced_through=now() WHERE account_id='demo';
SQL
python3 -ISB - "$("${compose[@]}" ps -q "$service")" "$scratch" <<'PY'
import json, os, sys
from pathlib import Path
sys.path.insert(0, str(Path.cwd() / "scripts"))
import export_launcher_iis as launcher

launcher.PROVIDER = sys.argv[1]
launcher.NETWORK = os.environ["PROVIDER_NETWORK"]
folder = Path(sys.argv[2])
launcher.publish(folder, folder / "access/bearer")
path = folder / "iis.json"
assert path.stat().st_mode & 0o777 == 0o600
data = json.loads(path.read_bytes())
assert data["balance_rub"] == 160 and data["month_percent"] == 10
assert 1 <= len(data["chart_percent"]) <= 31 and set(data["chart_percent"]) == {10}
PY
"${compose[@]}" stop "$service"
for unit in db tracker reporter bot; do
  [[ "$(docker inspect -f '{{.State.Health.Status}}' "$("${compose[@]}" ps -q "$unit")")" == healthy ]]
done
