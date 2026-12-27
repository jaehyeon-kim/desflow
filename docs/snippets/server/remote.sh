# Commands from docs/server/from-a-terminal.md.
# tests/docs/test_docs_server.py runs every section but the first in this order, in one
# folder, against a server of its own.

# --8<-- [start:connect]
export DESFLOW_URL=https://desflow.example.com
export DESFLOW_USER=admin
export DESFLOW_PASSWORD="$(cat ~/desflow-password.txt)"
# --8<-- [end:connect]

# --8<-- [start:status]
desflow remote status
# --8<-- [end:status]

# --8<-- [start:push]
desflow remote sim push shop
desflow remote sim show shop
# --8<-- [end:push]

# --8<-- [start:push-file]
desflow remote sim push shop/main.yaml --name shop-two
desflow remote sim list
desflow remote sim delete shop-two --yes
desflow remote sim list --deleted
# --8<-- [end:push-file]

# --8<-- [start:sim]
desflow remote sim show shop --graph
desflow remote sim show shop --version 3845c415b002b355 --file main.yaml
# --8<-- [end:sim]

# --8<-- [start:run-wait]
desflow remote run start shop --until 8h --factor 0 --seed 7 --wait
# --8<-- [end:run-wait]

# --8<-- [start:run-values]
desflow remote run start shop --set Shop.resources.packers.current_cap=3 \
  --set Shop.arrival.orders.rate=0.8 --until 8h --factor 0 \
  --logical-start-time 2026-03-02T09:00:00+00:00 \
  --reason "three packers at the evening rate" --request-key evening-2026-03-02
# --8<-- [end:run-values]

# --8<-- [start:run-live]
RUN_ID=$(desflow remote run start shop --factor 0 --logical-start-time -1h --go-live-at now)
desflow remote run show $RUN_ID
# --8<-- [end:run-live]

# --8<-- [start:set]
desflow remote run set $RUN_ID Shop.resources.packers.current_cap=4 --reason "busy hour"
desflow remote run show $RUN_ID --changes
# --8<-- [end:set]

# --8<-- [start:look]
desflow remote run records $RUN_ID --types event --limit 3
desflow remote run log $RUN_ID --tail 20
# --8<-- [end:look]

# --8<-- [start:stop]
desflow remote run stop $RUN_ID
desflow remote run list --sim shop --status stopping,stopped --limit 5
# --8<-- [end:stop]

# --8<-- [start:follow]
desflow remote run records $RUN_ID --types event,change,status --follow
# --8<-- [end:follow]

# --8<-- [start:telemetry]
desflow remote run show $RUN_ID --graph
desflow remote run show $RUN_ID --movements
desflow remote run telemetry $RUN_ID
desflow remote run telemetry $RUN_ID --path Shop.stats.tasks.pack.wait_mean --csv > wait.csv
# --8<-- [end:telemetry]

# --8<-- [start:schedule]
desflow remote schedule create morning shop "0 6 * * *" --timezone Australia/Sydney \
  --until 8h --factor 0 --overlap skip --catchup all --max-catchup 3 --disabled
desflow remote schedule list
desflow remote schedule show 1
desflow remote schedule change 1 --cron "0 7 * * *" --on
desflow remote schedule delete 1 --yes
# --8<-- [end:schedule]

# --8<-- [start:secret]
desflow remote secret set SHOP_DB_PASSWORD --sim shop < password.txt
desflow remote secret set SHOP_DB_PASSWORD --sim shop --sim shop-night --keep
desflow remote secret list
desflow remote secret delete SHOP_DB_PASSWORD --yes
# --8<-- [end:secret]

# --8<-- [start:evaluation]
desflow remote evaluation start slow-orders --seed 1
desflow remote evaluation list --sim slow-orders
# --8<-- [end:evaluation]

# --8<-- [start:evaluation-show]
desflow remote evaluation show $EVALUATION_ID
# --8<-- [end:evaluation-show]

# --8<-- [start:json]
desflow remote run list --json --url http://127.0.0.1:8090
# --8<-- [end:json]
