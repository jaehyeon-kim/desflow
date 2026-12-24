# Commands from the pages of docs/server/.
# tests/docs/test_docs_server.py runs every section against a server of its own,
# except the ones that install desflow or start a server.

# --8<-- [start:install-uv]
uv tool install "desflow[server]>=1.5"
# --8<-- [end:install-uv]

# --8<-- [start:install-pip]
pip install "desflow[server]>=1.5"
# --8<-- [end:install-pip]

# --8<-- [start:serve]
desflow serve
# --8<-- [end:serve]

# --8<-- [start:upload]
curl -u user:password -X PUT -F "files=@main.yaml" \
  http://127.0.0.1:8090/api/v1/sims/shop
# --8<-- [end:upload]

# --8<-- [start:read]
curl -u user:password http://127.0.0.1:8090/api/v1/sims/shop
# --8<-- [end:read]

# --8<-- [start:start]
curl -u user:password --json '{"simulation": "shop", "until": 600}' \
  http://127.0.0.1:8090/api/v1/runs
# --8<-- [end:start]

# --8<-- [start:change]
curl -u user:password -X PATCH --json '{"params": {"Shop.resources.packers.current_cap": 4}}' \
  http://127.0.0.1:8090/api/v1/runs/$RUN_ID/params
# --8<-- [end:change]

# --8<-- [start:stop]
curl -u user:password -X POST http://127.0.0.1:8090/api/v1/runs/$RUN_ID/stop
# --8<-- [end:stop]

# --8<-- [start:upload-several]
curl -u user:password -X PUT \
  -F "files=@main.py" \
  -F "files=@data/orders.csv;filename=data/orders.csv" \
  http://127.0.0.1:8090/api/v1/sims/replay
# --8<-- [end:upload-several]

# --8<-- [start:upload-fault]
curl -u user:password -X PUT -F "files=@main.yaml" \
  http://127.0.0.1:8090/api/v1/sims/shop-fault
# --8<-- [end:upload-fault]

# --8<-- [start:start-with-values]
curl -u user:password --json @run.json http://127.0.0.1:8090/api/v1/runs
# --8<-- [end:start-with-values]

# --8<-- [start:follow]
curl -u user:password -N "http://127.0.0.1:8090/api/v1/runs/$RUN_ID/stream?types=event,change,status"
# --8<-- [end:follow]

# --8<-- [start:log]
curl -u user:password "http://127.0.0.1:8090/api/v1/runs/$RUN_ID/log?tail=20"
# --8<-- [end:log]

# --8<-- [start:history]
curl -u user:password "http://127.0.0.1:8090/api/v1/runs/$RUN_ID/telemetry?format=csv&path_id=Shop.stats.tasks.pack.wait_mean"
# --8<-- [end:history]

# --8<-- [start:clean-dry-run]
desflow clean --before 30d --dry-run
# --8<-- [end:clean-dry-run]

# --8<-- [start:clean]
desflow clean --before 30d --simulation shop --yes
# --8<-- [end:clean]

# --8<-- [start:schedule]
curl -u user:password --json @schedules/nightly-dataset.json \
  http://127.0.0.1:8090/api/v1/schedules
# --8<-- [end:schedule]

# --8<-- [start:schedule-off]
curl -u user:password -X PATCH --json '{"enabled": false}' \
  http://127.0.0.1:8090/api/v1/schedules/1
# --8<-- [end:schedule-off]

# --8<-- [start:run-script]
python run_shop.py nightly-check-1
# --8<-- [end:run-script]

# --8<-- [start:health]
curl http://127.0.0.1:8090/api/v1/health
# --8<-- [end:health]

# --8<-- [start:serve-others]
export DESFLOW_USER=jo
export DESFLOW_PASSWORD="$(cat ~/desflow-password.txt)"
desflow serve --host 0.0.0.0
# --8<-- [end:serve-others]

# --8<-- [start:serve-open]
DESFLOW_AUTH=none desflow serve
# --8<-- [end:serve-open]
