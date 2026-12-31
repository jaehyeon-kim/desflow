# Commands from the pages of docs/server/.
# tests/docs/test_docs_server.py runs every section against a server of its own,
# except the ones that install desflow, start a server or need Docker.

# --8<-- [start:install-uv]
uv tool install "desflow[server]"
# --8<-- [end:install-uv]

# --8<-- [start:install-pip]
pip install "desflow[server]"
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
export DESFLOW_USER=admin
export DESFLOW_PASSWORD="$(cat ~/desflow-password.txt)"
desflow serve --host 0.0.0.0
# --8<-- [end:serve-others]

# --8<-- [start:serve-docs]
DESFLOW_ALLOWED_ORIGINS=https://docs.example.com desflow serve
# --8<-- [end:serve-docs]

# --8<-- [start:secret]
curl -u user:password -X PUT --json @secret.json \
  http://127.0.0.1:8090/api/v1/secrets/SHOP_DB_PASSWORD
# --8<-- [end:secret]

# --8<-- [start:secret-delete]
curl -u user:password -X DELETE \
  http://127.0.0.1:8090/api/v1/secrets/SHOP_DB_PASSWORD
# --8<-- [end:secret-delete]

# --8<-- [start:secret-key]
(umask 077; set -C; desflow serve --new-secret-key > ~/desflow-secret-key.txt)
export DESFLOW_SECRET_KEYS="$(cat ~/desflow-secret-key.txt)"
# --8<-- [end:secret-key]

# --8<-- [start:secret-store]
export PYTHONPATH=/srv/desflow-store
export DESFLOW_SECRET_STORE=folder_secrets:FolderSecrets
desflow serve
# --8<-- [end:secret-store]

# --8<-- [start:upload-slow-orders]
curl -u user:password -X PUT -F "files=@slow_orders.yaml;filename=main.yaml" \
  http://127.0.0.1:8090/api/v1/sims/slow-orders
# --8<-- [end:upload-slow-orders]

# --8<-- [start:upload-slow-orders-builder]
curl -u user:password -X PUT -F "files=@main.py" -F "files=@slow_orders.yaml" \
  http://127.0.0.1:8090/api/v1/sims/slow-orders
# --8<-- [end:upload-slow-orders-builder]

# --8<-- [start:mcp-connect]
claude mcp add --transport http desflow-server http://127.0.0.1:8090/mcp \
  --header "Authorization: Basic $(printf 'user:password' | base64)"
# --8<-- [end:mcp-connect]

# --8<-- [start:score-agent]
python score_agent.py 4
# --8<-- [end:score-agent]

# --8<-- [start:openenv-start]
git clone https://github.com/jaehyeon-kim/desflow
cd desflow/examples/openenv
uv run uvicorn app:app --port 8000
# --8<-- [end:openenv-start]

# --8<-- [start:openenv-play]
uv run python play.py 3
# --8<-- [end:openenv-play]

# --8<-- [start:openenv-train]
uv run python train.py
# --8<-- [end:openenv-train]

# --8<-- [start:evaluate]
curl -u user:password --json '{"simulation": "slow-orders", "seed": 1}' \
  http://127.0.0.1:8090/api/v1/evaluations
# --8<-- [end:evaluate]

# --8<-- [start:evaluate-connect]
claude mcp add --transport http shop-test \
  http://127.0.0.1:8090/evaluations/$EVALUATION_ID/mcp \
  --header "Authorization: Bearer $TOKEN"
# --8<-- [end:evaluate-connect]

# --8<-- [start:evaluation]
curl -u user:password http://127.0.0.1:8090/api/v1/evaluations/$EVALUATION_ID
# --8<-- [end:evaluation]

# --8<-- [start:compose-upgrade]
docker compose stop server worker
docker compose exec -T postgres pg_dump --username desflow --format custom desflow > desflow.dump
docker compose run --rm --no-deps -T --entrypoint tar server --create --file - --directory /data storage > storage.tar
sed -i.old 's/^\(DESFLOW_IMAGE=.*\):.*/\1:NEW/' .env
docker compose up --detach
# --8<-- [end:compose-upgrade]

# --8<-- [start:compose-back]
docker compose stop server worker
docker compose exec -T postgres dropdb --username desflow --maintenance-db postgres desflow
docker compose exec -T postgres createdb --username desflow --maintenance-db postgres desflow
docker compose exec -T postgres pg_restore --username desflow --dbname desflow < desflow.dump
docker compose run --rm --no-deps -T --entrypoint rm server -rf /data/storage
docker compose run --rm --no-deps -T --entrypoint tar server --extract --file - --directory /data < storage.tar
sed -i.old 's/^\(DESFLOW_IMAGE=.*\):.*/\1:OLD/' .env
docker compose up --detach
# --8<-- [end:compose-back]

# --8<-- [start:docker-run]
docker run --detach --name desflow --restart unless-stopped \
  --publish 127.0.0.1:8090:8090 \
  --volume desflow:/data \
  --env DESFLOW_PASSWORD="$(cat ~/desflow-password.txt)" \
  --stop-timeout 90 \
  ghcr.io/jaehyeon-kim/desflow:1.13.0
# --8<-- [end:docker-run]

# --8<-- [start:docker-clean]
docker exec desflow desflow clean --before 30d --yes
# --8<-- [end:docker-clean]

# --8<-- [start:docker-copy]
docker stop desflow
docker run --rm --volume desflow:/data --volume desflow-1.13.0:/copy --user root \
  ghcr.io/jaehyeon-kim/desflow:1.13.0 cp -a /data/. /copy
# --8<-- [end:docker-copy]

# --8<-- [start:docker-network]
docker network connect my-network desflow
# --8<-- [end:docker-network]

# --8<-- [start:serve-postgres]
pip install "desflow[server,postgres]"
export DESFLOW_DATABASE_URL="postgresql://desflow:$DATABASE_PASSWORD@db.example.com:5432/desflow"
desflow serve
# --8<-- [end:serve-postgres]

# --8<-- [start:serve-metrics]
pip install "desflow[server,otel]"
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
desflow serve
# --8<-- [end:serve-metrics]

# --8<-- [start:grafana]
files=https://raw.githubusercontent.com/jaehyeon-kim/desflow/main/docs/snippets/server/grafana
curl --output .odctl/grafana/dashboards/desflow.json $files/desflow.json
curl --output .odctl/grafana/alerting/desflow.yaml $files/desflow.yaml
odctl up telemetry
# --8<-- [end:grafana]

# --8<-- [start:serve-with-workers]
export DESFLOW_EXECUTOR=postgres
export DESFLOW_DATABASE_URL="postgresql://desflow:$DATABASE_PASSWORD@db.example.com:5432/desflow"
export DESFLOW_STORAGE_URI=s3://my-bucket/desflow
desflow serve
# --8<-- [end:serve-with-workers]

# --8<-- [start:worker]
export DESFLOW_DATABASE_URL="postgresql://desflow:$DATABASE_PASSWORD@db.example.com:5432/desflow"
export DESFLOW_STORAGE_URI=s3://my-bucket/desflow
export DESFLOW_MAX_RUNS=4
desflow worker
# --8<-- [end:worker]

# --8<-- [start:compose-up]
(umask 077; set -C; cat > .env <<END
DESFLOW_IMAGE=ghcr.io/jaehyeon-kim/desflow:1.13.0
DESFLOW_PASSWORD='$(cat ~/desflow-password.txt)'
DATABASE_PASSWORD='$(cat ~/database-password.txt)'
DESFLOW_SECRET_KEYS='$(docker run --rm ghcr.io/jaehyeon-kim/desflow:1.13.0 desflow serve --new-secret-key)'
END
)
docker compose up --detach
# --8<-- [end:compose-up]

# --8<-- [start:docker-worker]
docker run --detach --restart unless-stopped --stop-timeout 90 \
  --env DESFLOW_DATABASE_URL --env DESFLOW_STORAGE_URI --env DESFLOW_SECRET_KEYS \
  ghcr.io/jaehyeon-kim/desflow:1.13.0 desflow worker
# --8<-- [end:docker-worker]

# --8<-- [start:compose-backup]
docker compose exec -T postgres pg_dump --username desflow --format custom desflow > desflow.dump
docker compose exec -T server tar --create --file - --directory /data storage > storage.tar
# --8<-- [end:compose-backup]

# --8<-- [start:compose-restore]
docker compose up --detach --wait postgres
docker compose exec -T postgres pg_restore --username desflow --dbname desflow < desflow.dump
docker compose run --rm --no-deps -T --entrypoint tar server --extract --file - --directory /data < storage.tar
docker compose up --detach
# --8<-- [end:compose-restore]

# --8<-- [start:serve-upgrade]
cp -R ~/.desflow ~/desflow-copy
uv tool upgrade desflow
desflow serve
# --8<-- [end:serve-upgrade]
