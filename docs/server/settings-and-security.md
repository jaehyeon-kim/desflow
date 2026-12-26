# Settings and Security

`desflow serve` takes the address and the port as options and reads everything else from environment variables. It needs none of them to start.

---

## Settings

`--host` is `127.0.0.1` and `--port` is `8090` by default. The variables are:

| Variable | Default | Meaning |
|---|---|---|
| `DESFLOW_WORK_DIR` | `~/.desflow`, and `/data` in the [image](docker.md) | the folder of the server's data |
| `DESFLOW_DATABASE_URL` | `desflow.db` in that folder | another SQLite file, such as `sqlite:////data/desflow.db`, or a PostgreSQL database, such as `postgresql://user:password@host:5432/desflow` |
| `DESFLOW_STORAGE_URI` | `storage` in that folder | the folder of the simulations, versions and run files, such as `file:///srv/desflow` or `s3://bucket/desflow`. For a storage that speaks S3, add its address, as in `s3://bucket/desflow?endpoint_override=http://minio:9000&scheme=http` |
| `DESFLOW_STORAGE_ACCESS_KEY_ID`, `DESFLOW_STORAGE_SECRET_ACCESS_KEY` | none | the keys of an `s3://` storage, set together. Without them the usual `AWS_*` settings are used |
| `DESFLOW_MAX_RUNS` | the number of CPU cores | how many runs are active at once, on the server or on each worker |
| `DESFLOW_MAX_RUN_FILES_MB` | `1024` | how much of the files a run wrote is kept. The smallest are kept first, and the run's log names those left out |
| `DESFLOW_FAILURE_URL` | none | the address of the [failure notice](#get-a-notice-when-a-run-fails) |
| `DESFLOW_AUTH` | `basic` | `basic` asks for a login, `none` does not |
| `DESFLOW_USER`, `DESFLOW_PASSWORD` | `user`, `password` | the login, in ASCII characters. The user has no colon |
| `DESFLOW_ALLOW_DEFAULT_PASSWORD` | `false` | `true` lets the server listen on another address with the default password |
| `DESFLOW_SECRET_KEYS` | with SQLite, the file `secret.key` in the work folder | the keys that encrypt the [secrets](secrets.md), newest first, with commas between them |
| `DESFLOW_SECRET_STORE` | the server's database | a [store of your own](secrets.md#read-them-from-a-store-of-your-own) for the secrets, as `module:Class` |
| `DESFLOW_EXECUTOR` | `local` | `local` runs the simulations on the server, and `postgres` leaves them to [workers](workers.md) |
| `DESFLOW_MCP_CREATE` | `false` | `true` lets an AI agent [add simulations](ai-agents.md#let-an-agent-add-simulations) with the MCP tools |
| `DESFLOW_OTEL_RUN_METRICS` | `on` | `off` leaves the statistics of the runs out of the [metrics](monitoring.md) |

One server uses a database at a time, and a second one refuses to start. [When a Part Stops](workers.md#when-a-part-stops) says how to replace a server whose machine is lost. `desflow clean` and `desflow worker` read the same variables, so run them with the ones the server has.

The `OTEL_*` variables turn on the server's metrics, as [Monitoring with Grafana](monitoring.md) shows.

A run gets the environment of the server without the variables of this table, `DESFLOW_SECRET_*` and `OTEL_*`, with the [secrets](secrets.md) of its simulation, and with its own id as `DESFLOW_RUN_ID`. A blueprint can use it, for example in a topic name with `${DESFLOW_RUN_ID}`.

---

## Who Can Upload Can Run Code

A `main.py`, and a blueprint that uses `!python`, run as the user that started the server, with its files and its network. The server does not put them in a sandbox. Give the login, and write access to the storage folder, only to people who may run code on that machine. An [AI agent](ai-agents.md) that has the login could do the same through the REST API. In a [test](test-an-agent.md), it gets a token that opens the tools of that test only.

### One Login, No Roles

There is one login for everyone, and the REST API uses the same one. There are no roles and no access tokens. [Single sign-on](#add-single-sign-on) needs a proxy. The server records the user name of the login on each run, change, schedule and secret, so the records do not tell apart the people who share it. An upload records its time, but no name. While the password is the default one, the server answers requests to `localhost` and `127.0.0.1` only, so set your own before you put a reverse proxy with another name in front of it.

---

## Serve Other Machines

Only the server's own machine can reach `127.0.0.1`. To listen on another address, set a password of your own first. `localhost` counts as another address, so give `127.0.0.1` instead. The server refuses to start with the default password, because it is printed on this page:

```bash title="docs/snippets/server/commands.sh:serve-others"
export DESFLOW_USER=jo
export DESFLOW_PASSWORD="$(cat ~/desflow-password.txt)"
desflow serve --host 0.0.0.0
```

A browser that logged in keeps a cookie for 14 days. The key that signs it is the file `ui-secret` in the work folder. A new password ends every login made with the old one.

The server speaks HTTP, which sends the password without encryption. Outside a network you trust, put it behind a reverse proxy that adds HTTPS.

`DESFLOW_ALLOW_DEFAULT_PASSWORD=true` is for a [container](docker.md) whose port is published on `127.0.0.1` only.

### Add Single Sign-on

Single sign-on needs a proxy too, and version 1.12.0 or later of the server. The proxy logs people in, and sends the server's own login with each request. The pages and the REST API then ask nobody for it. This is a file for Apache:

```apache title="docs/snippets/server/proxy.conf"
# Apache in front of a desflow server: people log in at their identity provider, and
# Apache sends the one login of the server with each request.
# It needs Apache 2.4.47 or later with mod_ssl, mod_headers, mod_proxy, mod_proxy_http
# and mod_auth_openidc.
<VirtualHost *:443>
  ServerName desflow.example.com
  SSLEngine on
  SSLCertificateFile /etc/ssl/desflow.crt
  SSLCertificateKeyFile /etc/ssl/desflow.key

  # Who may log in, from your identity provider
  OIDCProviderMetadataURL https://login.example.com/.well-known/openid-configuration
  OIDCClientID desflow
  OIDCClientSecret ${OIDC_CLIENT_SECRET}
  OIDCRedirectURI https://desflow.example.com/redirect_uri
  OIDCCryptoPassphrase ${OIDC_PASSPHRASE}

  <Location "/">
    AuthType openid-connect
    # Only this group may come in: whoever does can run code on the server.
    # Require valid-user would let in everybody who has an account
    Require claim groups:desflow-users
    # The login of the desflow server: printf 'jo:password' | base64
    RequestHeader set Authorization "Basic ${DESFLOW_LOGIN}"
    ProxyPass "http://127.0.0.1:8090/" upgrade=websocket
    ProxyPreserveHost On
  </Location>
</VirtualHost>
```

**Let in only the people who may run code on that machine.** The line `Require claim` asks for a group, and the name of the claim, here `groups`, depends on your identity provider.

The file was tried with Apache 2.4.67 and a password file of Apache in place of the identity provider. The lines that start with `OIDC` and the line `Require claim` follow the documentation of [mod_auth_openidc](https://github.com/OpenIDC/mod_auth_openidc). Give Apache the three variables in its own environment, so that no secret is in the file.

- **Another proxy** must do the same three things: log people in, set this one `Authorization` header for everybody, and pass WebSockets on, because the pages keep one open.
- **Records:** all these people share one login, so the server does not tell them apart.
- **Scripts** cannot log in at an identity provider. Let them use the server's own address and login.
- **Keep the login on the server.** With `DESFLOW_AUTH=none` it answers only to `localhost` and `127.0.0.1`, and gives `400 Invalid host header` to the name of a proxy.

---

## Serve Without a Login

On a machine that only you use, this leaves the login out:

```bash title="docs/snippets/server/commands.sh:serve-open"
DESFLOW_AUTH=none desflow serve
```

The server then listens on `127.0.0.1` only, and refuses a request to any other host name. A request can name who makes it in its `actor` field, which the login otherwise decides.

---

## Get a Notice When a Run Fails

With `DESFLOW_FAILURE_URL`, the server sends a `POST` with JSON to that address for each run that ends as `failed` or `lost`:

| Field | Meaning |
|---|---|
| `text` | one sentence for a person, under the name that chat tools read |
| `run_id`, `simulation`, `version`, `status`, `exit_code` | the run and how it ended |
| `schedule`, `scheduled_for` | the schedule that started it, or `null` |
| `started_at`, `ended_at` | its times |

The notice does not hold the run's log, because a log can contain data that should not leave the server. A run that somebody asked to stop sends none. When the address does not answer, the server tries again for an hour. The same notice can come twice if the server stops while it sends one, and the `run_id` shows it.

---

## Read the Server's Log

The server writes its own log to the terminal in which `desflow serve` runs. With Docker, `docker logs desflow` shows it. It holds the start and the stop, the runs that were lost, and the errors of the server itself. A simulation that fails does not write there: its error and its log are on the page of the [run](runs.md), and [a notice](#get-a-notice-when-a-run-fails) can tell you. A refused login is not logged, so look for those in the log of the proxy.

---

## Check That the Server Works

`GET /api/v1/health` is the one route that answers without a login, so a monitor can use it:

```bash title="docs/snippets/server/commands.sh:health"
curl http://127.0.0.1:8090/api/v1/health
```

```json
{"status":"ok"}
```

The status code is `200`, or `503` when the database or the storage cannot be reached or the scheduler has not looked for due schedules for 30 seconds. With the login, the answer also says which part does not work, how many runs are active and how many `workers` there are.

**It stays `200` when all [workers](workers.md) are gone,** because the server itself works. The runs then wait. To be told, watch the metric `desflow.workers`, as [Monitoring](monitoring.md#get-an-alert-when-a-run-fails) shows.
