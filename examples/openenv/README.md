# A Shop with a Hidden Fault, for OpenEnv

[OpenEnv](https://github.com/openenv/OpenEnv) is an open format for environments in which AI agents are trained and tested. This folder makes such an environment from the evaluations of a desflow server: a reset starts a simulation with a hidden fault, a step calls one tool, and the step that submits an answer gives the score, from 0 to 1, as its reward. Every other step gives 0. The simulation, its faults and the score stay on the server. The page [AI Agent Tests](https://jaehyeon.me/desflow/latest/test-your-systems/test-an-ai-agent/) explains them.

## Run It

Start a desflow server, from the root of a clone:

```bash
uv run --extra server --extra mcp desflow serve
```

In a second terminal, also from the root, upload the simulation:

```bash
curl -u user:password -X PUT -F "files=@docs/snippets/yaml/slow_orders.yaml;filename=main.yaml" \
  http://127.0.0.1:8090/api/v1/sims/slow-orders
```

In a third terminal, start the environment, in this folder:

```bash
uv run uvicorn app:app --port 8000
```

`play.py` holds a simple agent, and plays one episode with it. It prints each step. The number is the seed:

```bash
uv run python play.py 3
```

`train.py` plays many episodes with that agent, and keeps the setting with the highest mean reward:

```bash
uv run python train.py
```

The same seed gives the same episode. An episode also ends, with 0, when the agent has used all its calls. An episode needs the client's WebSocket connection, which `play.py` and `train.py` open, because each plain HTTP request of OpenEnv makes a new environment.

## Settings

| Variable | Default | What it is |
|---|---|---|
| `DESFLOW_URL` | `http://127.0.0.1:8090` | the address of the desflow server |
| `DESFLOW_USER`, `DESFLOW_PASSWORD` | `user`, `password` | its login |
| `DESFLOW_SIMULATION` | `slow-orders` | the simulation, which needs an `evaluation` block |

## Files

| File | What it holds |
|---|---|
| `environment.py` | the environment: a reset, the tools and the score |
| `app.py` | the web application that OpenEnv serves |
| `play.py` | a simple agent, and one episode that it plays |
| `train.py` | the training of that agent from its rewards |
| `openenv.yaml`, `validation/runtime.json` | the description that `openenv validate` reads, and a short episode for it |
| `pyproject.toml`, `uv.lock` | the packages, with versions of their own: desflow does not depend on OpenEnv |
| `Dockerfile` | an image of the environment, without the desflow server |

`uv run openenv validate . --level static` checks the description. In a container, set `DESFLOW_URL` to an address that the container can reach.
