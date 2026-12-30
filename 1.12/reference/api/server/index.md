# Server Classes

The base of a [secret store of your own](https://jaehyeon.me/desflow/latest/server/secrets/#custom-secret-store), from the `server` extra.

[Python API](https://jaehyeon.me/desflow/latest/reference/api/index.md) lists every name.

## desflow.server.SecretStore

Where a server reads the secrets of its simulations, when that is not its own database.

Write a subclass with `read`, and set `DESFLOW_SECRET_STORE` to `module:Class` for the server and each worker. It is made once, with no argument. Each method is an ordinary one, not `async`, and is called in a thread of its own. One that takes more than 30 seconds counts as failed. An error in `read` stops the start of the run, and its message is shown, so it must not hold a secret.

With `list`, `put` and `delete` as well, the Secrets page and the API change the store. Without them, they say that it is changed elsewhere.

### Methods:

#### delete

```python
delete(name)
```

Deletes a secret.

Parameters:

| Name   | Type  | Description | Default    |
| ------ | ----- | ----------- | ---------- |
| `name` | `str` | The secret. | *required* |

Source code in `src/desflow/server/secret_store.py`

```python
def delete(self, name: str) -> None:
    """Deletes a secret.

    Args:
        name: The secret.
    """
    raise NotImplementedError
```

#### list

```python
list()
```

Every secret, without its value.

Source code in `src/desflow/server/secret_store.py`

```python
def list(self) -> Sequence[SecretInfo]:
    """Every secret, without its value."""
    raise NotImplementedError
```

#### put

```python
put(name, value, simulations, actor)
```

Adds or replaces a secret.

Parameters:

| Name          | Type            | Description                                        | Default    |
| ------------- | --------------- | -------------------------------------------------- | ---------- |
| `name`        | `str`           | The environment variable that a run reads it from. | *required* |
| `value`       | `Optional[str]` | Its value, or None to keep the value it has.       | *required* |
| `simulations` | `Sequence[str]` | The simulations whose runs get it.                 | *required* |
| `actor`       | `Optional[str]` | Who asked for it, or None.                         | *required* |

Source code in `src/desflow/server/secret_store.py`

```python
def put(
    self,
    name: str,
    value: Optional[str],
    simulations: Sequence[str],
    actor: Optional[str],
) -> None:
    """Adds or replaces a secret.

    Args:
        name: The environment variable that a run reads it from.
        value: Its value, or None to keep the value it has.
        simulations: The simulations whose runs get it.
        actor: Who asked for it, or None.
    """
    raise NotImplementedError
```

#### read

```python
read(request)
```

The secrets of a simulation, by the environment variable each becomes.

Parameters:

| Name      | Type            | Description                          | Default    |
| --------- | --------------- | ------------------------------------ | ---------- |
| `request` | `SecretRequest` | The simulation that is about to run. | *required* |

Source code in `src/desflow/server/secret_store.py`

```python
def read(self, request: SecretRequest) -> Mapping[str, str]:
    """The secrets of a simulation, by the environment variable each becomes.

    Args:
        request: The simulation that is about to run.
    """
    raise NotImplementedError
```

## desflow.server.SecretRequest

```python
SecretRequest(simulation)
```

What the server asks a store for. A later version can add fields.

Attributes:

| Name         | Type  | Description                                      |
| ------------ | ----- | ------------------------------------------------ |
| `simulation` | `str` | The name of the simulation that is about to run. |

## desflow.server.SecretInfo

```python
SecretInfo(
    name,
    simulations,
    created_at=None,
    updated_at=None,
    updated_by=None,
)
```

What the server shows about a secret, which is everything but its value.

Attributes:

| Name          | Type                 | Description                                                        |
| ------------- | -------------------- | ------------------------------------------------------------------ |
| `name`        | `str`                | The environment variable that a run reads it from.                 |
| `simulations` | `Tuple[str, ...]`    | The simulations whose runs get it.                                 |
| `created_at`  | `Optional[datetime]` | When it was added, with a time zone, or None when it is not known. |
| `updated_at`  | `Optional[datetime]` | When it was last changed, or None.                                 |
| `updated_by`  | `Optional[str]`      | Who changed it, or None.                                           |
