# Generated Values

Payloads and generators for Python code. [Python API](https://jaehyeon.me/desflow/latest/reference/api/index.md) lists every name.

## desflow.values.Template

```python
Template(
    payload,
    name=None,
    vars=None,
    vars_once=None,
    check=True,
)
```

A payload of generated values, for a builder or low-level script.

Return it from a task function and the task renders it when the finished event is published, or call `render` in your own code. It is the same mapping a blueprint's `payload` takes: a mapping whose values may be generators (`{"gen": "uniform", "low": 2, "high": 200}`), or one generator that gives a mapping or null. A null gives an event whose value is null, which a Kafka sink with `envelope` off writes as a tombstone.

Example

```python
order = Template(
    {"order_id": {"gen": "uuid"}, "amount": {"gen": "uniform", "low": 2, "high": 200}},
    name="place_order",
)

@app.task(service_id="packing", resource_id="packers")
def place_order(task_id):
    return order
```

Attributes:

| Name            | Type             | Description                                                                                                                                                                                                                                                                                                                                              |
| --------------- | ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`          | `Optional[str]`  | What the template is called; it names the random sequences of its generators, so give two templates different names. A name with dots is a path: tasks.wash gives its generators the random sequences of a blueprint's tasks.wash.payload. A name with a dot and a section word can share a sequence and a counter with a key nested in another element. |
| `payload`       | `Any`            | The validated mapping.                                                                                                                                                                                                                                                                                                                                   |
| `vars`          | `Dict[str, Any]` | The named values a vars key would hold, evaluated before the payload.                                                                                                                                                                                                                                                                                    |
| `vars_once`     | `Dict[str, Any]` | The same, evaluated once for each entity.                                                                                                                                                                                                                                                                                                                |
| `uses_previous` | `bool`           | Whether a generator in it is a previous, so the task that renders it keeps its last payload.                                                                                                                                                                                                                                                             |
| `looks_up`      | `Set[str]`       | The tasks a lookup in it names. A task that renders it does not go on before each of them has a row.                                                                                                                                                                                                                                                     |

Parameters:

| Name        | Type                          | Description                                                                                                           | Default    |
| ----------- | ----------------------------- | --------------------------------------------------------------------------------------------------------------------- | ---------- |
| `payload`   | `Any`                         | A mapping, or one generator that gives a mapping or null.                                                             | *required* |
| `name`      | `Optional[str]`               | What the template is called.                                                                                          | `None`     |
| `vars`      | `Optional[Mapping[str, Any]]` | Named values, each seeing the ones before it by name.                                                                 | `None`     |
| `vars_once` | `Optional[Mapping[str, Any]]` | Named values made once for each entity.                                                                               | `None`     |
| `check`     | `bool`                        | Whether to check the generators now, such as that a row file exists; a blueprint has checked them when it was loaded. | `True`     |

Raises:

| Type              | Description                                                                                                              |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `ValidationError` | If a generator or a mapping is not valid.                                                                                |
| `ValueError`      | If a check finds a problem, such as a row file that does not exist (a relative path is read from the working directory). |

Source code in `src/desflow/values/template.py`

```python
def __init__(
    self,
    payload: Any,
    name: Optional[str] = None,
    vars: Optional[Mapping[str, Any]] = None,
    vars_once: Optional[Mapping[str, Any]] = None,
    check: bool = True,
):
    """
    Args:
        payload: A mapping, or one generator that gives a mapping or null.
        name: What the template is called.
        vars: Named values, each seeing the ones before it by name.
        vars_once: Named values made once for each entity.
        check: Whether to check the generators now, such as that a `row` file
            exists; a blueprint has checked them when it was loaded.

    Raises:
        pydantic.ValidationError: If a generator or a mapping is not valid.
        ValueError: If a check finds a problem, such as a `row` file that does not
            exist (a relative path is read from the working directory).
    """
    # An unnamed template has a key from the process's creation order, so two
    # never share a counter or a row cursor. A run names the random sequences of
    # its generators by the order of renders instead (`TemplateNumbers`), so two
    # builds of one code give one sequence.
    self.name = name
    self.key: str = _key_of(name, None if name else _next_serial())
    # A name is a path: "tasks.wash" gives the generators the places a blueprint's
    # `tasks.wash.payload` has, and so the same random sequences
    base = tuple(self.key.split("."))
    self.payload: Any = payload_adapter().validate_python(payload)
    self.vars: Dict[str, Any] = values_adapter().validate_python(dict(vars or {}))
    self.vars_once: Dict[str, Any] = values_adapter().validate_python(
        dict(vars_once or {})
    )
    bind(self.payload, base + ("payload",), overwrite=False)
    bind(self.vars, base + ("vars",), overwrite=False)
    bind(self.vars_once, base + ("vars_once",), overwrite=False)
    # Whether a task that renders this template keeps its last payload for it
    self.uses_previous: bool = any(
        True
        for place in (self.payload, self.vars, self.vars_once)
        for _ in generators_in(place, (Previous,))
    )
    self.looks_up: Set[str] = {
        node.task
        for place in (self.payload, self.vars, self.vars_once)
        for _, node in generators_in(place, (Lookup,))
    }
    if check:
        self._check(base)
```

### Methods:

#### bind

```python
bind(entity=None, **fields)
```

The template with an entity and fixed fields, rendered by the task that publishes it. `fields` are written over the generated ones.

Parameters:

| Name       | Type  | Description                                    | Default |
| ---------- | ----- | ---------------------------------------------- | ------- |
| `entity`   | `Any` | The entity whose attributes are read, or None. | `None`  |
| `**fields` | `Any` | Fields written over the generated ones.        | `{}`    |

Source code in `src/desflow/values/template.py`

```python
def bind(self, entity: Any = None, **fields: Any) -> "BoundPayload":
    """The template with an entity and fixed fields, rendered by the task that
    publishes it. `fields` are written over the generated ones.

    Args:
        entity: The entity whose attributes are read, or None.
        **fields: Fields written over the generated ones.
    """
    return BoundPayload(self, entity, fields)
```

#### render

```python
render(context, entity=None)
```

Evaluates the template at the simulation time now.

Parameters:

| Name      | Type  | Description                                              | Default    |
| --------- | ----- | -------------------------------------------------------- | ---------- |
| `context` | `Any` | The SimulationContext of the run.                        | *required* |
| `entity`  | `Any` | The entity whose attributes attr reads; none by default. | `None`     |

Returns:

| Type                       | Description                                                                 |
| -------------------------- | --------------------------------------------------------------------------- |
| `Optional[Dict[str, Any]]` | Optional\[Dict[str, Any]\]: The mapping, as plain Python data, or None when |
| `Optional[Dict[str, Any]]` | the payload is one generator that gave null.                                |

Source code in `src/desflow/values/template.py`

```python
def render(self, context: Any, entity: Any = None) -> Optional[Dict[str, Any]]:
    """Evaluates the template at the simulation time now.

    Args:
        context: The `SimulationContext` of the run.
        entity: The entity whose attributes `attr` reads; none by default.

    Returns:
        Optional[Dict[str, Any]]: The mapping, as plain Python data, or None when
        the payload is one generator that gave null.
    """
    return _runtime(context).render(self, entity)
```

## desflow.values.BoundPayload

```python
BoundPayload(
    template, entity=None, fields=None, attributes=None
)
```

A `Template` bound to an entity and to fields that overwrite generated ones, such as the `id_field` of a task. A task renders it where it would publish a plain payload.

Attributes:

| Name         | Type             | Description                                                                                                   |
| ------------ | ---------------- | ------------------------------------------------------------------------------------------------------------- |
| `template`   | `Template`       | The template.                                                                                                 |
| `entity`     |                  | The entity whose attributes attr reads, or None for the task's own.                                           |
| `fields`     | `Dict[str, Any]` | Fields written over the generated mapping.                                                                    |
| `attributes` | `List[str]`      | Names of entity attributes written over the mapping, each under its own name, read when the payload is built. |

Source code in `src/desflow/values/template.py`

```python
def __init__(
    self,
    template: Template,
    entity: Any = None,
    fields: Optional[Mapping[str, Any]] = None,
    attributes: Optional[List[str]] = None,
):
    self.template = template
    self.entity = entity
    self.fields: Dict[str, Any] = dict(fields or {})
    self.attributes: List[str] = list(attributes or [])
```

### Methods:

#### render

```python
render(context)
```

Evaluates the template, then writes `fields` over it.

Parameters:

| Name      | Type  | Description                                          | Default    |
| --------- | ----- | ---------------------------------------------------- | ---------- |
| `context` | `Any` | The simulation context that holds the value runtime. | *required* |

Returns:

| Type                       | Description                                                             |
| -------------------------- | ----------------------------------------------------------------------- |
| `Optional[Dict[str, Any]]` | Optional\[Dict[str, Any]\]: The mapping, or None when the template gave |
| `Optional[Dict[str, Any]]` | null and there are no fields or attributes to write over it.            |

Raises:

| Type                   | Description                                                                                                                        |
| ---------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `ValueGenerationError` | If the template gives something other than a mapping or null, or gives null while there are fields or attributes to write over it. |

Source code in `src/desflow/values/template.py`

```python
def render(self, context: Any) -> Optional[Dict[str, Any]]:
    """Evaluates the template, then writes `fields` over it.

    Args:
        context: The simulation context that holds the value runtime.

    Returns:
        Optional[Dict[str, Any]]: The mapping, or None when the template gave
        null and there are no fields or attributes to write over it.

    Raises:
        ValueGenerationError: If the template gives something other than a
            mapping or null, or gives null while there are fields or attributes
            to write over it.
    """
    values = _runtime(context)
    return values.render(
        self.template, self.entity, extras=self.fields, attributes=self.attributes
    )
```

## desflow.values.generator

```python
generator(spec)
```

Validates one generator written as a mapping, such as `{"gen": "uniform", "low": 2, "high": 200}`, and gives the typed object.

Pass the result where a builder method takes a value, such as `attributes` of `add_arrival`, `items` of `add_store`, `set` of a scenario step, or the `value` of an `on` action. The place gives it its random sequence when it is added. A `row` is read from the working directory when the place is added, and a missing file raises `ValueError` there.

Parameters:

| Name   | Type  | Description                 | Default    |
| ------ | ----- | --------------------------- | ---------- |
| `spec` | `Any` | The generator as a mapping. | *required* |

Raises:

| Type              | Description                    |
| ----------------- | ------------------------------ |
| `ValidationError` | If the generator is not valid. |

Source code in `src/desflow/values/template.py`

```python
def generator(spec: Any) -> Any:
    """Validates one generator written as a mapping, such as `{"gen": "uniform",
    "low": 2, "high": 200}`, and gives the typed object.

    Pass the result where a builder method takes a value, such as `attributes` of
    `add_arrival`, `items` of `add_store`, `set` of a scenario step, or the `value`
    of an `on` action. The place gives it its random sequence when it is added.
    A `row` is read from the working directory when the place is added, and a missing
    file raises `ValueError` there.

    Args:
        spec: The generator as a mapping.

    Raises:
        pydantic.ValidationError: If the generator is not valid.
    """
    return generator_adapter().validate_python(spec)
```

## desflow.values.ValueGenerationError

Bases: `ValueError`

A generator could not give its value: a bad argument, a missing var, a draw from an empty choice. The message names the place in the file.

## desflow.values.ValueRuntime

```python
ValueRuntime(
    seed,
    env,
    sampler=None,
    context=None,
    live_scope=None,
    stop=None,
)
```

The state the generators of one run share, and the means to evaluate them.

Attributes:

| Name      | Type            | Description                                                                                   |
| --------- | --------------- | --------------------------------------------------------------------------------------------- |
| `seed`    | `Optional[int]` | The seed every generator's random sequence comes from; None gives a different run each time.  |
| `context` |                 | The SimulationContext, which call passes to a function and sample of a service draws through. |

Parameters:

| Name         | Type                           | Description                                                                                                       | Default    |
| ------------ | ------------------------------ | ----------------------------------------------------------------------------------------------------------------- | ---------- |
| `seed`       | `Optional[int]`                | The run's seed, or None.                                                                                          | *required* |
| `env`        | `Any`                          | The environment, for the simulation clock, its start and its zone.                                                | *required* |
| `sampler`    | `Any`                          | The run's Sampler, for sample of a service.                                                                       | `None`     |
| `context`    | `Any`                          | The SimulationContext.                                                                                            | `None`     |
| `live_scope` | `Optional[LiveScope]`          | The run's LiveScope, for the scope a generator reads outside a task; None gives a scope of the environment alone. | `None`     |
| `stop`       | `Optional[Callable[[], None]]` | Stops the run, for a replay whose rows end with on_end: stop; None stops the environment.                         | `None`     |

Source code in `src/desflow/values/runtime.py`

```python
def __init__(
    self,
    seed: Optional[int],
    env: Any,
    sampler: Any = None,
    context: Any = None,
    live_scope: Optional["LiveScope"] = None,
    stop: Optional[Callable[[], None]] = None,
):
    """
    Args:
        seed: The run's seed, or None.
        env: The environment, for the simulation clock, its start and its zone.
        sampler: The run's `Sampler`, for `sample` of a service.
        context: The `SimulationContext`.
        live_scope: The run's `LiveScope`, for the scope a generator reads
            outside a task; None gives a scope of the environment alone.
        stop: Stops the run, for a replay whose rows end with `on_end: stop`;
            None stops the environment.
    """
    self.seed = seed
    self.env = env
    self.sampler = sampler
    self.context = context
    self._live = live_scope
    self._stop = stop
    # With no seed the sequences still differ from node to node
    self._entropy = seed if seed is not None else np.random.SeedSequence().entropy
    self._streams: Dict[str, np.random.Generator] = {}
    self._counters: Dict[str, int] = {}
    self._free = 0
    from desflow.values.template import numbers_of

    # The keys of the unnamed templates, shared by every run of the context
    self._template_numbers = numbers_of(context)
    self._once: Dict[Any, Dict[str, Dict[str, Any]]] = {}
    self._seen: Dict[str, Set[str]] = {}
    self._fakers: Dict[str, Any] = {}
    self._rows: Dict[str, "_RowCursor"] = {}
    self._expressions: Dict[str, Expression] = {}
    # The finished payloads of the tasks that something looks up, by task
    self._kept: Dict[str, "_Rows"] = {}
    # The tasks whose last payload `previous` reads, and that payload by stream
    self._previous_tasks: Set[str] = set()
    self._last: Dict[Tuple[str, Any], Mapping[str, Any]] = {}
    # What each `repeat` being evaluated has drawn with `distinct`, innermost last
    self._frames: List[Dict[str, Set[int]]] = []
    # For each task whose start was refused for want of a row: when the first was
    # and how many there have been
    self._refused: Dict[str, List[Any]] = {}
    # While a task's finish step is tried: the vars it draws again on a repeat,
    # the `unique` values the try has given and the counts before it
    self._redrawn: Optional[FrozenSet[str]] = None
    self._try_seen: List[Tuple[str, str]] = []
    self._try_counters: Dict[str, int] = {}
    # The bare names each `unique` generator reads, and whether its value is fixed
    # by what it reads
    self._unique_reads: Dict[int, Set[str]] = {}
    self._unique_fixed: Dict[int, bool] = {}
    # The generators and templates met so far, by `id`
    self._prepared: Dict[int, _Prepared] = {}
```

### Attributes

#### refused

```python
refused
```

The starts that were refused and not yet noted, by task, as they are at any time.

#### zone

```python
zone
```

tzinfo: The run's time zone.

### Methods:

#### aggregate

```python
aggregate(node, scope)
```

The value of an `aggregate`.

Parameters:

| Name    | Type        | Description                     | Default    |
| ------- | ----------- | ------------------------------- | ---------- |
| `node`  | `Aggregate` | The generator.                  | *required* |
| `scope` | `Scope`     | What the expressions here read. | *required* |

Returns:

| Name  | Type  | Description                                                |
| ----- | ----- | ---------------------------------------------------------- |
| `Any` | `Any` | The mean, sum, minimum, maximum or count of the rows kept. |

Raises:

| Type         | Description                                                                                                                 |
| ------------ | --------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If where or the path cannot be read from a row, a value is not a number, or there is no row for a mean, minimum or maximum. |

Source code in `src/desflow/values/runtime.py`

```python
def aggregate(self, node: Aggregate, scope: Scope) -> Any:
    """The value of an `aggregate`.

    Args:
        node: The generator.
        scope: What the expressions here read.

    Returns:
        Any: The mean, sum, minimum, maximum or count of the rows kept.

    Raises:
        ValueError: If `where` or the path cannot be read from a row, a value is not
            a number, or there is no row for a mean, minimum or maximum.
    """
    rows = self._rows_of(node, node.task)
    path = node.path
    if (
        node.where is None
        and path is not None
        and "." not in path
        and node.function != "count"
    ):
        first = max(
            rows.start, len(rows.entries) - (node.last or len(rows.entries))
        )
        try:
            cells = [row[path] for _, row in rows.entries[first:]]
        except KeyError:
            cells = []  # a field that a row lacks
        if cells and _REAL_TYPES.issuperset(map(type, cells)):
            # Newest first, as below, because the order can change a sum of floats
            cells.reverse()
            return self._reduce(node, cells)
    expression = None
    names: Dict[str, Any] = {}
    loops: Dict[str, Any] = {}
    reading = scope
    if node.where is not None:
        expression = self._expressions.get(node.where)
        if expression is None:
            expression = self._expressions[node.where] = Expression(
                node.where, names=ANY_NAME
            )
        # A field of the row is read before any reserved name, such as `t`
        reading = scope._with(names=names, loops=loops)
    values: List[Any] = []
    for _, row in rows.newest():
        if expression is not None:
            names.clear()
            names.update(scope.names)
            names.update(row)
            loops.clear()
            loops.update(scope.loops)
            loops.update(row)
            try:
                if not expression.evaluate(reading):
                    continue
            except ValueError as exc:
                raise node.fail(f"where: {exc}") from None
        if node.function == "count":
            values.append(1)
        else:
            try:
                values.append(part_of(row, node.path))
            except KeyError as exc:
                raise node.fail(f"task '{node.task}': {exc.args[0]}") from None
        if len(values) == node.last:
            break
    return self._reduce(node, values)
```

#### cells_of

```python
cells_of(node)
```

The rows and the list of values that a plain `lookup` of one field draws from, or None when it needs `lookup`.

Parameters:

| Name   | Type     | Description    | Default    |
| ------ | -------- | -------------- | ---------- |
| `node` | `Lookup` | The generator. | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def cells_of(self, node: Lookup) -> Optional[Tuple["_Rows", List[Any]]]:
    """The rows and the list of values that a plain `lookup` of one field draws
    from, or None when it needs `lookup`.

    Args:
        node: The generator.
    """
    rows, path = self._kept.get(node.task), node.path
    if (
        rows is None
        or not rows.fixed
        or path is None
        or "." in path
        or not _is_plain_lookup(node)
    ):
        return None
    return rows, rows.column(path)
```

#### condition

```python
condition(node, text, scope)
```

Whether an expression written in a generator holds.

Parameters:

| Name    | Type    | Description                             | Default    |
| ------- | ------- | --------------------------------------- | ---------- |
| `node`  | `Gen`   | The generator, or the value, to act on. | *required* |
| `text`  | `str`   | The expression.                         | *required* |
| `scope` | `Scope` | What the expressions here read.         | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def condition(self, node: Gen, text: str, scope: Scope) -> bool:
    """Whether an expression written in a generator holds.

    Args:
        node: The generator, or the value, to act on.
        text: The expression.
        scope: What the expressions here read.
    """
    expression = self._expressions.get(text)
    if expression is None:
        expression = self._expressions[text] = Expression(text, names=ANY_NAME)
    try:
        return bool(expression.evaluate(scope))
    except ValueError as exc:
        raise node.fail(str(exc)) from None
```

#### copy

```python
copy(value)
```

A mapping or list copied, so a payload never shares a var or an attribute with the entity.

Parameters:

| Name    | Type  | Description | Default    |
| ------- | ----- | ----------- | ---------- |
| `value` | `Any` | The value.  | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def copy(self, value: Any) -> Any:
    """A mapping or list copied, so a payload never shares a var or an attribute
    with the entity.

    Args:
        value: The value.
    """
    return copy.deepcopy(value) if isinstance(value, (dict, list)) else value
```

#### count

```python
count(node)
```

How many times `node` has been asked for a count; the call counts.

Parameters:

| Name   | Type  | Description                             | Default    |
| ------ | ----- | --------------------------------------- | ---------- |
| `node` | `Gen` | The generator, or the value, to act on. | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def count(self, node: Gen) -> int:
    """How many times `node` has been asked for a count; the call counts.

    Args:
        node: The generator, or the value, to act on.
    """
    return self.counter(node)()
```

#### counter

```python
counter(node)
```

The function that counts for `node`: each call gives how many came before it.

Parameters:

| Name   | Type  | Description                             | Default    |
| ------ | ----- | --------------------------------------- | ---------- |
| `node` | `Gen` | The generator, or the value, to act on. | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def counter(self, node: Gen) -> Callable[[], int]:
    """The function that counts for `node`: each call gives how many came before it.

    Args:
        node: The generator, or the value, to act on.
    """
    path = node._path

    def count() -> int:
        counters = self._counters  # `unique_tries` replaces it
        done = counters.get(path, 0)
        counters[path] = done + 1
        return done

    return count
```

#### distinct_frame

```python
distinct_frame()
```

Opens what a `repeat` is drawing without replacement: a `lookup` with `distinct` inside it does not give the same row twice until the `repeat` ends.

Source code in `src/desflow/values/runtime.py`

```python
@contextmanager
def distinct_frame(self) -> Iterator[None]:
    """Opens what a `repeat` is drawing without replacement: a `lookup` with
    `distinct` inside it does not give the same row twice until the `repeat` ends."""
    self._frames.append({})
    try:
        yield
    finally:
        self._frames.pop()
```

#### draw_of

```python
draw_of(value)
```

The function that gives what `evaluate` gives for a value that does not change during the run, and whether it reads nothing of a scope.

Parameters:

| Name    | Type  | Description                                 | Default    |
| ------- | ----- | ------------------------------------------- | ---------- |
| `value` | `Any` | The generator, or the value that holds one. | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def draw_of(self, value: Any) -> Tuple[Callable[[Any], Any], bool]:
    """The function that gives what `evaluate` gives for a value that does not change
    during the run, and whether it reads nothing of a scope.

    Args:
        value: The generator, or the value that holds one.
    """
    from desflow.values.check import generators_in

    return self.reader(value), all(
        isinstance(node, _SCOPELESS_KINDS) and node.omit_when is None
        for _where, node in generators_in(value, (Gen,))
    )
```

#### draw_service

```python
draw_service(node, service)
```

One draw from a service's live distribution.

Parameters:

| Name      | Type  | Description                             | Default    |
| --------- | ----- | --------------------------------------- | ---------- |
| `node`    | `Gen` | The generator, or the value, to act on. | *required* |
| `service` | `str` | The name of the service.                | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def draw_service(self, node: Gen, service: str) -> Any:
    """One draw from a service's live distribution.

    Args:
        node: The generator, or the value, to act on.
        service: The name of the service.
    """
    if self.context is None or self.sampler is None:
        raise node.fail("there is no running simulation to draw a service from")
    try:
        config = self.env.registry.get_config(
            f"{self.context.sim_id}.service.{service}"
        )
    except KeyError:
        raise node.fail(f"'{service}' is not a service of this model") from None
    # The draw comes from this generator's own sequence, so it leaves the draws of
    # the service itself unchanged
    family = get_distribution(config.dist)
    value = max(MIN_DELAY, family.draw(config, self.rng(node)))
    # Without an incident the value keeps its type, such as a whole number
    return value if config.factor == 1 else value * config.factor
```

#### evaluate

```python
evaluate(node, scope)
```

The value of a node: a generator is evaluated, a mapping, a list and a tuple are walked (a tuple gives a list), and anything else is a constant.

Parameters:

| Name    | Type    | Description                             | Default    |
| ------- | ------- | --------------------------------------- | ---------- |
| `node`  | `Any`   | The generator, or the value, to act on. | *required* |
| `scope` | `Scope` | What the expressions here read.         | *required* |

Raises:

| Type                   | Description                                                                                 |
| ---------------------- | ------------------------------------------------------------------------------------------- |
| `ValueGenerationError` | If a generator cannot give a value. The message names the file, the line and the generator. |

Source code in `src/desflow/values/runtime.py`

```python
def evaluate(self, node: Any, scope: Scope) -> Any:
    """The value of a node: a generator is evaluated, a mapping, a list and a tuple
    are walked (a tuple gives a list), and anything else is a constant.

    Args:
        node: The generator, or the value, to act on.
        scope: What the expressions here read.

    Raises:
        ValueGenerationError: If a generator cannot give a value. The message
            names the file, the line and the generator.
    """
    if type(node) in _SCALAR_TYPES:
        return node
    if isinstance(node, Gen):
        found = self._prepared.get(id(node))
        return (found or self._prepare(node)).value(scope)
    if isinstance(node, dict):
        out: Dict[Any, Any] = {}
        for key, item in node.items():
            if not self.omitted(item, scope):
                out[key] = self.evaluate(item, scope)
        return out
    if isinstance(node, (list, tuple)):
        return [self.evaluate(item, scope) for item in node]
    return node
```

#### evaluate_vars

```python
evaluate_vars(specs, scope, known=None)
```

Evaluates named values in order, each seeing the ones before it as a bare name; returns the new values.

Parameters:

| Name    | Type                       | Description                              | Default    |
| ------- | -------------------------- | ---------------------------------------- | ---------- |
| `specs` | `Dict[str, Any]`           | The vars to evaluate, in order, by name. | *required* |
| `scope` | `Scope`                    | What the expressions here read.          | *required* |
| `known` | `Optional[Dict[str, Any]]` | The names that already have values.      | `None`     |

Source code in `src/desflow/values/runtime.py`

```python
def evaluate_vars(
    self,
    specs: Dict[str, Any],
    scope: Scope,
    known: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Evaluates named values in order, each seeing the ones before it as a bare
    name; returns the new values.

    Args:
        specs: The vars to evaluate, in order, by name.
        scope: What the expressions here read.
        known: The names that already have values.
    """
    names = dict(known or {})
    made: Dict[str, Any] = {}
    inner = scope.with_names(names)
    for name, spec in specs.items():
        value = self.evaluate(spec, inner)
        names[name] = value
        made[name] = value
    return made
```

#### faker

```python
faker(node, locale)
```

The Faker of a `fake` generator, seeded from the generator's own sequence.

Parameters:

| Name     | Type   | Description                             | Default    |
| -------- | ------ | --------------------------------------- | ---------- |
| `node`   | `Fake` | The generator, or the value, to act on. | *required* |
| `locale` | `str`  | The Faker locale.                       | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def faker(self, node: Fake, locale: str) -> Any:
    """The Faker of a `fake` generator, seeded from the generator's own sequence.

    Args:
        node: The generator, or the value, to act on.
        locale: The Faker locale.
    """
    name = node._path
    faker = self._fakers.get(name)
    if faker is None:
        try:
            from faker import Faker
        except ImportError:
            raise node.fail(
                "needs the Faker package; install it with "
                "pip install 'desflow[fake]'"
            ) from None
        try:
            faker = Faker(locale)
        except (AttributeError, ValueError) as exc:
            raise node.fail(f"locale {locale!r} is not one Faker has: {exc}")
        faker.seed_instance(int(self.rng(node, "#fake").integers(2**32)))
        self._fakers[name] = faker
    return _FakerCall(faker, node)
```

#### forget

```python
forget(key)
```

Drops the `vars_once` kept for an entity whose flow has ended, so a long run does not keep one entry for each entity it has seen.

Parameters:

| Name  | Type  | Description            | Default    |
| ----- | ----- | ---------------------- | ---------- |
| `key` | `Any` | The key of the entity. | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def forget(self, key: Any) -> None:
    """Drops the `vars_once` kept for an entity whose flow has ended, so a long
    run does not keep one entry for each entity it has seen.

    Args:
        key: The key of the entity.
    """
    self._once.pop(key, None)
```

#### has_unique

```python
has_unique(payload)
```

Whether a generator in a payload has `unique`.

Parameters:

| Name      | Type  | Description                                                | Default    |
| --------- | ----- | ---------------------------------------------------------- | ---------- |
| `payload` | `Any` | The payload, a Template or anything that holds generators. | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def has_unique(self, payload: Any) -> bool:
    """Whether a generator in a payload has `unique`.

    Args:
        payload: The payload, a `Template` or anything that holds generators.
    """
    from desflow.values.check import generators_in
    from desflow.values.template import Template

    if isinstance(payload, Template):
        return self.template(payload).has_unique
    return any(node.unique for _where, node in generators_in(payload, (Gen,)))
```

#### iso_time

```python
iso_time(offset)
```

The logical time now plus `offset` seconds, as the text of a timestamp.

Parameters:

| Name     | Type    | Description                     | Default    |
| -------- | ------- | ------------------------------- | ---------- |
| `offset` | `float` | Seconds to add to the time now. | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def iso_time(self, offset: float) -> str:
    """The logical time now plus `offset` seconds, as the text of a timestamp.

    Args:
        offset: Seconds to add to the time now.
    """
    return self.time_text(self.logical_time(self.env.now + offset))
```

#### keep_previous

```python
keep_previous(task)
```

Has `task` keep its last finished payload for each stream, for `previous`.

Parameters:

| Name   | Type  | Description           | Default    |
| ------ | ----- | --------------------- | ---------- |
| `task` | `str` | The name of the task. | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def keep_previous(self, task: str) -> None:
    """Has `task` keep its last finished payload for each stream, for `previous`.

    Args:
        task: The name of the task.
    """
    self._previous_tasks.add(task)
```

#### keep_rows

```python
keep_rows(task, size, fixed=False)
```

Has `task` keep the last `size` of its finished payloads, which `lookup` and `aggregate` read.

Parameters:

| Name    | Type   | Description                                                                                             | Default    |
| ------- | ------ | ------------------------------------------------------------------------------------------------------- | ---------- |
| `task`  | `str`  | The name of the task.                                                                                   | *required* |
| `size`  | `int`  | How many rows to keep.                                                                                  | *required* |
| `fixed` | `bool` | Whether nothing can change a payload after it is written, because a template makes a new one each time. | `False`    |

Source code in `src/desflow/values/runtime.py`

```python
def keep_rows(self, task: str, size: int, fixed: bool = False) -> None:
    """Has `task` keep the last `size` of its finished payloads, which `lookup` and
    `aggregate` read.

    Args:
        task: The name of the task.
        size: How many rows to keep.
        fixed: Whether nothing can change a payload after it is written, because a
            template makes a new one each time.
    """
    self._kept.setdefault(task, _Rows(size, fixed))
```

#### keeps

```python
keeps(task)
```

Whether `record` keeps anything of a task's payloads.

Parameters:

| Name   | Type  | Description           | Default    |
| ------ | ----- | --------------------- | ---------- |
| `task` | `str` | The name of the task. | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def keeps(self, task: str) -> bool:
    """Whether `record` keeps anything of a task's payloads.

    Args:
        task: The name of the task.
    """
    return task in self._kept or task in self._previous_tasks
```

#### logical_time

```python
logical_time(seconds)
```

The logical time `seconds` of simulation time after the start.

Parameters:

| Name      | Type    | Description                 | Default    |
| --------- | ------- | --------------------------- | ---------- |
| `seconds` | `float` | Seconds of simulation time. | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def logical_time(self, seconds: float) -> dt.datetime:
    """The logical time `seconds` of simulation time after the start.

    Args:
        seconds: Seconds of simulation time.
    """
    start = self.env.start_datetime.astimezone(dt.timezone.utc)
    return (start + dt.timedelta(seconds=seconds)).astimezone(self.zone)
```

#### lookup

```python
lookup(node, scope)
```

The value of a `lookup`.

Parameters:

| Name    | Type     | Description                     | Default    |
| ------- | -------- | ------------------------------- | ---------- |
| `node`  | `Lookup` | The generator.                  | *required* |
| `scope` | `Scope`  | What the expressions here read. | *required* |

Returns:

| Name  | Type  | Description           |
| ----- | ----- | --------------------- |
| `Any` | `Any` | The value, as a copy. |

Raises:

| Type         | Description                                                                                                 |
| ------------ | ----------------------------------------------------------------------------------------------------------- |
| `ValueError` | If the task has no row, distinct stands outside a repeat or has no row left, or the path is not in the row. |

Source code in `src/desflow/values/runtime.py`

```python
def lookup(self, node: Lookup, scope: Scope) -> Any:
    """The value of a `lookup`.

    Args:
        node: The generator.
        scope: What the expressions here read.

    Returns:
        Any: The value, as a copy.

    Raises:
        ValueError: If the task has no row, `distinct` stands outside a repeat or
            has no row left, or the path is not in the row.
    """
    rows = self._rows_of(node, node.task)
    if not len(rows):
        raise node.fail(f"task '{node.task}' has no finished row yet")
    used: Optional[Set[int]] = None
    if node.distinct:
        if not self._frames:
            raise node.fail(
                "distinct draws without replacement within one repeat, so the "
                "lookup stands inside a repeat"
            )
        used = self._frames[-1].setdefault(node._path, set())
    pool: _Pool = rows if node.latest_by is None else rows.latest(node.latest_by)
    if not len(pool):
        raise node.fail(
            f"no row of task '{node.task}' has the field '{node.latest_by}'"
        )
    seq, row = self._choose(node, pool, used)
    if used is not None:
        used.add(seq)
    try:
        return self.copy(part_of(row, node.path))
    except KeyError as exc:
        raise node.fail(f"task '{node.task}': {exc.args[0]}") from None
```

#### lookup_of

```python
lookup_of(node)
```

The function that gives the values of a `lookup`. A plain one, which draws a row at random over all the rows kept, takes the short way.

Parameters:

| Name   | Type     | Description    | Default    |
| ------ | -------- | -------------- | ---------- |
| `node` | `Lookup` | The generator. | *required* |

Returns:

| Type                   | Description                                      |
| ---------------------- | ------------------------------------------------ |
| `Callable[[Any], Any]` | Callable\[[Any], Any\]: A function of the scope. |

Source code in `src/desflow/values/runtime.py`

```python
def lookup_of(self, node: Lookup) -> Callable[[Any], Any]:
    """The function that gives the values of a `lookup`. A plain one, which draws a
    row at random over all the rows kept, takes the short way.

    Args:
        node: The generator.

    Returns:
        Callable[[Any], Any]: A function of the scope.
    """
    if not _is_plain_lookup(node):
        return lambda scope: self.lookup(node, scope)
    integers, kept, copied = self.rng(node).integers, self._kept, self.copy
    task, path = node.task, node.path

    def draw(scope: Any) -> Any:
        rows = kept.get(task)
        if not rows:
            return self.lookup(node, scope)  # which raises the error
        row = rows.at(integers(len(rows)))[1]
        try:
            return copied(part_of(row, path))
        except KeyError as exc:
            raise node.fail(f"task '{task}': {exc.args[0]}") from None

    if path is None or "." in path:
        return draw

    # The rows of a task are one object, and one list, for the whole run
    rows, entries = kept.get(task), []
    if rows is not None:
        entries = rows.entries

    def draw_field(scope: Any) -> Any:
        if not entries or rows is None:
            return self.lookup(node, scope)  # which raises the error
        start = rows.start
        row = entries[start + int(integers(len(entries) - start))][1]
        value = row.get(path, _MISSING)
        if type(value) in _SCALAR_TYPES:
            return value
        try:
            return copied(part_of(row, path))
        except KeyError as exc:
            raise node.fail(f"task '{task}': {exc.args[0]}") from None

    return draw_field
```

#### mapping

```python
mapping(fields)
```

The function that makes a mapping of generated values, each time a new one.

Parameters:

| Name     | Type                | Description                                  | Default    |
| -------- | ------------------- | -------------------------------------------- | ---------- |
| `fields` | `Mapping[Any, Any]` | The mapping, whose values may be generators. | *required* |

Returns:

| Type                              | Description                                                 |
| --------------------------------- | ----------------------------------------------------------- |
| `Callable[[Any], Dict[Any, Any]]` | Callable\[[Any], Dict[Any, Any]\]: A function of the scope. |

Source code in `src/desflow/values/runtime.py`

```python
def mapping(self, fields: Mapping[Any, Any]) -> Callable[[Any], Dict[Any, Any]]:
    """The function that makes a mapping of generated values, each time a new one.

    Args:
        fields: The mapping, whose values may be generators.

    Returns:
        Callable[[Any], Dict[Any, Any]]: A function of the scope.
    """
    omitted = self.omitted
    # A constant is None in the third place and stands in the fourth
    parts = [
        (
            key,
            item
            if isinstance(item, Gen)
            and (item.omit_rate is not None or item.omit_when is not None)
            else None,
            None if type(item) in _SCALAR_TYPES else self.reader(item),
            item,
        )
        for key, item in fields.items()
    ]
    if all(may_go is None for _, may_go, _, _ in parts):
        return self._filled(parts)

    def make(scope: Any) -> Dict[Any, Any]:
        out: Dict[Any, Any] = {}
        for key, may_go, read, item in parts:
            if may_go is None or not omitted(may_go, scope):
                out[key] = item if read is None else read(scope)
        return out

    return make
```

#### note_started

```python
note_started(task, waiting_for)
```

Writes the one INFO line about a task whose starts were refused, once it starts.

Parameters:

| Name          | Type  | Description            | Default    |
| ------------- | ----- | ---------------------- | ---------- |
| `task`        | `str` | The task that starts.  | *required* |
| `waiting_for` | `Any` | The tasks it looks up. | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def note_started(self, task: str, waiting_for: Any) -> None:
    """Writes the one INFO line about a task whose starts were refused, once it
    starts.

    Args:
        task: The task that starts.
        waiting_for: The tasks it looks up.
    """
    found = self._refused.pop(task, None)
    if found is not None:
        logger.info(
            "task '%s' was not started from time %s until time %s, a wait of %s "
            "seconds of simulation time for a row of %s; %d starts were dropped%s",
            task,
            found[0],
            self.env.now,
            self.env.now - found[0],
            ", ".join(sorted(waiting_for)),
            found[1],
            _CONSUMED if found[3] else "",
        )
```

#### now_time

```python
now_time()
```

The logical time now.

Source code in `src/desflow/values/runtime.py`

```python
def now_time(self) -> dt.datetime:
    """The logical time now."""
    return self.logical_time(self.env.now)
```

#### omitted

```python
omitted(node, scope)
```

Whether a mapping field is left out: its generator's `omit_rate` or `omit_when` says so. The field is not evaluated then.

Parameters:

| Name    | Type    | Description                             | Default    |
| ------- | ------- | --------------------------------------- | ---------- |
| `node`  | `Any`   | The generator, or the value, to act on. | *required* |
| `scope` | `Scope` | What the expressions here read.         | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def omitted(self, node: Any, scope: Scope) -> bool:
    """Whether a mapping field is left out: its generator's `omit_rate` or
    `omit_when` says so. The field is not evaluated then.

    Args:
        node: The generator, or the value, to act on.
        scope: What the expressions here read.
    """
    if not isinstance(node, Gen):
        return False
    if node.omit_rate is not None:
        if self.rng(node, "#omit").random() < node.omit_rate:
            return True
    if node.omit_when is not None:
        return self.condition(node, node.omit_when, scope)
    return False
```

#### once

```python
once(task, key, make)
```

The `vars_once` of a task for an entity: made on the first call and the same afterwards.

Parameters:

| Name   | Type                           | Description                           | Default    |
| ------ | ------------------------------ | ------------------------------------- | ---------- |
| `task` | `str`                          | The name of the task.                 | *required* |
| `key`  | `Any`                          | The key of the entity.                | *required* |
| `make` | `Callable[[], Dict[str, Any]]` | Makes the values when none were kept. | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def once(
    self,
    task: str,
    key: Any,
    make: Callable[[], Dict[str, Any]],
) -> Dict[str, Any]:
    """The `vars_once` of a task for an entity: made on the first call and the
    same afterwards.

    Args:
        task: The name of the task.
        key: The key of the entity.
        make: Makes the values when none were kept.
    """
    kept = self._once.setdefault(key, {})
    values = kept.get(task)
    if values is None:
        values = make()
        kept[task] = values
    return values
```

#### pick_row

```python
pick_row(node, rows)
```

The next row of a `row` generator.

Parameters:

| Name   | Type                   | Description                             | Default    |
| ------ | ---------------------- | --------------------------------------- | ---------- |
| `node` | `Row`                  | The generator, or the value, to act on. | *required* |
| `rows` | `List[Dict[str, Any]]` | The rows of the file.                   | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def pick_row(self, node: Row, rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    """The next row of a `row` generator.

    Args:
        node: The generator, or the value, to act on.
        rows: The rows of the file.
    """
    cursor = self._rows.get(node._path)
    if cursor is None:
        cursor = _RowCursor(len(rows))
        self._rows[node._path] = cursor
    rng = self.rng(node)
    if node.order == "random":
        if node.weight is None:
            return dict(rows[int(rng.integers(len(rows)))])
        # What `rng.choice(len(rows), p=weights)` does, with the sums made once
        shares = cursor.shares(node, rows)
        return dict(rows[int(shares.searchsorted(rng.random(), side="right"))])
    if cursor.position >= len(rows):
        if node.order != "circular":
            if node.on_end == "error":
                raise node.fail(
                    f"the {len(rows)} rows of {node.file} ran out; set on_end "
                    "to loop or stop to say what happens then"
                )
            if node.on_end == "stop":
                if self._stop is None:
                    raise StopSimulation(None)
                self._stop()
                raise RunStopped()
        cursor.position = 0
        cursor.order = None
    if node.order == "shuffle":
        if cursor.order is None:
            cursor.order = [int(i) for i in rng.permutation(len(rows))]
        index = cursor.order[cursor.position]
    else:
        index = cursor.position
    cursor.position += 1
    return dict(rows[index])
```

#### previous

```python
previous(node, scope)
```

The value of a `previous`.

Parameters:

| Name    | Type       | Description                     | Default    |
| ------- | ---------- | ------------------------------- | ---------- |
| `node`  | `Previous` | The generator.                  | *required* |
| `scope` | `Scope`    | What the expressions here read. | *required* |

Returns:

| Name  | Type  | Description                                                                                                          |
| ----- | ----- | -------------------------------------------------------------------------------------------------------------------- |
| `Any` | `Any` | The value of the last record on the stream, or the default (null when none is written) when the stream has none yet. |

Raises:

| Type         | Description                                                    |
| ------------ | -------------------------------------------------------------- |
| `ValueError` | If it is read outside a task or the path is not in the record. |

Source code in `src/desflow/values/runtime.py`

```python
def previous(self, node: Previous, scope: Scope) -> Any:
    """The value of a `previous`.

    Args:
        node: The generator.
        scope: What the expressions here read.

    Returns:
        Any: The value of the last record on the stream, or the default (null when
            none is written) when the stream has none yet.

    Raises:
        ValueError: If it is read outside a task or the path is not in the record.
    """
    task = scope.process.get("name")
    if task is None or scope.stream is None:
        raise node.fail("previous is read inside a task")
    row = self._last.get((task, scope.stream))
    if row is None:
        return self.evaluate(node.default, scope)
    try:
        return self.copy(part_of(row, node.path))
    except KeyError as exc:
        raise node.fail(
            f"the last record of task '{task}': {exc.args[0]}"
        ) from None
```

#### reader

```python
reader(value)
```

The function that gives the value of an argument or a payload that does not change during the run: `evaluate` with the walk over `value` done once.

Parameters:

| Name    | Type  | Description                               | Default    |
| ------- | ----- | ----------------------------------------- | ---------- |
| `value` | `Any` | The generator, mapping, list or constant. | *required* |

Returns:

| Type                   | Description                                      |
| ---------------------- | ------------------------------------------------ |
| `Callable[[Any], Any]` | Callable\[[Any], Any\]: A function of the scope. |

Source code in `src/desflow/values/runtime.py`

```python
def reader(self, value: Any) -> Callable[[Any], Any]:
    """The function that gives the value of an argument or a payload that does not
    change during the run: `evaluate` with the walk over `value` done once.

    Args:
        value: The generator, mapping, list or constant.

    Returns:
        Callable[[Any], Any]: A function of the scope.
    """
    if type(value) in _SCALAR_TYPES:
        return lambda _scope: value
    if isinstance(value, Gen):
        return self._prepare(value).value  # type: ignore[no-any-return]
    if isinstance(value, dict):
        return self.mapping(value)
    if isinstance(value, (list, tuple)):
        readers = [self.reader(item) for item in value]
        return lambda scope: [read(scope) for read in readers]
    return lambda _scope: value
```

#### ready

```python
ready(tasks)
```

Whether every task in `tasks` has a row.

Parameters:

| Name    | Type  | Description | Default    |
| ------- | ----- | ----------- | ---------- |
| `tasks` | `Any` | Task names. | *required* |

Returns:

| Name   | Type   | Description                                           |
| ------ | ------ | ----------------------------------------------------- |
| `bool` | `bool` | True when each task that keeps rows has at least one. |

Source code in `src/desflow/values/runtime.py`

```python
def ready(self, tasks: Any) -> bool:
    """Whether every task in `tasks` has a row.

    Args:
        tasks: Task names.

    Returns:
        bool: True when each task that keeps rows has at least one.
    """
    for task in tasks:
        rows = self._kept.get(task)
        if rows is not None and not rows:
            return False
    return True
```

#### record

```python
record(task, payload, entity)
```

Takes in the finished payload of a task, in the step its record is published. Only a mapping is kept, by reference.

Parameters:

| Name      | Type  | Description                                                 | Default    |
| --------- | ----- | ----------------------------------------------------------- | ---------- |
| `task`    | `str` | The name of the task.                                       | *required* |
| `payload` | `Any` | The payload that was published.                             | *required* |
| `entity`  | `Any` | The entity the task ran for, whose stream previous follows. | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def record(self, task: str, payload: Any, entity: Any) -> None:
    """Takes in the finished payload of a task, in the step its record is
    published. Only a mapping is kept, by reference.

    Args:
        task: The name of the task.
        payload: The payload that was published.
        entity: The entity the task ran for, whose stream `previous` follows.
    """
    rows = self._kept.get(task)
    read = task in self._previous_tasks
    if rows is None and not read:
        return
    if type(payload) is not dict and not isinstance(payload, Mapping):
        return
    if rows is not None:
        rows.add(payload)
    if read:
        self._last[(task, stream_of(entity))] = payload
```

#### refuse_start

```python
refuse_start(task, waiting_for, consumed_item=False)
```

Notes that a start of `task` was refused for want of a row.

Parameters:

| Name            | Type   | Description                                                                                      | Default    |
| --------------- | ------ | ------------------------------------------------------------------------------------------------ | ---------- |
| `task`          | `str`  | The task that was not started.                                                                   | *required* |
| `waiting_for`   | `Any`  | The tasks it looks up.                                                                           | *required* |
| `consumed_item` | `bool` | Whether the dropped start had already taken its get item, which the INFO line then says is lost. | `False`    |

Source code in `src/desflow/values/runtime.py`

```python
def refuse_start(
    self, task: str, waiting_for: Any, consumed_item: bool = False
) -> None:
    """Notes that a start of `task` was refused for want of a row.

    Args:
        task: The task that was not started.
        waiting_for: The tasks it looks up.
        consumed_item: Whether the dropped start had already taken its `get` item,
            which the INFO line then says is lost.
    """
    found = self._refused.get(task)
    if found is None:
        self._refused[task] = [self.env.now, 1, set(waiting_for), consumed_item]
    else:
        found[1] += 1
        found[2].update(waiting_for)
        found[3] = found[3] or consumed_item
```

#### render

```python
render(
    template,
    entity=None,
    scope=None,
    extras=None,
    attributes=None,
)
```

Evaluates a `Template`: its `vars_once` once for the entity, its `vars`, then its payload, which must give a mapping or null.

A null gives an event whose value is null, which a Kafka sink with `envelope` off writes as a tombstone.

Parameters:

| Name         | Type                       | Description                                                                                                          | Default    |
| ------------ | -------------------------- | -------------------------------------------------------------------------------------------------------------------- | ---------- |
| `template`   | `Any`                      | The Template.                                                                                                        | *required* |
| `entity`     | `Any`                      | The entity whose attributes attr reads.                                                                              | `None`     |
| `scope`      | `Optional[Scope]`          | The scope of a running task, whose bare names the template's vars follow; without it a scope outside a task is made. | `None`     |
| `extras`     | `Optional[Dict[str, Any]]` | Fields written over the result.                                                                                      | `None`     |
| `attributes` | `Optional[List[str]]`      | Names of entity attributes written over the result, read now.                                                        | `None`     |

Returns:

| Type                       | Description                                                                  |
| -------------------------- | ---------------------------------------------------------------------------- |
| `Optional[Dict[str, Any]]` | Optional\[Dict[str, Any]\]: The mapping, or None when the payload gave null. |

Raises:

| Type                   | Description                                                                                                                         |
| ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `ValueGenerationError` | If the payload gives something other than a mapping or null, or gives null while extras or attributes have fields to write over it. |

Source code in `src/desflow/values/runtime.py`

```python
def render(
    self,
    template: Any,
    entity: Any = None,
    scope: Optional[Scope] = None,
    extras: Optional[Dict[str, Any]] = None,
    attributes: Optional[List[str]] = None,
) -> Optional[Dict[str, Any]]:
    """Evaluates a `Template`: its `vars_once` once for the entity, its `vars`,
    then its payload, which must give a mapping or null.

    A null gives an event whose value is null, which a Kafka sink with
    `envelope` off writes as a tombstone.

    Args:
        template: The `Template`.
        entity: The entity whose attributes `attr` reads.
        scope: The scope of a running task, whose bare names the template's vars
            follow; without it a scope outside a task is made.
        extras: Fields written over the result.
        attributes: Names of entity attributes written over the result, read now.

    Returns:
        Optional[Dict[str, Any]]: The mapping, or None when the payload gave null.

    Raises:
        ValueGenerationError: If the payload gives something other than a mapping
            or null, or gives null while `extras` or `attributes` have fields to
            write over it.
    """
    ready = self.template(template)
    if scope is None and not ready.scopeless:
        scope = self.scope_of(entity, keyed=True)
    if template.vars_once or template.vars:
        if scope is None:
            scope = _NOTHING
        seen = scope
        known = dict(seen.names)
        if template.vars_once:
            once = self.once(
                f"template:{template.key}",
                getattr(entity, "key", None),
                lambda: self.evaluate_vars(template.vars_once, seen, known),
            )
            known.update(once)
        if template.vars:
            known.update(self.evaluate_vars(template.vars, scope, known))
        scope = scope.with_names(known)
    result = ready.value(scope)
    if type(result) is dict:
        if extras:
            result.update(extras)
        if attributes:
            held = {} if entity is None else entity.attributes
            for name in attributes:
                result[name] = held.get(name)
        return result
    located = getattr(template.payload, "_where", "")
    where = located or "the payload"
    if result is None and (extras or attributes):
        names = sorted({*(extras or {}), *(attributes or [])})
        # A blueprint's place has its file and line; a Builder template's place
        # is its name alone, and its fields come from `bind` or `BoundPayload`
        in_file = bool(located) and located != template.payload._path
        needs = (
            "id_field, item_field and attributes need a mapping"
            if in_file
            else "the fields and attributes written over it need a mapping"
        )
        raise ValueGenerationError(
            f"{where}: the payload gave null, so it has no field to write "
            f"{', '.join(names)} into ({needs})"
        )
    if result is None:
        return None
    raise ValueGenerationError(
        f"{where}: a payload must give a mapping or null, got {result!r}"
    )
```

#### report_refused

```python
report_refused()
```

Writes the INFO line for each task whose starts were all refused to the end of the run, so an empty task has its reason in the log.

Source code in `src/desflow/values/runtime.py`

```python
def report_refused(self) -> None:
    """Writes the INFO line for each task whose starts were all refused to the end
    of the run, so an empty task has its reason in the log."""
    for task, (since, dropped, waiting_for, consumed) in sorted(
        self._refused.items()
    ):
        logger.info(
            "task '%s' was not started from time %s to the end of the run at time "
            "%s, a wait of %s seconds of simulation time for a row of %s that "
            "never came; %d starts were dropped%s",
            task,
            since,
            self.env.now,
            self.env.now - since,
            ", ".join(sorted(waiting_for)),
            dropped,
            _CONSUMED if consumed else "",
        )
    self._refused.clear()
```

#### rng

```python
rng(node, suffix='')
```

The random sequence of a generator, made from the seed and the place of the generator in the file: `SeedSequence(seed, spawn_key=stream_key(place))`, the same key a `Sampler` uses for a distribution of that name. Adding or removing another field of a mapping leaves it unchanged; inserting a list item moves the streams of the items after it.

Parameters:

| Name     | Type  | Description                                                              | Default    |
| -------- | ----- | ------------------------------------------------------------------------ | ---------- |
| `node`   | `Gen` | The generator, or the value, to act on.                                  | *required* |
| `suffix` | `str` | Text added to the place, to make a second stream for the same generator. | `''`       |

Source code in `src/desflow/values/runtime.py`

```python
def rng(self, node: Gen, suffix: str = "") -> np.random.Generator:
    """The random sequence of a generator, made from the seed and the place of
    the generator in the file: `SeedSequence(seed, spawn_key=stream_key(place))`,
    the same key a `Sampler` uses for a distribution of that name.
    Adding or removing another field of a mapping leaves it unchanged; inserting a
    list item moves the streams of the items after it.

    Args:
        node: The generator, or the value, to act on.
        suffix: Text added to the place, to make a second stream for the same generator.
    """
    name = self._template_numbers.place(node._path) + suffix
    generator = self._streams.get(name)
    if generator is None:
        sequence = np.random.SeedSequence(self._entropy, spawn_key=stream_key(name))
        generator = np.random.default_rng(sequence)
        self._streams[name] = generator
    return generator
```

#### scope_of

```python
scope_of(entity=None, names=None, keyed=False)
```

The scope generators read outside a task: the registry, the clock, and the attributes of `entity` when given.

Parameters:

| Name     | Type                       | Description                                                                                                    | Default |
| -------- | -------------------------- | -------------------------------------------------------------------------------------------------------------- | ------- |
| `entity` | `Any`                      | The entity whose attributes are read, or None.                                                                 | `None`  |
| `names`  | `Optional[Dict[str, Any]]` | Bare names to add, by name.                                                                                    | `None`  |
| `keyed`  | `bool`                     | Whether gen: entity gives the key of entity. The places that make an entity's key and attributes leave it off. | `False` |

Source code in `src/desflow/values/runtime.py`

```python
def scope_of(
    self,
    entity: Any = None,
    names: Optional[Dict[str, Any]] = None,
    keyed: bool = False,
) -> Scope:
    """The scope generators read outside a task: the registry, the clock, and the
    attributes of `entity` when given.

    Args:
        entity: The entity whose attributes are read, or None.
        names: Bare names to add, by name.
        keyed: Whether `gen: entity` gives the key of `entity`. The places that
            make an entity's key and attributes leave it off.
    """
    attributes = {} if entity is None else entity.attributes
    key = entity.key if keyed and entity is not None else None
    if self._live is not None:
        return self._live.scope(None, attributes, names=names, entity=key)
    return Scope(
        attributes=attributes,
        registry=self.env.registry,
        now=self.env.now,
        names=names or {},
        entity=key,
        peek=self.env.peek,
    )
```

#### template

```python
template(template)
```

What the run keeps about a template: its payload's function, whether it needs no scope and whether a generator in it has `unique`.

Parameters:

| Name       | Type  | Description   | Default    |
| ---------- | ----- | ------------- | ---------- |
| `template` | `Any` | The Template. | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def template(self, template: Any) -> _Prepared:
    """What the run keeps about a template: its payload's function, whether it
    needs no scope and whether a generator in it has `unique`.

    Args:
        template: The `Template`.
    """
    found = self._prepared.get(id(template))
    if found is None:
        self._template_numbers.number(template)
        found = self._prepare_template(template)
    return found
```

#### time_text

```python
time_text(moment)
```

A time as the text a record's `timestamp` has, in the run's zone.

Parameters:

| Name     | Type       | Description | Default    |
| -------- | ---------- | ----------- | ---------- |
| `moment` | `datetime` | The time.   | *required* |

Source code in `src/desflow/values/runtime.py`

```python
def time_text(self, moment: dt.datetime) -> str:
    """A time as the text a record's `timestamp` has, in the run's zone.

    Args:
        moment: The time.
    """
    return moment.astimezone(self.zone).isoformat(timespec="milliseconds")
```

#### unique_tries

```python
unique_tries(names, make)
```

Calls `make` until no `unique` value that reads one of `names` repeats. A task's finish step calls it to draw its vars and make its payload.

A `unique` generator that reads one of `names` and draws nothing itself raises `UniqueRepeat` on a repeat, in place of drawing again itself, which would give the same value. The try is then undone: the `unique` values it gave are forgotten and the counts of `sequence` are put back, and `make` runs again, drawing `names` again. Every other generator draws again. A `unique` generator that draws by itself draws again on its own, as outside a try.

Parameters:

| Name    | Type                | Description                             | Default    |
| ------- | ------------------- | --------------------------------------- | ---------- |
| `names` | `Iterable[str]`     | The vars make draws again on each call. | *required* |
| `make`  | `Callable[[], Any]` | Draws the vars and makes the values.    | *required* |

Returns:

| Name  | Type  | Description                                          |
| ----- | ----- | ---------------------------------------------------- |
| `Any` | `Any` | What the first call of make with no repeat returned. |

Raises:

| Type                   | Description                                                                                           |
| ---------------------- | ----------------------------------------------------------------------------------------------------- |
| `ValueGenerationError` | If no try in \_UNIQUE_TRIES gives a new value, as a unique generator that draws again itself reports. |

Source code in `src/desflow/values/runtime.py`

```python
def unique_tries(self, names: Iterable[str], make: Callable[[], Any]) -> Any:
    """Calls `make` until no `unique` value that reads one of `names` repeats. A
    task's finish step calls it to draw its vars and make its payload.

    A `unique` generator that reads one of `names` and draws nothing itself raises
    `UniqueRepeat` on a repeat, in place of drawing again itself, which would give
    the same value. The try is then undone: the `unique` values it gave are
    forgotten and the counts of `sequence` are put back, and `make` runs again,
    drawing `names` again. Every other generator draws again. A `unique` generator
    that draws by itself draws again on its own, as outside a try.

    Args:
        names: The vars `make` draws again on each call.
        make: Draws the vars and makes the values.

    Returns:
        Any: What the first call of `make` with no repeat returned.

    Raises:
        ValueGenerationError: If no try in `_UNIQUE_TRIES` gives a new value, as a
            `unique` generator that draws again itself reports.
    """
    redrawn = frozenset(names)
    node: Optional[Gen] = None
    for _ in range(_UNIQUE_TRIES):
        self._redrawn, self._try_seen = redrawn, []
        self._try_counters = dict(self._counters)
        try:
            return make()
        except UniqueRepeat as repeat:
            node = repeat.node
            for path, key in self._try_seen:
                self._seen[path].discard(key)
            self._counters = self._try_counters
        finally:
            self._redrawn, self._try_seen = None, []
    assert node is not None
    raise node.fail(
        f"unique: no new value in {_UNIQUE_TRIES} draws; it has given "
        f"{len(self._seen.get(node._path, ()))} different values"
    )
```

#### value

```python
value(spec, entity=None)
```

Evaluates a generator now, for a low-level script: a typed generator from `desflow.values.generator`, or any value that holds one.

The generator is checked as a `Template` checks its payload, so a `row` file is read from the working folder and a generator that cannot work is refused. It takes its random stream from the first call, so call `value` with the same object each time: a `sequence` counts and a `unique` choice refuses on it.

Parameters:

| Name     | Type  | Description                                                     | Default    |
| -------- | ----- | --------------------------------------------------------------- | ---------- |
| `spec`   | `Any` | The generator, a mapping or list that holds one, or a constant. | *required* |
| `entity` | `Any` | The entity whose attributes attr reads, or None.                | `None`     |

Raises:

| Type         | Description                                                                                                        |
| ------------ | ------------------------------------------------------------------------------------------------------------------ |
| `ValueError` | If spec is a mapping with a gen key, which would make a new generator on every call, or the check finds a problem. |

Source code in `src/desflow/values/runtime.py`

```python
def value(self, spec: Any, entity: Any = None) -> Any:
    """Evaluates a generator now, for a low-level script: a typed generator from
    `desflow.values.generator`, or any value that holds one.

    The generator is checked as a `Template` checks its payload, so a `row` file is
    read from the working folder and a generator that cannot work is refused. It
    takes its random stream from the first call, so call `value` with the same
    object each time: a `sequence` counts and a `unique` choice refuses on it.

    Args:
        spec: The generator, a mapping or list that holds one, or a constant.
        entity: The entity whose attributes `attr` reads, or None.

    Raises:
        ValueError: If `spec` is a mapping with a `gen` key, which would make a
            new generator on every call, or the check finds a problem.
    """
    from pathlib import Path

    from desflow.values.check import Place, check_value
    from desflow.values.template import bind

    if isinstance(spec, Mapping) and "gen" in spec:
        raise ValueError(
            "value takes a generator made with generator(...), not a mapping: "
            "make it once with generator({...}) and pass that object on each "
            "call, so a sequence counts and a unique choice refuses across calls"
        )
    self._free += 1
    bind(spec, ("value", self._free), overwrite=False)
    place = Place(in_task=True, base_dir=Path.cwd(), vars_known=False)
    problems = [
        f"{'.'.join(str(p) for p in path)}: {message}"
        for path, message in check_value(
            spec, ("value", self._free), set(), place, mapping_field=False
        )
    ]
    if problems:
        raise ValueError("; ".join(problems))
    return self.evaluate(spec, self.scope_of(entity, keyed=True))
```

## desflow.values.Aggregate

Bases: `Gen`

`aggregate`: `mean`, `sum`, `min`, `max` or `count` over the last `last` rows of the task `task` that `where` keeps. `where` is an expression over the row's own fields, such as `lead_days == 3 and precipitation > 0`; without it every row counts. `count` counts rows and takes no `path`; the others read the number at `path`. A reading looks back through the rows the task keeps (its `history`) until `last` rows are kept, and takes the rows there are when `where` keeps fewer.

### Methods:

#### evaluate

```python
evaluate(run, scope)
```

The value of this generator.

Parameters:

| Name    | Type           | Description                                                   | Default    |
| ------- | -------------- | ------------------------------------------------------------- | ---------- |
| `run`   | `ValueRuntime` | The value runtime, which holds the generator's random stream. | *required* |
| `scope` | `Scope`        | What the expressions here read.                               | *required* |

Returns:

| Name  | Type  | Description |
| ----- | ----- | ----------- |
| `Any` | `Any` | The value.  |

Source code in `src/desflow/values/models.py`

```python
def evaluate(self, run: "ValueRuntime", scope: Scope) -> Any:
    """The value of this generator.

    Args:
        run: The value runtime, which holds the generator's random stream.
        scope: What the expressions here read.

    Returns:
        Any: The value.
    """
    return run.aggregate(self, scope)
```

## desflow.values.Fake

Bases: `Gen`

`fake`: a value from the Faker library. `method` names any method of Faker's providers, such as `name`, `email`, `isbn13` or `credit_card_number`, and `args` and `kwargs` are passed to it. `locale` picks the language and country, `en_US` by default. It needs the `fake` extra.

Each `fake` generator has a Faker of its own, seeded from the run's seed and its place in the file, so the same seed gives the same values and adding a field changes no other. With no seed, the values change on every run. A date, a time or a decimal result is written as text or a float.

### Methods:

#### evaluate

```python
evaluate(run, scope)
```

The value of this generator.

Parameters:

| Name    | Type           | Description                                                   | Default    |
| ------- | -------------- | ------------------------------------------------------------- | ---------- |
| `run`   | `ValueRuntime` | The value runtime, which holds the generator's random stream. | *required* |
| `scope` | `Scope`        | What the expressions here read.                               | *required* |

Returns:

| Name  | Type  | Description |
| ----- | ----- | ----------- |
| `Any` | `Any` | The value.  |

Source code in `src/desflow/values/models.py`

```python
def evaluate(self, run: "ValueRuntime", scope: Scope) -> Any:
    """The value of this generator.

    Args:
        run: The value runtime, which holds the generator's random stream.
        scope: What the expressions here read.

    Returns:
        Any: The value.
    """
    faker = run.faker(self, self.locale)
    args = [run.evaluate(a, scope) for a in self.args]
    kwargs = {k: run.evaluate(v, scope) for k, v in self.kwargs.items()}
    return getattr(faker, self.method)(*args, **kwargs)
```

## desflow.values.HistogramBin

Bases: `BaseModel`

One bin of a `lookup` histogram: `bin` is the share of the rows it covers, in the order they were written, and `frequency` is the chance that a draw falls in it. Both are scaled to add up to 1, so `{bin: 2, frequency: 8}, {bin: 8, frequency: 2}` means the same as 0.2 with 0.8, and 0.8 with 0.2.

## desflow.values.Lookup

Bases: `Gen`

`lookup`: a row of the finished payloads of the task `task`, or the part of it at `path` (dotted; an integer part indexes a list).

A row is readable from the instant the task's finished record is published. The task keeps its last `history` rows (default 1,000,000).

`strategy` is `random` (the default), `first` (the oldest row kept) or `last` (the newest). `histogram` splits the rows kept, in the order they were written, into bins of the stated shares; a draw picks a bin by its frequency and then a row of the bin at random, so it is for `random` only. A bin that holds no row yet is left out of the draw, and while no bin with a frequency above 0 holds a row (a few rows and a last bin of frequency 0), the draw is over all the rows. `latest_by` keeps only the newest row for each value of that field of the row, so a lookup sees a customer's latest address; `strategy` and `histogram` then choose among those rows, oldest first by the time each was written. `distinct` draws without replacement within one `repeat`, so the items of one order differ.

### Methods:

#### prepare

```python
prepare(run)
```

See `Gen.prepare`.

Parameters:

| Name  | Type           | Description                                                   | Default    |
| ----- | -------------- | ------------------------------------------------------------- | ---------- |
| `run` | `ValueRuntime` | The value runtime, which holds the generator's random stream. | *required* |

Source code in `src/desflow/values/models.py`

```python
def prepare(self, run: "ValueRuntime") -> Prepared:
    """See `Gen.prepare`.

    Args:
        run: The value runtime, which holds the generator's random stream.
    """
    return run.lookup_of(self), False
```

#### short

```python
short(run)
```

See `Gen.short`.

Parameters:

| Name  | Type           | Description                                                    | Default    |
| ----- | -------------- | -------------------------------------------------------------- | ---------- |
| `run` | `ValueRuntime` | The value runtime, which holds the rows and the random stream. | *required* |

Source code in `src/desflow/values/models.py`

```python
def short(self, run: "ValueRuntime") -> Optional[Short]:
    """See `Gen.short`.

    Args:
        run: The value runtime, which holds the rows and the random stream.
    """
    found = run.cells_of(self)
    if found is None:
        return None
    rows, cells = found
    return (
        "({cells}[{rows}.start + int({integers}(len({cells}) - {rows}.start))]"
        " if {cells} else {read}(None))",
        {
            "cells": cells,
            "rows": rows,
            "integers": run.rng(self).integers,
            "read": run.reader(self),
        },
    )
```

## desflow.values.Previous

Bases: `Gen`

`previous`: the last finished payload of the same task for the same stream, or the part of it at `path`. The stream is the arrival, so all the entities it starts share one, except for an arrival with `count` or `keys`, where each entity has its own. `default` is evaluated only when the stream has no finished payload yet, and without one the first reading is null.

### Methods:

#### evaluate

```python
evaluate(run, scope)
```

The value of this generator.

Parameters:

| Name    | Type           | Description                                                   | Default    |
| ------- | -------------- | ------------------------------------------------------------- | ---------- |
| `run`   | `ValueRuntime` | The value runtime, which holds the generator's random stream. | *required* |
| `scope` | `Scope`        | What the expressions here read.                               | *required* |

Returns:

| Name  | Type  | Description |
| ----- | ----- | ----------- |
| `Any` | `Any` | The value.  |

Source code in `src/desflow/values/models.py`

```python
def evaluate(self, run: "ValueRuntime", scope: Scope) -> Any:
    """The value of this generator.

    Args:
        run: The value runtime, which holds the generator's random stream.
        scope: What the expressions here read.

    Returns:
        Any: The value.
    """
    return run.previous(self, scope)
```

## desflow.values.Row

Bases: `Gen`

`row`: one row of a CSV or Parquet file as a mapping, read once at load. A cell of digits is read as a number, so a postal code with leading zeros loses them; write them with `{gen: format, template: "{n:05d}"}`. `where` is an expression over the row's columns that keeps some rows; `weight` names a column of weights; `order` is `random` (the default), `sequential`, `shuffle` (every row once, in a random order) or `circular` (in file order, again from the first); `on_end` says what a `sequential` or `shuffle` order does when the rows run out: `error` (the default), `loop` or `stop`, which ends the run.

### Methods:

#### evaluate

```python
evaluate(run, scope)
```

The value of this generator.

Parameters:

| Name    | Type           | Description                                                   | Default    |
| ------- | -------------- | ------------------------------------------------------------- | ---------- |
| `run`   | `ValueRuntime` | The value runtime, which holds the generator's random stream. | *required* |
| `scope` | `Scope`        | What the expressions here read.                               | *required* |

Returns:

| Name  | Type  | Description |
| ----- | ----- | ----------- |
| `Any` | `Any` | The value.  |

Source code in `src/desflow/values/models.py`

```python
def evaluate(self, run: "ValueRuntime", scope: Scope) -> Any:
    """The value of this generator.

    Args:
        run: The value runtime, which holds the generator's random stream.
        scope: What the expressions here read.

    Returns:
        Any: The value.
    """
    if self._rows is None:
        raise self.fail("the file was not read when the blueprint was loaded")
    return run.pick_row(self, self._rows)
```
