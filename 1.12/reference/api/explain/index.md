# Explain Functions

Work out how busy a model will be, without a run. [Python API](https://jaehyeon.me/desflow/latest/reference/api/index.md) lists every name.

`SimulationContext.analyze` is the usual entry point, and `desflow explain` prints the same `Explanation`. `build_graph`, `analyze` and `verify` are the steps it takes, and `render_terminal` and `to_json` print the result. The JSON form is experimental through 1.x.

## desflow.explain.Explanation

Bases: `_Model`

A model's graph and its analysis.

Attributes:

| Name                | Type                     | Description                                                                                                         |
| ------------------- | ------------------------ | ------------------------------------------------------------------------------------------------------------------- |
| `schema_version`    | `Literal['0']`           | The version of this shape, "0" while it is experimental.                                                            |
| `sim_id`            | `str`                    | The model's sim id.                                                                                                 |
| `target`            | `float`                  | The utilisation the hints aim for.                                                                                  |
| `graph`             | `Graph`                  | The graph.                                                                                                          |
| `arrivals`          | `List[ArrivalResult]`    | Each arrival.                                                                                                       |
| `tasks`             | `List[TaskResult]`       | Each task.                                                                                                          |
| `resources`         | `List[ResourceResult]`   | Each resource.                                                                                                      |
| `holders`           | `List[HolderResult]`     | Each store and container.                                                                                           |
| `bottleneck`        | `Optional[str]`          | The resource with the highest utilisation the formulas cover, or with scenario steps the highest load over the run. |
| `bottleneck_reason` | `Optional[str]`          | Why no bottleneck can be named, when none is.                                                                       |
| `hints`             | `List[Hint]`             | Changes that bring each resource to target.                                                                         |
| `intervals`         | `List[Interval]`         | The parts of the run between scenario steps, for a model that only such steps change.                               |
| `run_loads`         | `List[RunLoad]`          | Each resource's load over the run, with intervals.                                                                  |
| `verification`      | `Optional[Verification]` | What --verify found, when it ran.                                                                                   |

## desflow.explain.build_graph

```python
build_graph(context)
```

Builds the graph of a context from what it declares, without starting it.

Parameters:

| Name      | Type                | Description                                       | Default    |
| --------- | ------------------- | ------------------------------------------------- | ---------- |
| `context` | `SimulationContext` | A builder or YAML context, before or after a run. | *required* |

Returns:

| Name    | Type    | Description                                                                                                |
| ------- | ------- | ---------------------------------------------------------------------------------------------------------- |
| `Graph` | `Graph` | Its arrivals, tasks, resources, stores, containers, opaque code and the exit, with the edges between them. |

Source code in `src/desflow/explain/graph.py`

```python
def build_graph(context: "SimulationContext") -> Graph:
    """Builds the graph of a context from what it declares, without starting it.

    Args:
        context: A builder or YAML context, before or after a run.

    Returns:
        Graph: Its arrivals, tasks, resources, stores, containers, opaque code and
            the exit, with the edges between them.
    """
    parts = parts_of(context)
    nodes: List[Node] = []
    edges: List[Edge] = []
    for name, config in parts.arrivals.configs.items():
        if name in parts.arrivals.replays:
            continue  # a replay with on_end: switch, which is one node below
        nodes.append(
            Node(
                id=node_id("arrival", name),
                kind="arrival",
                label=name,
                distribution=_parameters(config),
                features=features.arrival_features(context, name),
            )
        )
    for name in dict.fromkeys((*parts.arrivals.replays, *parts.arrivals.streams)):
        nodes.append(
            Node(
                id=node_id("arrival", name),
                kind="arrival",
                label=name,
                features=features.arrival_features(context, name),
            )
        )
    for name, plan in parts.arrivals.plans.items():
        # An arrival with `initial` alone draws no gaps, and still starts its task
        if plan.gap is not None or plan.sourceless:
            nodes.append(
                Node(
                    id=node_id("arrival", name),
                    kind="arrival",
                    label=name,
                    features=features.arrival_features(context, name),
                )
            )
    for arrival, task in parts.arrivals.spawns.items():
        edges.append(
            Edge(
                source=node_id("arrival", arrival),
                target=node_id("task", task),
                kind="spawn",
            )
        )
    _add_opaque(context, nodes, edges)
    ends = False
    for name, spec in parts.tasks.specs.items():
        service = parts.services.get(spec.service_id or "")
        nodes.append(
            Node(
                id=node_id("task", name),
                kind="task",
                label=name,
                distribution=_parameters(service),
                features=features.task_features(context, spec),
                priority=features.priority(spec),
                joins=[node_id("task", name) for name in child_flows(spec.wait)],
                service=spec.service_id,
            )
        )
        ends = task_edges(spec, nodes, edges) or ends
    edges += signal_edges(parts.tasks.specs, parts.signals.on)
    for name, capacity in parts.holders.resources_config.items():
        current: Any
        most: Any
        if named := getattr(capacity, "units", None):
            current, most = sum(unit.on_duty for unit in named.values()), len(named)
        else:
            current = 1 if capacity.current_cap is None else capacity.current_cap
            most = current if capacity.max_cap is None else capacity.max_cap
        nodes.append(
            Node(
                id=node_id("resource", name),
                kind="resource",
                label=name,
                capacity=units(current),
                max_capacity=units(most),
                features=features.resource_features(context, name),
                queue=features.queue_order(context, name),
            )
        )
    for kind, configs in (
        ("store", parts.holders.stores_config),
        ("container", parts.holders.containers_config),
    ):
        for name in configs:
            nodes.append(Node(id=node_id(kind, name), kind=kind, label=name))
    if ends:
        nodes.append(Node(id=EXIT, kind="exit", label="exit"))
    return Graph(
        sim_id=context.sim_id,
        nodes=nodes,
        edges=edges,
        features=features.model_features(context),
        delivery_faults=features.delivery_faults(context),
    )
```

## desflow.explain.Graph

Bases: `_Model`

A model as nodes and edges, read from its declared linkage.

Attributes:

| Name              | Type         | Description                                                                                                                                                      |
| ----------------- | ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `sim_id`          | `str`        | The model's sim id.                                                                                                                                              |
| `nodes`           | `List[Node]` | Every node.                                                                                                                                                      |
| `edges`           | `List[Edge]` | Every edge.                                                                                                                                                      |
| `features`        | `List[str]`  | What changes demand or capacity during the run, for the whole model, such as scenario steps.                                                                     |
| `delivery_faults` | `List[str]`  | The delivery faults of each sink that has some, such as drop, delay of sink kafka. They change what the sink receives, not the process, so every estimate holds. |

## desflow.explain.Node

Bases: `_Model`

One part of the model.

Attributes:

| Name           | Type                       | Description                                                                                                                                                     |
| -------------- | -------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `id`           | `str`                      | Unique in the graph: the kind and the name, such as task:pack_order.                                                                                            |
| `kind`         | `NodeKind`                 | arrival, task, resource, store, container, opaque or exit.                                                                                                      |
| `label`        | `str`                      | The name in the model, such as pack_order.                                                                                                                      |
| `opaque`       | `bool`                     | True for code explain cannot read, such as a hand-written arrival_loop or an add_process function.                                                              |
| `distribution` | `Optional[Dict[str, Any]]` | An arrival's gaps or a task's service, as its parameters such as {"dist": "exponential", "rate": 1.8}; None for a replayed arrival or a task without a service. |
| `capacity`     | `Optional[int]`            | A resource's current_cap; None for no limit.                                                                                                                    |
| `max_capacity` | `Optional[int]`            | A resource's max_cap; None for no limit.                                                                                                                        |
| `features`     | `List[str]`                | What the queueing formulas leave out, such as patience.                                                                                                         |
| `queue`        | `Optional[str]`            | A resource's queue order: fifo, lifo or priority.                                                                                                               |
| `priority`     | `Optional[str]`            | A task's priority as it was given: a number, an expression's text, or function; None for none, which ranks 0.                                                   |
| `joins`        | `List[str]`                | The ids of the tasks a task starts as child flows, when it waits for all of them and for nothing else.                                                          |
| `service`      | `Optional[str]`            | The name of a task's service, as its registry paths have it; None for a task without one.                                                                       |

## desflow.explain.Edge

Bases: `_Model`

A link between two nodes.

Attributes:

| Name          | Type              | Description                                                                                                                                                                             |
| ------------- | ----------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `source`      | `str`             | The id of the node it leaves.                                                                                                                                                           |
| `target`      | `str`             | The id of the node it reaches.                                                                                                                                                          |
| `kind`        | `EdgeKind`        | spawn (an arrival or a task starts an entity at a task), uses (a task holds a resource), next (a task's route to the next task or to the exit), takes and gives (a task's get and put). |
| `probability` | `Optional[float]` | The share of the source's entities that take a next or a spawn edge, where the model fixes it; None where the run decides it.                                                           |

## desflow.explain.ArrivalResult

Bases: `_Model`

An arrival's rate and the variability of its gaps.

Attributes:

| Name     | Type              | Description                                       |
| -------- | ----------------- | ------------------------------------------------- |
| `name`   | `str`             | The arrival's name.                               |
| `rate`   | `Optional[float]` | λ, entities a second; None when unknown.          |
| `ca2`    | `Optional[float]` | The squared coefficient of variation of the gaps. |
| `reason` | `Optional[str]`   | Why the rate is unknown.                          |

## desflow.explain.CapacityRow

Bases: `_Model`

Utilisation at one number of units.

Attributes:

| Name          | Type     | Description                |
| ------------- | -------- | -------------------------- |
| `capacity`    | `int`    | The number of units.       |
| `utilization` | `float`  | ρ at that number.          |
| `status`      | `Status` | OK, CONGESTED or UNSTABLE. |

## desflow.explain.Comparison

Bases: `_Model`

One analytical value beside the value a run measured.

Attributes:

| Name         | Type              | Description                                                                                                                                                                                    |
| ------------ | ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `node`       | `str`             | The resource, task or arrival.                                                                                                                                                                 |
| `measure`    | `str`             | What is compared: utilization, queue_length, wait or throughput.                                                                                                                               |
| `analytical` | `Optional[float]` | The value of the analysis; None where it has none.                                                                                                                                             |
| `measured`   | `Optional[float]` | The run's value, or the mean of the replications; None when a run has no reading for it.                                                                                                       |
| `half_width` | `Optional[float]` | The half-width of the replications' interval.                                                                                                                                                  |
| `differs`    | `Optional[bool]`  | True when they disagree: by more than 10 percent for one run; for replications, by more than the interval's half-width and more than 1 percent; None without an analytical value or a reading. |
| `reason`     | `Optional[str]`   | Why the measure is not compared: where analytical is None, or where a run has no reading.                                                                                                      |

## desflow.explain.Hint

Bases: `_Model`

A change that brings a resource to the target utilisation.

Attributes:

| Name       | Type                         | Description                                                                  |
| ---------- | ---------------------------- | ---------------------------------------------------------------------------- |
| `resource` | `str`                        | The resource's name.                                                         |
| `kind`     | `Literal['servers', 'rate']` | servers (a number of units) or rate (the rate into it at its current units). |
| `value`    | `float`                      | The number of units, or the rate.                                            |
| `text`     | `str`                        | The hint as a sentence.                                                      |

## desflow.explain.HolderResult

Bases: `_Model`

A store's or container's put and get rates.

Attributes:

| Name       | Type                            | Description                                                  |
| ---------- | ------------------------------- | ------------------------------------------------------------ |
| `name`     | `str`                           | Its name.                                                    |
| `kind`     | `Literal['store', 'container']` | store or container.                                          |
| `put_rate` | `Optional[float]`               | Puts a second from the tasks that add to it, where known.    |
| `get_rate` | `Optional[float]`               | Gets a second from the tasks that take from it, where known. |
| `reason`   | `str`                           | Why there is no queueing analysis.                           |

## desflow.explain.Interval

Bases: `_Model`

A part of a run in which no scenario step changes the model.

Attributes:

| Name       | Type                         | Description                                                    |
| ---------- | ---------------------------- | -------------------------------------------------------------- |
| `start`    | `float`                      | The clock's reading at its start, in seconds.                  |
| `end`      | `Optional[float]`            | The clock's reading at its end; None when the run has no end.  |
| `arrivals` | `Dict[str, Optional[float]]` | Each arrival's rate, 0 for one that is off; None when unknown. |
| `tasks`    | `Dict[str, Optional[float]]` | Each task's rate; None when unknown.                           |
| `services` | `Dict[str, float]`           | Each task's mean service time.                                 |
| `loads`    | `List[IntervalLoad]`         | Each resource's work and units.                                |

## desflow.explain.IntervalLoad

Bases: `_Model`

A resource's work and units between two scenario steps.

Attributes:

| Name         | Type              | Description                                                                                    |
| ------------ | ----------------- | ---------------------------------------------------------------------------------------------- |
| `resource`   | `str`             | The resource's name.                                                                           |
| `rate`       | `Optional[float]` | λ, requests a second; None when unknown.                                                       |
| `work`       | `Optional[float]` | λ τ, the units the arriving work keeps busy; None when unknown.                                |
| `capacity`   | `Optional[int]`   | Its current_cap in the interval; None for no limit.                                            |
| `overloaded` | `Optional[bool]`  | Whether the work is at or above the capacity, so the queue does not settle; None when unknown. |

## desflow.explain.ResourceResult

Bases: `_Model`

A resource's load, utilisation, status and wait estimate.

Attributes:

| Name           | Type                | Description                                                                                                                                                                  |
| -------------- | ------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`         | `str`               | The resource's name.                                                                                                                                                         |
| `rate`         | `Optional[float]`   | λ, requests a second, summed over its tasks.                                                                                                                                 |
| `service_mean` | `Optional[float]`   | τ, the mean service time weighted by each task's rate.                                                                                                                       |
| `service_rate` | `Optional[float]`   | μ = 1 / τ.                                                                                                                                                                   |
| `servers`      | `Optional[int]`     | c, its current_cap; None for no limit.                                                                                                                                       |
| `utilization`  | `Optional[float]`   | ρ = λ τ / c.                                                                                                                                                                 |
| `status`       | `Optional[Status]`  | OK below 0.85, CONGESTED from 0.85, UNSTABLE from 1.                                                                                                                         |
| `wait`         | `Optional[float]`   | Wq, the mean wait in the queue, where a formula applies.                                                                                                                     |
| `queue_length` | `Optional[float]`   | Lq = λ Wq.                                                                                                                                                                   |
| `in_system`    | `Optional[float]`   | L = λ (Wq + τ).                                                                                                                                                              |
| `method`       | `Optional[str]`     | The formula behind the wait: kingman (exact, for a Poisson input), kingman_approx (an approximation, for other gaps, which --verify does not compare), erlang_c or no_limit. |
| `reason`       | `Optional[str]`     | Why the utilisation is unknown.                                                                                                                                              |
| `wait_reason`  | `Optional[str]`     | Why the wait is not estimated.                                                                                                                                               |
| `capacities`   | `List[CapacityRow]` | ρ at each number of units the resource allows.                                                                                                                               |

## desflow.explain.RunLoad

Bases: `_Model`

A resource's work and capacity over a whole run with scenario steps.

Attributes:

| Name       | Type              | Description                                                                                                       |
| ---------- | ----------------- | ----------------------------------------------------------------------------------------------------------------- |
| `resource` | `str`             | The resource's name.                                                                                              |
| `work`     | `Optional[float]` | The seconds of service that the arrivals of the run bring, whether or not they reach the resource before its end. |
| `capacity` | `Optional[float]` | The seconds its units are open: each interval's length times its units; None for no limit.                        |
| `load`     | `Optional[float]` | work divided by capacity; above 1 the run ends with work left.                                                    |
| `reason`   | `Optional[str]`   | Why the load is unknown.                                                                                          |

## desflow.explain.TaskResult

Bases: `_Model`

A task's rate from flow balance, and its service.

Attributes:

| Name           | Type              | Description                                               |
| -------------- | ----------------- | --------------------------------------------------------- |
| `name`         | `str`             | The task's name.                                          |
| `rate`         | `Optional[float]` | λ, instances started a second; None when unknown.         |
| `service_mean` | `float`           | The effective mean service time; 0 without a service.     |
| `cs2`          | `float`           | The squared coefficient of variation of the service time. |
| `reason`       | `Optional[str]`   | Why the rate is unknown.                                  |

## desflow.explain.Verification

Bases: `_Model`

What `--verify` ran and found.

Attributes:

| Name           | Type               | Description                                                   |
| -------------- | ------------------ | ------------------------------------------------------------- |
| `until`        | `float`            | The end of each run, or where the arrivals stop when stopped. |
| `stopped`      | `bool`             | True when the model's run.stop can end a run before until.    |
| `warmup`       | `Optional[float]`  | The model's warm-up; the measures leave it out.               |
| `seed`         | `int`              | The seed, or the seed the replications' seeds come from.      |
| `replications` | `Optional[int]`    | The number of runs, or None for one.                          |
| `comparisons`  | `List[Comparison]` | Every comparison.                                             |
| `note`         | `str`              | What the check does and does not show.                        |

## desflow.explain.analyze

```python
analyze(graph, target=0.85, periods=(), stopped=False)
```

Analyses a graph: rates by flow balance, then each resource's load and wait.

A value is given only where the formulas cover it (`support.py`); everywhere else it is None, with the reason.

Parameters:

| Name      | Type               | Description                                                                   | Default    |
| --------- | ------------------ | ----------------------------------------------------------------------------- | ---------- |
| `graph`   | `Graph`            | The graph build_graph made.                                                   | *required* |
| `target`  | `float`            | The utilisation the hints aim for, above 0 and at most 10.                    | `0.85`     |
| `periods` | `Sequence[Period]` | The parts of the run between scenario steps, as context.analyze() gives them. | `()`       |
| `stopped` | `bool`             | Whether run.stop can end the run before run.until.                            | `False`    |

Returns:

| Name          | Type          | Description                 |
| ------------- | ------------- | --------------------------- |
| `Explanation` | `Explanation` | The graph and its analysis. |

Raises:

| Type         | Description                |
| ------------ | -------------------------- |
| `ValueError` | If target is out of range. |

Source code in `src/desflow/explain/analysis.py`

```python
def analyze(
    graph: Graph,
    target: float = 0.85,
    periods: Sequence["Period"] = (),
    stopped: bool = False,
) -> Explanation:
    """Analyses a graph: rates by flow balance, then each resource's load and wait.

    A value is given only where the formulas cover it (`support.py`); everywhere
    else it is None, with the reason.

    Args:
        graph: The graph `build_graph` made.
        target: The utilisation the hints aim for, above 0 and at most 10.
        periods: The parts of the run between scenario steps, as
            `context.analyze()` gives them.
        stopped: Whether `run.stop` can end the run before `run.until`.

    Returns:
        Explanation: The graph and its analysis.

    Raises:
        ValueError: If `target` is out of range.
    """
    if not 0 < target <= 10:
        raise ValueError(f"target must be above 0 and at most 10, got {target:g}")
    arrivals = arrival_results(graph)
    tasks = task_results(graph, arrivals)
    by_id = {f"task:{t.name}": t for t in tasks}
    users = loads.users(graph)
    functions = loads.processes(graph)
    nodes = {node.id: node for node in graph.nodes}
    marks = support.static_marks(graph)
    if periods:
        # One reason for every arrival and task, also for an arrival that starts off;
        # the load over the run names what the intervals leave out
        marks = dict.fromkeys(marks, _BY_INTERVAL)
        every: List[Union[ArrivalResult, TaskResult]] = [*arrivals, *tasks]
        for result in every:
            result.rate = result.reason = None
    while True:
        _unmark({**by_id, **{f"arrival:{a.name}": a for a in arrivals}}, marks)
        resources = [
            loads.load(node, [by_id[t] for t in users[node.id]], functions)
            for node in loads.resources(graph)
        ]
        before = len(marks)
        for node, r in zip(loads.resources(graph), resources):
            if r.status == "UNSTABLE":
                support.mark(
                    graph,
                    marks,
                    support.downstream(graph, users[node.id]),
                    f"its work comes through unstable {r.name}",
                )
        if len(marks) == before:
            break
    passes = stations(graph, by_id, users, {f"resource:{r.name}": r for r in resources})
    poisson = poisson_tasks(graph, by_id, passes)
    for node, resource in zip(loads.resources(graph), resources):
        if loads.mixed_priorities(node, [nodes[t] for t in users[node.id]]):
            resource.wait_reason = resource.reason or _PRIORITY
            continue
        fill_wait(graph, node, resource, users[node.id], by_id, poisson, arrivals)
    bottleneck, why = loads.bottleneck(resources)
    intervals, run_loads = interval_results(periods, stopped)
    if intervals and run_bottleneck(run_loads) is not None:
        bottleneck, why = run_bottleneck(run_loads), None
    elif run_loads:
        why = f"{run_loads[0].resource}: {run_loads[0].reason}"
    found = []
    if not functions:
        for node, resource in zip(loads.resources(graph), resources):
            found += hints(resource, target, node.max_capacity)
    return Explanation(
        sim_id=graph.sim_id,
        target=target,
        graph=graph,
        arrivals=arrivals,
        tasks=tasks,
        resources=resources,
        holders=holder_results(graph, by_id),
        bottleneck=bottleneck,
        bottleneck_reason=why,
        hints=found,
        intervals=intervals,
        run_loads=run_loads,
    )
```

## desflow.explain.verify

```python
verify(
    model,
    explanation,
    until=None,
    seed=None,
    replications=None,
)
```

Runs the model unpaced and adds the comparison to the explanation.

Each run is a replication's run (`run_once`): no ingress, no egress, statistics at `typical`. It compares, per resource, `utilization_avg` / 100 with ρ and `queue_length_avg` with Lq; per task with one resource, `wait_mean` with Wq; per arrival, `flows.<arrival>.finished` over the time after the warm-up with λ, except in a model whose `run.stop` can end a run early, which has no throughput comparison. With scenario steps, the utilisation and the throughput are compared with the mean of the intervals (`intervals.py`).

A drain goes on after `until` with no new arrivals, and the averages over time include it. They are compared as the same total over the time to `until`, in which that work arrived. With a warm-up too, a run also finishes work that came before the measured time, so a long drain leaves them and the throughput uncompared.

Parameters:

| Name           | Type                      | Description                                                                                                      | Default    |
| -------------- | ------------------------- | ---------------------------------------------------------------------------------------------------------------- | ---------- |
| `model`        | `Any`                     | A blueprint path, or a function that builds the context again.                                                   | *required* |
| `explanation`  | `Explanation`             | The analysis to compare with.                                                                                    | *required* |
| `until`        | `Union[float, str, None]` | The end of each run; the blueprint's run.until when None.                                                        | `None`     |
| `seed`         | `Optional[int]`           | The run's seed, or the seed the replications' seeds come from; the model's random_seed, or one drawn, when None. | `None`     |
| `replications` | `Optional[int]`           | The number of runs, 2 or more; None for one run.                                                                 | `None`     |

Returns:

| Name          | Type          | Description                                  |
| ------------- | ------------- | -------------------------------------------- |
| `Explanation` | `Explanation` | A copy of explanation with its verification. |

Raises:

| Type         | Description                                                                                                                                  |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If the model is a LowLevelModel, there is no end time, the end is not after the warm-up, or replications is not a whole number of 2 or more. |

Source code in `src/desflow/explain/verify.py`

```python
def verify(
    model: Any,
    explanation: Explanation,
    until: Union[float, str, None] = None,
    seed: Optional[int] = None,
    replications: Optional[int] = None,
) -> Explanation:
    """Runs the model unpaced and adds the comparison to the explanation.

    Each run is a replication's run (`run_once`): no ingress, no egress, statistics
    at `typical`. It compares, per resource, `utilization_avg` / 100 with ρ and
    `queue_length_avg` with Lq; per task with one resource, `wait_mean` with Wq; per
    arrival, `flows.<arrival>.finished` over the time after the warm-up with λ, except
    in a model whose `run.stop` can end a run early, which has no throughput comparison.
    With scenario steps, the utilisation and the throughput are compared with the mean
    of the intervals (`intervals.py`).

    A drain goes on after `until` with no new arrivals, and the averages over time
    include it. They are compared as the same total over the time to `until`, in
    which that work arrived. With a warm-up too, a run also finishes work that came
    before the measured time, so a long drain leaves them and the throughput
    uncompared.

    Args:
        model: A blueprint path, or a function that builds the context again.
        explanation: The analysis to compare with.
        until: The end of each run; the blueprint's `run.until` when None.
        seed: The run's seed, or the seed the replications' seeds come from; the
            model's `random_seed`, or one drawn, when None.
        replications: The number of runs, 2 or more; None for one run.

    Returns:
        Explanation: A copy of `explanation` with its `verification`.

    Raises:
        ValueError: If the model is a `LowLevelModel`, there is no end time, the end
            is not after the warm-up, or `replications` is not a whole number of 2 or
            more.
    """
    from desflow.analysis.intervals import interval
    from desflow.analysis.models import context_of, run_once, seconds, spawn_seeds
    from desflow.analysis.runner import run_replications
    from desflow.builder.context import parts_of
    from desflow.core.statistics import published_value

    if replications is not None:
        checked_whole(replications, "replications", 2)
    if seed is not None:
        checked_whole(seed, "seed", 0)
    context = context_of(model)
    if context is None:
        raise ValueError(
            "verify needs a model it can build again; a LowLevelModel cannot be "
            "verified, so pass a blueprint path or a factory"
        )
    end = seconds(until)
    if end is None:
        end = seconds(parts_of(context).defaults.until)
    if end is None:
        raise ValueError(
            "verify needs an end time: pass until, or set run.until in the blueprint"
        )
    start = context.initial_time + (context.warmup or 0.0)
    if end <= start:
        raise ValueError(window_error(end, start, "verify"))
    if seed is None:
        seed = context.random_seed
    if seed is None:
        seed = secrets.randbelow(2**32)
    if replications is None:
        results = [run_once(model, seed=seed, until=end, stats="typical")]
    else:
        results = run_replications(
            model, spawn_seeds(seed, replications), until=end, stats="typical"
        )
    defaults = parts_of(context).defaults
    stopped = defaults.stop is not None
    comparisons = []
    seen = {name for r in results for name in r.readings}
    drained = max(r.ended_at for r in results) - end
    mixed = context.warmup and drained > _SHORT_DRAIN * (end - start)
    # A warm-up leaves out the entities that `initial` starts at once
    plans = parts_of(context).arrivals.plans
    opening = frozenset(
        name for name, plan in plans.items() if plan.initial and not context.warmup
    )
    for pair in pairs(explanation, end, stopped, start, defaults.drain, opening):
        if mixed and pair.measure != "wait" and pair.analytical is not None:
            pair = pair._replace(analytical=None, reason=_MIXED)
        found = [
            published_value(
                r.readings,
                f"{r.sim_id}.stats.{pair.statistic}",
                seen,
                prefix=f"{r.sim_id}.stats.",
            )
            for r in results
        ]
        numbers = [
            float(v) * pair.scale * (_longer(r, start, end) if pair.by_time else 1.0)
            for r, v in zip(results, found)
            if v is not None
        ]
        # A run in which nothing it measures happened has no reading
        complete = numbers if len(numbers) == len(found) else None
        comparisons.append(compare(pair, complete, interval))
    return explanation.model_copy(
        update={
            "verification": Verification(
                until=end,
                stopped=stopped,
                warmup=context.warmup,
                seed=seed,
                replications=replications,
                comparisons=comparisons,
                note=NOTE,
            )
        }
    )
```

## desflow.explain.render_terminal

```python
render_terminal(explanation, width=None)
```

Returns the explanation as plain text: the graph as a tree from each arrival, the resources, the units each allows, the work between scenario steps, the bottleneck, what is not estimated and why, the hints, and with `--verify` the comparison.

Parameters:

| Name          | Type            | Description                                                | Default    |
| ------------- | --------------- | ---------------------------------------------------------- | ---------- |
| `explanation` | `Explanation`   | What analyze or context.analyze() returned.                | *required* |
| `width`       | `Optional[int]` | The width in characters; the terminal's, or 80, when None. | `None`     |

Returns:

| Name  | Type  | Description                    |
| ----- | ----- | ------------------------------ |
| `str` | `str` | The text, ending in a newline. |

Source code in `src/desflow/explain/render.py`

```python
def render_terminal(explanation: Explanation, width: Optional[int] = None) -> str:
    """Returns the explanation as plain text: the graph as a tree from each arrival,
    the resources, the units each allows, the work between scenario steps, the
    bottleneck, what is not estimated and
    why, the hints, and with `--verify` the comparison.

    Args:
        explanation: What `analyze` or `context.analyze()` returned.
        width: The width in characters; the terminal's, or 80, when None.

    Returns:
        str: The text, ending in a newline.
    """
    # An ASCII file makes Rich draw the tree and the tables with ASCII characters,
    # so the text reads the same in any terminal and on a docs page
    out = _AsciiText()
    console = Console(
        file=out,
        width=width,
        color_system=None,
        highlight=False,
        emoji=False,
        # A model's names are printed as written, so "[bold]packers" is not a style
        markup=False,
        soft_wrap=False,
    )
    tree = _tree(explanation)
    # Rich indents each level of the tree by 4 characters and drops the nodes that
    # no longer fit in what is left, so a deep graph is given the width it needs
    narrow = console.width
    console.width = max(narrow, 4 * _depth(tree) + _MIN_LABEL)
    console.print(tree)
    console.width = narrow
    console.print(resources(explanation))
    for resource in explanation.resources:
        if len(resource.capacities) > 1:
            console.print(capacities(resource))
    if explanation.intervals:
        console.print(intervals(explanation))
        rows = sum(len(i.loads) for i in explanation.intervals)
        if rows > MOST_ROWS:
            console.print(
                f"These are the {MOST_ROWS} of {rows} rows with the most work for "
                "their units; --json has every row.",
                soft_wrap=True,
            )
        console.print(run_loads(explanation))
    if explanation.bottleneck is not None:
        console.print(f"Bottleneck: {explanation.bottleneck}", soft_wrap=True)
    elif explanation.bottleneck_reason is not None:
        why = _while_verifying(explanation, explanation.bottleneck_reason)
        console.print(
            f"Bottleneck: none can be named: {why}",
            soft_wrap=True,
        )
    notes = _not_estimated(explanation)
    if notes:
        console.print("Not estimated:", soft_wrap=True)
        for line in notes:
            console.print(f"  {line}", soft_wrap=True)
    if explanation.graph.delivery_faults:
        faults = "; ".join(explanation.graph.delivery_faults)
        console.print(
            f"Delivery faults: {faults}. They change what a sink receives, not the "
            "process, so the estimates hold.",
            soft_wrap=True,
        )
    if explanation.hints:
        console.print(f"Hints for utilisation {explanation.target:g}:", soft_wrap=True)
        for hint in explanation.hints:
            console.print(f"  {hint.text}", soft_wrap=True)
    if explanation.verification is not None:
        console.print(comparisons(explanation))
        skipped = [c for c in explanation.verification.comparisons if c.reason]
        if skipped:
            console.print("Not compared:", soft_wrap=True)
            for c in skipped:
                console.print(f"  {c.node} {c.measure}: {c.reason}", soft_wrap=True)
        console.print(explanation.verification.note, soft_wrap=True)
    # Rich pads each table line to its width; the padding carries nothing
    return "".join(line.rstrip() + "\n" for line in out.getvalue().splitlines())
```

## desflow.explain.to_json

```python
to_json(explanation)
```

Returns the explanation as JSON, with `schema_version` "0".

The shape is experimental through 1.x; `explain.schema.json`, beside this module, is its schema.

Parameters:

| Name          | Type          | Description                                 | Default    |
| ------------- | ------------- | ------------------------------------------- | ---------- |
| `explanation` | `Explanation` | What analyze or context.analyze() returned. | *required* |

Returns:

| Name  | Type  | Description    |
| ----- | ----- | -------------- |
| `str` | `str` | The JSON text. |

Source code in `src/desflow/explain/render.py`

```python
def to_json(explanation: Explanation) -> str:
    """Returns the explanation as JSON, with `schema_version` "0".

    The shape is experimental through 1.x; `explain.schema.json`, beside this
    module, is its schema.

    Args:
        explanation: What `analyze` or `context.analyze()` returned.

    Returns:
        str: The JSON text.
    """
    return json.dumps(explanation.model_dump(mode="json"), indent=2)
```
