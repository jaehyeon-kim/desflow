# Resource Classes

Resources, containers and stores, with their requests. [Python API](https://jaehyeon.me/desflow/latest/reference/api/index.md) lists every name.

## desflow.ResourceBase

```python
ResourceBase(
    env,
    sim_id,
    resource_id,
    queue=DEFAULT_QUEUE_ORDER,
    preempt=False,
    queue_limit=None,
    ties="fifo",
)
```

Bases: `BaseDynamicResource`

A resource of units that tasks request, with a capacity that follows the registry.

It is `DynamicResource` built on SimPy's hooks, so a subclass changes it as a subclass of SimPy's `Resource` does: set `PutQueue` or `GetQueue`, set `request` or `release` to a `BoundClass` of a request or release class, or override `_do_put(request)` and `_do_get(release)`. Use a subclass with `type=` in `add_resource` or `type: !python module.Class` in a blueprint.

The constructor is `DynamicResource`'s, because a resource reads its capacity from the registry. A subclass that defines `__init__` takes `*args, **kwargs` and passes them on.

Grants follow SimPy's `Resource`: a request is granted when it is made if a unit is free and nothing waits ahead of it, and a release grants the head of the queue one event later, when its release event is processed; a release that gives back nothing tries the head too. Equal-time grants therefore happen in the order SimPy gives them.

Waiting requests are served in the resource's queue order: `fifo` (the default) serves the oldest first, `lifo` the newest first, and `priority` by the request's key, `(priority, time, not preempt)`, as SimPy's `PriorityResource` does: the lowest `priority` value first, then the earliest, then one that may preempt. A sequence number breaks the remaining ties, so such requests are served first in, first out.

Attributes:

| Name          | Type                           | Description                                         |
| ------------- | ------------------------------ | --------------------------------------------------- |
| `env`         | `DynamicRealtimeEnvironment`   | The active simulation environment.                  |
| `sim_id`      | `str`                          | The prefix ID (e.g., 'Shop').                       |
| `resource_id` | `str`                          | The specific resource name (e.g., 'packers').       |
| `queue_order` | `str`                          | fifo, lifo or priority.                             |
| `PutQueue`    | `Any`                          | The type of put_queue, RankedQueue by default.      |
| `GetQueue`    | `Any`                          | The type of get_queue, list by default.             |
| `put_queue`   |                                | The waiting requests in service order.              |
| `queue`       |                                | An alias of put_queue; len(queue) is how many wait. |
| `get_queue`   |                                | The releases being served, empty between events.    |
| `users`       | `List[DynamicResourceRequest]` | The granted requests, oldest first.                 |
| `count`       | `int`                          | How many users there are; the same as in_use.       |
| `request`     |                                | Makes a DynamicResourceRequest; a BoundClass.       |
| `release`     |                                | Makes a DynamicRelease; a BoundClass.               |

Initializes the resource and binds it to the registry.

Parameters:

| Name          | Type            | Description                                                                                                                                                                                                                                                                                                              | Default               |
| ------------- | --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------- |
| `env`         | `Environment`   | The SimPy environment (must include the RegistryMixIn).                                                                                                                                                                                                                                                                  | *required*            |
| `sim_id`      | `str`           | The parent simulation ID.                                                                                                                                                                                                                                                                                                | *required*            |
| `resource_id` | `str`           | The name of the resource.                                                                                                                                                                                                                                                                                                | *required*            |
| `queue`       | `str`           | The queue order: fifo, lifo or priority. Defaults to fifo. A request's priority counts only under priority.                                                                                                                                                                                                              | `DEFAULT_QUEUE_ORDER` |
| `preempt`     | `bool`          | When True, a request that finds every unit busy takes one from the user SimPy's PreemptiveResource would choose: the one whose key (priority, request time, not preempt) sorts last, if that key sorts after the request's. That user's process receives simpy.Interrupt with a Preempted cause. Needs queue="priority". | `False`               |
| `queue_limit` | `Optional[int]` | The most requests that may wait, or None for no limit. A request made while that many wait raises QueueFull, a RuntimeError, as SimPy's SortedQueue(maxlen) does, before it is granted or preempts a user. So 0 refuses every request.                                                                                   | `None`                |

Raises:

| Type         | Description                                                                                                                                                                                  |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValueError` | If queue is not one of the three orders, preempt is set without queue="priority", or queue_limit is not a whole number, is negative, or is set on a class whose PutQueue is not the default. |

Source code in `src/desflow/resources/resource.py`

```python
def __init__(
    self,
    env: Environment,
    sim_id: str,
    resource_id: str,
    queue: str = DEFAULT_QUEUE_ORDER,
    preempt: Union[bool, PreemptRule] = False,
    queue_limit: Optional[int] = None,
    ties: str = "fifo",
):
    """
    Initializes the resource and binds it to the registry.

    Args:
        env (Environment): The SimPy environment (must include the RegistryMixIn).
        sim_id (str): The parent simulation ID.
        resource_id (str): The name of the resource.
        queue (str): The queue order: `fifo`, `lifo` or `priority`. Defaults to
            `fifo`. A request's `priority` counts only under `priority`.
        preempt (bool): When True, a request that finds every unit busy takes
            one from the user SimPy's `PreemptiveResource` would choose: the one
            whose key `(priority, request time, not preempt)` sorts last, if that
            key sorts after the request's. That user's process receives
            `simpy.Interrupt` with a `Preempted` cause. Needs `queue="priority"`.
        queue_limit (Optional[int]): The most requests that may wait, or None for
            no limit. A request made while that many wait raises `QueueFull`, a
            `RuntimeError`, as SimPy's `SortedQueue(maxlen)` does, before it is
            granted or preempts a user. So 0 refuses every request.

    Raises:
        ValueError: If `queue` is not one of the three orders, `preempt` is set
            without `queue="priority"`, or `queue_limit` is not a whole number, is
            negative, or is set on a class whose `PutQueue` is not the default.
    """
    check_resource_queue(queue, preempt, ties)
    if queue_limit is not None and not (
        _is_finite_number(queue_limit) and float(queue_limit).is_integer()
    ):
        raise ValueError(f"queue_limit must be a whole number, got {queue_limit!r}")
    check_resource_type(type(self), queue_limit)
    self.preempt = bool(preempt)
    self.preempt_rule = preempt if isinstance(preempt, PreemptRule) else None
    self.queue_order = queue
    self.ties = ties
    # The first priority a request gave, which every later one must compare with
    self._first_priority: Any = _NO_PRIORITY
    # Counts requests, so equal ranks keep their arrival order
    self._sequence = itertools.count()
    self._env = env
    self.put_queue = (
        self.PutQueue(maxlen=queue_limit)
        if queue_limit is not None
        else self.PutQueue()
    )
    self.queue = self.put_queue
    self.get_queue = self.GetQueue()
    self.users: List[DynamicResourceRequest] = []
    # The down state of a breakdown: no unit is granted while it is down
    self.down = False
    self.failures = 0
    self.has_breakdowns = False
    self._down_since: Optional[float] = None
    self._downtime = 0.0
    # The events `when_busy` and `when_idle` made, woken when the resource changes
    # between holding no unit and holding one
    self._busy_waiters: List[Event] = []
    self._idle_waiters: List[Event] = []
    # The registry values `_target` last read and its result, so a grant that
    # finds both values unchanged skips the conversion
    self._target_read: Tuple[Any, Any] = (None, None)
    self._target_value: Union[int, float] = 0
    super().__init__(env, sim_id, resource_id, "resources")
    BoundClass.bind_early(self)
    # The live limit, a registry path; one given here is its value from the start.
    # A class with its own PutQueue sets its own maxlen, so it has no path.
    path = f"{sim_id}.resources.{resource_id}.queue_limit"
    self._limit_val: Optional[Any] = None
    if _default_put_queue(type(self)):
        try:
            self._limit_val = env.registry.get(path)
        except KeyError:
            pass
    else:
        env.registry._forget(path)
    if self._limit_val is not None and queue_limit is not None:
        self._limit_val.track(queue_limit)

    self._capacity = self._target()
    self._register()
```

### Attributes

#### request

```python
request = BoundClass(DynamicResourceRequest)
```

Requests one unit: `request(priority=0, preempt=True)` returns a `DynamicResourceRequest`, an event that succeeds when a unit is granted. Lower `priority` values are served first under `queue="priority"`; `preempt` lets the request take a unit from a user of a higher value on a resource built with `preempt=True`. Under `queue="priority"` every `priority` is a number, or every one is a list, because a number cannot be compared with a list; a request of the other kind raises `ValueError`. Set it to `BoundClass(MyRequest)` to use a subclass.

#### release

```python
release = BoundClass(DynamicRelease)
```

Gives a granted unit back: `release(request)` returns a `DynamicRelease`, triggered at once. Releasing a request twice, or one never granted, gives back nothing; the queue is still tried when the release is processed. With no request, the oldest unit held is given back. While units are busy above a lowered capacity, a release brings the busy count down and grants nothing until it is within the capacity. Set it to `BoundClass(MyRelease)` to use a subclass.

#### in_use

```python
in_use
```

Units currently held by tasks, including units above a lowered capacity.

#### count

```python
count
```

Number of users currently using the resource, as SimPy's `Resource.count`; the same as `in_use`.

#### capacity

```python
capacity
```

The current active capacity of the resource.

This value reflects the live state from the Registry and may change during the simulation.

## desflow.DynamicResource

```python
DynamicResource(
    env,
    sim_id,
    resource_id,
    queue=DEFAULT_QUEUE_ORDER,
    preempt=False,
    queue_limit=None,
    ties="fifo",
)
```

Bases: `ResourceBase`

A SimPy Resource with a dynamically adjustable capacity.

Unlike a standard `simpy.Resource` where capacity is fixed at creation, the `DynamicResource` listens to a `SimulationRegistry` path (e.g., 'Shop.resources.packers.current_cap'). When the registry updates the capacity, the resource adjusts at once, granting waiting requests if the capacity rises. It is `ResourceBase` as built, and the class to subclass for a resource of your own is `ResourceBase`.

Source code in `src/desflow/resources/resource.py`

```python
def __init__(
    self,
    env: Environment,
    sim_id: str,
    resource_id: str,
    queue: str = DEFAULT_QUEUE_ORDER,
    preempt: Union[bool, PreemptRule] = False,
    queue_limit: Optional[int] = None,
    ties: str = "fifo",
):
    """
    Initializes the resource and binds it to the registry.

    Args:
        env (Environment): The SimPy environment (must include the RegistryMixIn).
        sim_id (str): The parent simulation ID.
        resource_id (str): The name of the resource.
        queue (str): The queue order: `fifo`, `lifo` or `priority`. Defaults to
            `fifo`. A request's `priority` counts only under `priority`.
        preempt (bool): When True, a request that finds every unit busy takes
            one from the user SimPy's `PreemptiveResource` would choose: the one
            whose key `(priority, request time, not preempt)` sorts last, if that
            key sorts after the request's. That user's process receives
            `simpy.Interrupt` with a `Preempted` cause. Needs `queue="priority"`.
        queue_limit (Optional[int]): The most requests that may wait, or None for
            no limit. A request made while that many wait raises `QueueFull`, a
            `RuntimeError`, as SimPy's `SortedQueue(maxlen)` does, before it is
            granted or preempts a user. So 0 refuses every request.

    Raises:
        ValueError: If `queue` is not one of the three orders, `preempt` is set
            without `queue="priority"`, or `queue_limit` is not a whole number, is
            negative, or is set on a class whose `PutQueue` is not the default.
    """
    check_resource_queue(queue, preempt, ties)
    if queue_limit is not None and not (
        _is_finite_number(queue_limit) and float(queue_limit).is_integer()
    ):
        raise ValueError(f"queue_limit must be a whole number, got {queue_limit!r}")
    check_resource_type(type(self), queue_limit)
    self.preempt = bool(preempt)
    self.preempt_rule = preempt if isinstance(preempt, PreemptRule) else None
    self.queue_order = queue
    self.ties = ties
    # The first priority a request gave, which every later one must compare with
    self._first_priority: Any = _NO_PRIORITY
    # Counts requests, so equal ranks keep their arrival order
    self._sequence = itertools.count()
    self._env = env
    self.put_queue = (
        self.PutQueue(maxlen=queue_limit)
        if queue_limit is not None
        else self.PutQueue()
    )
    self.queue = self.put_queue
    self.get_queue = self.GetQueue()
    self.users: List[DynamicResourceRequest] = []
    # The down state of a breakdown: no unit is granted while it is down
    self.down = False
    self.failures = 0
    self.has_breakdowns = False
    self._down_since: Optional[float] = None
    self._downtime = 0.0
    # The events `when_busy` and `when_idle` made, woken when the resource changes
    # between holding no unit and holding one
    self._busy_waiters: List[Event] = []
    self._idle_waiters: List[Event] = []
    # The registry values `_target` last read and its result, so a grant that
    # finds both values unchanged skips the conversion
    self._target_read: Tuple[Any, Any] = (None, None)
    self._target_value: Union[int, float] = 0
    super().__init__(env, sim_id, resource_id, "resources")
    BoundClass.bind_early(self)
    # The live limit, a registry path; one given here is its value from the start.
    # A class with its own PutQueue sets its own maxlen, so it has no path.
    path = f"{sim_id}.resources.{resource_id}.queue_limit"
    self._limit_val: Optional[Any] = None
    if _default_put_queue(type(self)):
        try:
            self._limit_val = env.registry.get(path)
        except KeyError:
            pass
    else:
        env.registry._forget(path)
    if self._limit_val is not None and queue_limit is not None:
        self._limit_val.track(queue_limit)

    self._capacity = self._target()
    self._register()
```

## desflow.UnitResource

```python
UnitResource(
    env,
    sim_id,
    resource_id,
    units=None,
    choose="longest_idle",
    **kwargs,
)
```

Bases: `DynamicResource`

A resource whose units have names, such as the workers of a team.

A granted request has `unit`, a `ResourceUnit` with the `name` and the `speed` of the unit it holds. A task of the builder or of a blueprint divides its service time by that speed; a process of the low-level API divides it itself, by `request.unit.speed`. The capacity is the number of units on duty.

`request(skill="phone")` waits for a unit with that skill. The queue keeps its order: a free unit takes the first request that it can serve, so a request whose units are all busy does not stop the ones behind it.

Parameters:

| Name          | Type                           | Description                                                                                                                                                                                                                                                                                                                                           | Default          |
| ------------- | ------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------- |
| `env`         | `Environment`                  | The simulation environment.                                                                                                                                                                                                                                                                                                                           | *required*       |
| `sim_id`      | `str`                          | The simulation's id.                                                                                                                                                                                                                                                                                                                                  | *required*       |
| `resource_id` | `str`                          | The resource's name.                                                                                                                                                                                                                                                                                                                                  | *required*       |
| `units`       | `Optional[Mapping[str, Unit]]` | A Unit for each name. None takes them from the registry, where the builder has put them.                                                                                                                                                                                                                                                              | `None`           |
| `choose`      | `str`                          | Which free unit takes the next request: longest_idle, the one that has been free for longest; in_order, the first in the order of units; fastest; least_busy, the one that was at work for the smallest share of its time on duty; or fewest_skills, where a unit without skills counts as the one with the most. Equal units go by the longest idle. | `'longest_idle'` |
| `**kwargs`    | `Any`                          | The arguments of DynamicResource, such as queue and preempt.                                                                                                                                                                                                                                                                                          | `{}`             |

Attributes:

| Name    | Type                      | Description         |
| ------- | ------------------------- | ------------------- |
| `units` | `Dict[str, ResourceUnit]` | Its units, by name. |

Examples:

```python
packers = UnitResource(
    env, "Shop", "packers", units={"ana": Unit(speed=1.2), "ben": Unit()}
)
with packers.request() as request:
    yield request
    yield env.timeout(60 / request.unit.speed)
```

Source code in `src/desflow/resources/units.py`

```python
def __init__(
    self,
    env: Environment,
    sim_id: str,
    resource_id: str,
    units: Optional[Mapping[str, Unit]] = None,
    choose: str = "longest_idle",
    **kwargs: Any,
):
    path = f"{sim_id}.resources.{resource_id}"
    registry = env.registry  # type: ignore[attr-defined]
    if units is not None:
        settings = check_units(units, choose, f"resource '{resource_id}': ")
        registry.register_resource(
            sim_id, resource_id, ResourceConfig(units=settings, choose=choose)
        )
    config = registry.get_config(path)
    self._choose = config.choose
    self._announced = False
    # The unit that takes the next request, for one that is in service when
    # the run starts
    self._next_unit: Optional[str] = None
    self.units: Dict[str, ResourceUnit] = {
        name: ResourceUnit(env, f"{path}.units.{name}", name, idle, unit.skills)
        for idle, (name, unit) in enumerate(config.units.items())
    }
    self._skilled = any(unit.skills is not None for unit in self)
    # The skills that requests have asked for, with None for a request without one
    self._asked: Set[Optional[str]] = set()
    self._freed = len(self.units)
    super().__init__(env, sim_id, resource_id, **kwargs)
    for unit in self.units.values():
        internal_process(env, self._watch_duty(unit))
        if self._stats is not None:
            self._stats.add("units", f"{resource_id}.{unit.name}", unit)
    self._announced = True
```

## desflow.ContainerBase

Bases: `_Notifier`, `Container`

A SimPy `Container` that tells `DynamicContainer` about every change, the class to subclass for a container of your own.

Subclass it as you subclass `simpy.Container`: set `PutQueue` or `GetQueue`, set `put` or `get` to a `BoundClass` of an event class, or override `_do_put(event)` and `_do_get(event)`. Use the subclass with `type=` in `add_container` or `type: !python module.Class` in a blueprint. The constructor is SimPy's, `(env, capacity=inf, init=0)`; a subclass that defines `__init__` passes its arguments on.

A change of the level made by `_do_put` or `_do_get` is reported once to the statistics and to the conditions that read the container, whether the override calls `super()` or not, and whatever it returns. A change of the length of `put_queue` or `get_queue` is reported to the conditions that read `putters.` or `getters.`; a queue class must support `len()` and `remove()`.

Attributes:

| Name        | Type | Description                                |
| ----------- | ---- | ------------------------------------------ |
| `level`     |      | The amount held.                           |
| `put_queue` |      | The waiting puts, SimPy's queue.           |
| `get_queue` |      | The waiting gets, SimPy's queue.           |
| `put`       |      | Makes a DynamicContainerPut; a BoundClass. |
| `get`       |      | Makes a DynamicContainerGet; a BoundClass. |

### Attributes

#### put

```python
put = BoundClass(DynamicContainerPut)
```

#### get

```python
get = BoundClass(DynamicContainerGet)
```

## desflow.DynamicContainer

```python
DynamicContainer(
    env,
    sim_id,
    container_id,
    init=None,
    type=None,
    get_ties=None,
    put_ties=None,
)
```

Bases: `_WrappedHolder`, `Container`

A wrapper for SimPy Container with dynamic capacity updates.

It is also a SimPy `Container`, so `isinstance` holds. It runs none of SimPy's constructor: `put_queue`, `get_queue`, `level` and `capacity` read the wrapped container, and `put` and `get` call it.

Useful for modeling continuous bulk materials (fluids, gases, battery charge) and stock. Unlike a standard `simpy.Container`, the capacity of this container listens to a `SimulationRegistry` path and can be mutated at runtime.

`current_cap` is the capacity, the largest level, as it is for a resource. The level has a registry path of its own, `<sim_id>.containers.<name>.level`: the registry follows every put and get, and a live update to the path sets the level, such as a restock, waking the tasks it lets through.

**Capacity Shrinkage Behavior:** If the capacity is dynamically shrunk below the current `level` of the container, the material is NOT destroyed. The container will temporarily exist in an "overflow" state. All pending and future `put` requests will be strictly blocked until downstream processes `get` enough material to drain the `level` back below the new, smaller capacity.

Attributes:

| Name        | Type          | Description                                           |
| ----------- | ------------- | ----------------------------------------------------- |
| `env`       | `Environment` | The active SimPy simulation environment.              |
| `sim_id`    | `str`         | The parent simulation ID prefix.                      |
| `obj_id`    | `str`         | The specific container name/identifier.               |
| `put_queue` | `list`        | The waiting puts, SimPy's queue.                      |
| `get_queue` | `list`        | The waiting gets, SimPy's queue.                      |
| `PutQueue`  | `list`        | The type of put_queue, that of the wrapped container. |
| `GetQueue`  | `list`        | The type of get_queue, that of the wrapped container. |

Initializes the DynamicContainer and binds its capacity to the registry.

Parameters:

| Name           | Type                  | Description                                                                                                                                                                                                                                                                | Default    |
| -------------- | --------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `env`          | `Environment`         | The SimPy environment (must include Registry interface).                                                                                                                                                                                                                   | *required* |
| `sim_id`       | `str`                 | The parent simulation ID.                                                                                                                                                                                                                                                  | *required* |
| `container_id` | `str`                 | The unique name of this container.                                                                                                                                                                                                                                         | *required* |
| `init`         | `float`               | The amount in the container at simulation start. None, the default, takes the registry's level, which is the level of a ContainerConfig and 0 for a plain CapacityConfig.                                                                                                  | `None`     |
| `type`         | `Type[ContainerBase]` | A subclass of ContainerBase to build the container from, in place of the default; it is built as type(env, init=..., capacity=...). Defaults to None.                                                                                                                      | `None`     |
| `get_ties`     | `str`                 | None, the default, keeps SimPy's queue of waiting gets, first in, first out. fifo or lifo ranks them by the rank each get(rank=...) is made with, lowest first, and serves equal ranks oldest first or latest first. A get with no rank has rank 0. Not allowed with type. | `None`     |
| `put_ties`     | `str`                 | As get_ties, for the waiting puts.                                                                                                                                                                                                                                         | `None`     |

Raises:

| Type         | Description                                                                                                                                                                                            |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ValueError` | If init (or the configured level) is a bool, NaN, infinite, below 0 or above the capacity, type is not a subclass of ContainerBase, or get_ties or put_ties is not fifo or lifo or is given with type. |

Source code in `src/desflow/resources/container.py`

```python
def __init__(
    self,
    env: Environment,
    sim_id: str,
    container_id: str,
    init: Optional[float] = None,
    type: Optional[Type[ContainerBase]] = None,
    get_ties: Optional[str] = None,
    put_ties: Optional[str] = None,
):
    """
    Initializes the DynamicContainer and binds its capacity to the registry.

    Args:
        env (Environment): The SimPy environment (must include Registry interface).
        sim_id (str): The parent simulation ID.
        container_id (str): The unique name of this container.
        init (float, optional): The amount in the container at simulation start.
            None, the default, takes the registry's `level`, which is the
            `level` of a `ContainerConfig` and 0 for a plain `CapacityConfig`.
        type (Type[ContainerBase], optional): A subclass of `ContainerBase` to
            build the container from, in place of the default; it is built as
            `type(env, init=..., capacity=...)`. Defaults to None.
        get_ties (str, optional): None, the default, keeps SimPy's queue of
            waiting gets, first in, first out. `fifo` or `lifo` ranks them by the
            `rank` each `get(rank=...)` is made with, lowest first, and serves
            equal ranks oldest first or latest first. A get with no `rank` has
            rank 0. Not allowed with `type`.
        put_ties (str, optional): As `get_ties`, for the waiting puts.

    Raises:
        ValueError: If `init` (or the configured `level`) is a bool, NaN,
            infinite, below 0 or above the capacity, `type` is not a subclass of
            `ContainerBase`, or `get_ties` or `put_ties` is not `fifo` or `lifo`
            or is given with `type`.
    """
    check_container_type(type)
    check_ties(get_ties, put_ties, type)
    super().__init__(env, sim_id, container_id, "containers")

    self._level_val = env.registry.get(f"{sim_id}.containers.{container_id}.level")
    max_cap = self._max_cap_val.value
    # Prevent initialization out-of-bounds
    initial_capacity = max(0, min(self._current_cap_val.value, max_cap))
    if init is None:
        # The configured level keeps the type it was given
        config = env.registry.get_config(f"{sim_id}.containers.{container_id}")
        init = getattr(config, "level", self._level_val.value)
    start = init
    # A number keeps its type, so a whole level stays an int, as SimPy keeps it
    if isinstance(start, bool):
        raise ValueError(
            f"container '{container_id}' needs a starting level that is a number, "
            f"got {init!r}"
        )
    if not isinstance(start, (int, float)):
        start = float(start)
    if not math.isfinite(start) or start < 0:
        # NaN compares false with everything, so a container at NaN would never
        # grant a put or a get
        raise ValueError(
            f"container '{container_id}' needs a starting level that is a finite "
            f"number of 0 or more, got {init!r}"
        )

    if start > initial_capacity:
        # SimPy's own check, which the capacity of 1 below would not make
        raise ValueError('"init" must be <= "capacity".')
    kind = type or ContainerBase
    self._build_holder(
        lambda capacity: kind(env, init=start, capacity=capacity),
        initial_capacity,
        smallest=1.0,
        on_change=self._level_changed,
        get_ties=get_ties,
        put_ties=put_ties,
    )
    self._level_val.track(self._holder.level)
    internal_process(self.env, self._watch_level())
    self._register()
```

### Attributes

#### level

```python
level
```

float: The current amount of bulk material stored inside the container.

#### capacity

```python
capacity
```

float: The current active maximum capacity of the container. This value reflects the live state from the Registry.

#### putters_waiting

```python
putters_waiting
```

int: Puts waiting for room. A put granted at once is not counted, although SimPy removes it from `put_queue` only after the grant.

#### getters_waiting

```python
getters_waiting
```

int: Gets waiting for an amount. A get granted at once is not counted, although SimPy removes it from `get_queue` only after the grant.

### Methods:

#### put

```python
put(*args, **kwargs)
```

Request to put a specific amount of material into the container.

Parameters:

| Name       | Type  | Description                                                                                | Default |
| ---------- | ----- | ------------------------------------------------------------------------------------------ | ------- |
| `*args`    | `Any` | The amount of material to add. A custom type whose put takes more arguments gets them all. | `()`    |
| `**kwargs` | `Any` | Keyword arguments, passed to the container's put.                                          | `{}`    |

Returns:

| Type    | Description                                                                 |
| ------- | --------------------------------------------------------------------------- |
| `Event` | simpy.events.Event: A SimPy event that triggers when capacity is available. |

Source code in `src/desflow/resources/container.py`

```python
def put(self, *args: Any, **kwargs: Any) -> Event:
    """
    Request to put a specific amount of material into the container.

    Args:
        *args: The amount of material to add. A custom `type` whose `put` takes
            more arguments gets them all.
        **kwargs: Keyword arguments, passed to the container's `put`.

    Returns:
        simpy.events.Event: A SimPy event that triggers when capacity is available.
    """
    return self._holder.put(*args, **kwargs)
```

#### get

```python
get(*args, **kwargs)
```

Request to get a specific amount of material from the container.

Parameters:

| Name       | Type  | Description                                                                                     | Default |
| ---------- | ----- | ----------------------------------------------------------------------------------------------- | ------- |
| `*args`    | `Any` | The amount of material to withdraw. A custom type whose get takes more arguments gets them all. | `()`    |
| `**kwargs` | `Any` | Keyword arguments, passed to the container's get.                                               | `{}`    |

Returns:

| Type           | Description                                                                                            |
| -------------- | ------------------------------------------------------------------------------------------------------ |
| `ContainerGet` | simpy.resources.container.ContainerGet: A SimPy event that triggers when enough material is available. |

Source code in `src/desflow/resources/container.py`

```python
def get(self, *args: Any, **kwargs: Any) -> ContainerGet:
    """
    Request to get a specific amount of material from the container.

    Args:
        *args: The amount of material to withdraw. A custom `type` whose `get`
            takes more arguments gets them all.
        **kwargs: Keyword arguments, passed to the container's `get`.

    Returns:
        simpy.resources.container.ContainerGet: A SimPy event that triggers
            when enough material is available.
    """
    return self._holder.get(*args, **kwargs)
```

## desflow.StoreBase

Bases: `_Notifier`, `Store`

A SimPy `Store` that tells `DynamicStore` about every change, the class to subclass for a store of your own.

Subclass it as you subclass `simpy.Store`: set `PutQueue` or `GetQueue`, set `put` or `get` to a `BoundClass` of an event class, or override `_do_put(event)` and `_do_get(event)`. Use the subclass with `type=` in `add_store` or `type: !python module.Class` in a blueprint. The constructor is SimPy's, `(env, capacity=inf)`; a subclass that defines `__init__` passes its arguments on.

A change of the number of items made by `_do_put` or `_do_get` is reported once to the statistics and to the conditions that read the store, whether the override calls `super()` or not. A change of the length of `put_queue` or `get_queue` is reported to the conditions that read `putters.` or `getters.` (and `count`, `items`); a queue class must support `len()` and `remove()`.

Attributes:

| Name        | Type | Description                                      |
| ----------- | ---- | ------------------------------------------------ |
| `items`     |      | The items held, in the order a get returns them. |
| `put_queue` |      | The waiting puts, SimPy's queue.                 |
| `get_queue` |      | The waiting gets, SimPy's queue.                 |
| `put`       |      | Makes a DynamicStorePut; a BoundClass.           |
| `get`       |      | Makes a DynamicStoreGet; a BoundClass.           |

### Attributes

#### put

```python
put = BoundClass(DynamicStorePut)
```

#### get

```python
get = BoundClass(DynamicStoreGet)
```

## desflow.DynamicStore

```python
DynamicStore(
    env,
    sim_id,
    store_id,
    priority=False,
    items=None,
    type=None,
    get_ties=None,
    put_ties=None,
)
```

Bases: `_WrappedHolder`, `Store`

A wrapper for SimPy FilterStore and PriorityStore with dynamic capacity updates.

It is also a SimPy `Store`, so `isinstance` holds. It runs none of SimPy's constructor: `put_queue`, `get_queue`, `items` and `capacity` read the wrapped store, and `put` and `get` call it.

Useful for modeling buffers, queues, or staging areas that hold discrete, heterogeneous items. By setting `priority=True`, the store will automatically sort incoming items (which must be sortable or wrapped in `simpy.PriorityItem`) so high-priority items are retrieved first.

**Capacity Shrinkage Behavior:** If the capacity is dynamically shrunk below the current number of `items` in the store, the existing items are NOT destroyed. The store will temporarily exist in an "over-capacity" state. All pending and future `put` requests will be blocked until downstream processes `get` enough items to bring the total item count below the new capacity.

Attributes:

| Name        | Type          | Description                                       |
| ----------- | ------------- | ------------------------------------------------- |
| `env`       | `Environment` | The active SimPy simulation environment.          |
| `sim_id`    | `str`         | The parent simulation ID prefix.                  |
| `obj_id`    | `str`         | The specific store name/identifier.               |
| `put_queue` | `list`        | The waiting puts, SimPy's queue.                  |
| `get_queue` | `list`        | The waiting gets, SimPy's queue.                  |
| `PutQueue`  | `list`        | The type of put_queue, that of the wrapped store. |
| `GetQueue`  | `list`        | The type of get_queue, that of the wrapped store. |

Initializes the DynamicStore and binds its capacity to the registry.

Parameters:

| Name       | Type              | Description                                                                                                                                                                                                                                                                | Default    |
| ---------- | ----------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `env`      | `Environment`     | The SimPy environment (must include Registry interface).                                                                                                                                                                                                                   | *required* |
| `sim_id`   | `str`             | The parent simulation ID.                                                                                                                                                                                                                                                  | *required* |
| `store_id` | `str`             | The unique name of this store.                                                                                                                                                                                                                                             | *required* |
| `priority` | `bool`            | If True, uses simpy.PriorityStore instead of simpy.FilterStore, which serves first in, first out as simpy.Store does and also takes a filter. Defaults to False.                                                                                                           | `False`    |
| `items`    | `Iterable`        | The items it holds when the run starts, in the order a get returns them. A priority store takes (priority, item) pairs and holds each as a PriorityItem, lowest priority first. Equal priorities leave in the order SimPy's heap gives them.                               | `None`     |
| `type`     | `Type[StoreBase]` | A subclass of StoreBase to build the store from, in place of the default; it is built as type(env, capacity=...). Defaults to None, the default store.                                                                                                                     | `None`     |
| `get_ties` | `str`             | None, the default, keeps SimPy's queue of waiting gets, first in, first out. fifo or lifo ranks them by the rank each get(rank=...) is made with, lowest first, and serves equal ranks oldest first or latest first. A get with no rank has rank 0. Not allowed with type. | `None`     |
| `put_ties` | `str`             | As get_ties, for the waiting puts.                                                                                                                                                                                                                                         | `None`     |

Raises:

| Type         | Description                                                                                                                                                                                                                                                                                                  |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ValueError` | If there are more items than the capacity, a priority store's item is not a (priority, item) pair, type is not a subclass of StoreBase, type is given with priority, get_ties or put_ties is not fifo or lifo or is given with type, or the starting priorities of a priority store are a number and a list. |

Source code in `src/desflow/resources/store.py`

```python
def __init__(
    self,
    env: Environment,
    sim_id: str,
    store_id: str,
    priority: bool = False,
    items: Optional[Iterable[Any]] = None,
    type: Optional[Type[StoreBase]] = None,
    get_ties: Optional[str] = None,
    put_ties: Optional[str] = None,
):
    """
    Initializes the DynamicStore and binds its capacity to the registry.

    Args:
        env (Environment): The SimPy environment (must include Registry interface).
        sim_id (str): The parent simulation ID.
        store_id (str): The unique name of this store.
        priority (bool): If True, uses `simpy.PriorityStore` instead of
            `simpy.FilterStore`, which serves first in, first out as
            `simpy.Store` does and also takes a filter. Defaults to False.
        items (Iterable, optional): The items it holds when the run starts, in
            the order a get returns them. A priority store takes `(priority,
            item)` pairs and holds each as a `PriorityItem`, lowest priority
            first. Equal priorities leave in the order SimPy's heap gives them.
        type (Type[StoreBase], optional): A subclass of `StoreBase` to build the
            store from, in place of the default; it is built as
            `type(env, capacity=...)`. Defaults to None, the default store.
        get_ties (str, optional): None, the default, keeps SimPy's queue of
            waiting gets, first in, first out. `fifo` or `lifo` ranks them by the
            `rank` each `get(rank=...)` is made with, lowest first, and serves
            equal ranks oldest first or latest first. A get with no `rank` has
            rank 0. Not allowed with `type`.
        put_ties (str, optional): As `get_ties`, for the waiting puts.

    Raises:
        ValueError: If there are more items than the capacity, a priority
            store's item is not a `(priority, item)` pair, `type` is not a
            subclass of `StoreBase`, `type` is given with `priority`, `get_ties`
            or `put_ties` is not `fifo` or `lifo` or is given with `type`, or the
            starting priorities of a priority store are a number and a list.
    """
    check_store_type(type, priority)
    check_ties(get_ties, put_ties, type)
    super().__init__(env, sim_id, store_id, "stores")

    max_cap = _whole(self._max_cap_val.value)
    # Prevent initialization out-of-bounds
    initial_capacity = max(0, min(_whole(self._current_cap_val.value), max_cap))

    # Dynamically select the underlying SimPy storage engine
    self.priority = priority
    # The first priority a priority store ranked, which every later one must
    # compare with
    self._first_priority: Any = _NO_PRIORITY
    kind = type or (_PriorityStore if priority else _Store)
    self._build_holder(
        lambda capacity: kind(env, capacity=capacity),
        initial_capacity,
        smallest=1,
        on_change=self._changed,
        get_ties=get_ties,
        put_ties=put_ties,
    )
    start = list(items or [])
    if len(start) > initial_capacity:
        raise ValueError(
            f"store '{store_id}' holds {initial_capacity} items, so it cannot "
            f"start with {len(start)}"
        )
    for item in start:
        if priority:
            if not (isinstance(item, (tuple, list)) and len(item) == 2):
                raise ValueError(
                    f"a priority store starts with (priority, item) pairs, got "
                    f"{item!r}"
                )
            checked_priority(item[0], f"store '{store_id}' starting item priority")
            self._note_priority(item[0])
            heapq.heappush(self._holder.items, self.wrap(item[1], item[0]))
        else:
            self._holder.items.append(item)
    self._register()
```

### Attributes

#### items

```python
items
```

list: The actual list of distinct item objects currently residing in the store. Assigning a list replaces the items, which `FilterStore` code does with `store.items = [...]`. As in SimPy, a get that is waiting is served at the next put or get, not at the assignment, and the store keeps the list given. A priority store takes a list that is already a heap.

#### capacity

```python
capacity
```

int: The current active maximum slot capacity of the store. This value reflects the live state from the Registry.

#### putters_waiting

```python
putters_waiting
```

int: Puts waiting for room. A put granted at once is not counted, although SimPy removes it from `put_queue` only after the grant.

#### getters_waiting

```python
getters_waiting
```

int: Gets waiting for an item. A get granted at once is not counted, although SimPy removes it from `get_queue` only after the grant.

### Methods:

#### put

```python
put(*args, **kwargs)
```

Request to put a specific distinct item into the store.

Parameters:

| Name       | Type  | Description                                                                                   | Default |
| ---------- | ----- | --------------------------------------------------------------------------------------------- | ------- |
| `*args`    | `Any` | The item to place into the store. A custom type whose put takes more arguments gets them all. | `()`    |
| `**kwargs` | `Any` | Keyword arguments, passed to the store's put.                                                 | `{}`    |

Returns:

| Type    | Description                                                               |
| ------- | ------------------------------------------------------------------------- |
| `Event` | simpy.events.Event: A SimPy event that triggers when a slot is available. |

Source code in `src/desflow/resources/store.py`

```python
def put(self, *args: Any, **kwargs: Any) -> Event:
    """
    Request to put a specific distinct item into the store.

    Args:
        *args: The item to place into the store. A custom `type` whose `put`
            takes more arguments gets them all.
        **kwargs: Keyword arguments, passed to the store's `put`.

    Returns:
        simpy.events.Event: A SimPy event that triggers when a slot is available.
    """
    item = args[0] if args else kwargs.get("item")
    if self.priority and isinstance(item, PriorityItem):
        self._note_priority(item.priority)
    return self._holder.put(*args, **kwargs)
```

#### get

```python
get(*args, **kwargs)
```

Request to get the next available item from the store.

Parameters:

| Name       | Type  | Description                                                                                                                                                                                                                                                                                                                                                            | Default |
| ---------- | ----- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------- |
| `*args`    | `Any` | The filter, if any. A custom type whose get takes more arguments gets them all.                                                                                                                                                                                                                                                                                        | `()`    |
| `**kwargs` | `Any` | Keyword arguments, passed to the store's get. filter, for a store without priority, is a function of an item that returns True for an item this get may take, as SimPy's FilterStore.get takes. The get takes the oldest matching item and waits while none matches; a waiting get that matches nothing does not stop a later one from taking an item that matches it. | `{}`    |

Returns:

| Type       | Description                                                                                                                                            |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `StoreGet` | simpy.resources.store.StoreGet: A SimPy event that yields the requested item object when available. Its cancel() takes a waiting get out of the queue. |

Raises:

| Type         | Description                                                                            |
| ------------ | -------------------------------------------------------------------------------------- |
| `ValueError` | If a priority store is given a filter: SimPy has no store that both ranks and filters. |

Source code in `src/desflow/resources/store.py`

```python
def get(self, *args: Any, **kwargs: Any) -> StoreGet:
    """
    Request to get the next available item from the store.

    Args:
        *args: The filter, if any. A custom `type` whose `get` takes more
            arguments gets them all.
        **kwargs: Keyword arguments, passed to the store's `get`. `filter`, for a
            store without priority, is a function of an item that
            returns True for an item this get may take, as SimPy's
            `FilterStore.get` takes. The get takes the oldest matching item and
            waits while none matches; a waiting get that matches nothing does
            not stop a later one from taking an item that matches it.

    Returns:
        simpy.resources.store.StoreGet: A SimPy event that yields the
            requested item object when available. Its `cancel()` takes a
            waiting get out of the queue.

    Raises:
        ValueError: If a priority store is given a filter: SimPy has no store
            that both ranks and filters.
    """
    # A filter of None is no filter
    if args and args[0] is None:
        args = args[1:]
    if kwargs.get("filter", 0) is None:
        del kwargs["filter"]
    if self.priority and (args or "filter" in kwargs):
        raise ValueError(
            "a priority store takes no filter: SimPy has no store that both "
            "ranks and filters its items"
        )
    return self._holder.get(*args, **kwargs)
```

## desflow.resources.DynamicResourceRequest

```python
DynamicResourceRequest(
    resource, priority=0, preempt=True, skill=None
)
```

Bases: `PriorityRequest`

A request for one unit of a `DynamicResource`, and the event of its grant.

It succeeds when a unit is granted. Used in a `with` block, leaving the block cancels it while it waits and releases the unit once it is granted, as a SimPy `Request` does. It is a SimPy `PriorityRequest`, so `isinstance` holds, and it does not run SimPy's constructor: the resource ranks and queues the request.

Attributes:

| Name          | Type                     | Description                                                                                                                              |
| ------------- | ------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `resource`    | `ResourceBase`           | The resource it asks.                                                                                                                    |
| `priority`    | `float`                  | Its rank under the priority queue order, lowest first.                                                                                   |
| `preempt`     | `bool`                   | Whether it may take a unit from a user of a higher priority value, on a resource built with preempt=True.                                |
| `key`         | `tuple`                  | (priority, time, not preempt), the order SimPy ranks users by.                                                                           |
| `time`        | `float`                  | The simulation time the request was made.                                                                                                |
| `usage_since` | `Optional[float]`        | The simulation time of the grant, or None.                                                                                               |
| `proc`        |                          | The process that made the request, the one an interrupt would reach.                                                                     |
| `preempted`   | `bool`                   | Whether a request of a higher rank took the unit.                                                                                        |
| `freed`       | `bool`                   | Whether a release: {resource, task} of another flow gave the unit back; its holder is not told and does not ask again.                   |
| `attributes`  | `Any`                    | The attributes of the entity that asked, which a holder.attr read of a preemption rule reads; None for a request made in Low-level code. |
| `unit`        | `Optional[ResourceUnit]` | The named unit that was granted, on a resource with units. It stays after the release.                                                   |
| `skill`       | `Optional[str]`          | What the unit that serves it must be able to do, on a resource with units; None for any unit.                                            |

Source code in `src/desflow/resources/resource.py`

```python
def __init__(
    self,
    resource: ResourceBase,
    priority: float = 0,
    preempt: bool = True,
    skill: Optional[str] = None,
):
    if type(priority) is not int:
        check_priority(priority)
    ranks = resource.queue_order == "priority"
    if ranks:
        resource._note_priority(priority)
    if skill is not None:
        resource._check_skill(skill)
        self.skill = skill
    if resource._asked is not None:
        resource._asked.add(skill)
    env = resource.env
    Event.__init__(self, env)
    self.resource = resource
    self.priority = priority
    self.preempt = preempt
    self.time = env.now
    # SimPy's PreemptiveResource ranks users by this key: a lower priority
    # value, then an earlier request, then one that may preempt
    self.key = (priority, self.time, not preempt)
    self.usage_since: Optional[float] = None
    self.proc = env.active_process
    resource._enqueue(self)
    if ranks:
        # Only a request the queue took sets the kind, not one it refused
        resource._first_priority_is(priority)
    if resource._stats is not None and resource._stats.on_change:
        resource._called()
```

### Methods:

#### cancel

```python
cancel()
```

Leaves the queue at once while waiting; does nothing once granted.

A granted unit is given back with `DynamicResource.release(request)`, as in SimPy, where `cancel` never releases a unit either.

Source code in `src/desflow/resources/resource.py`

```python
def cancel(self) -> None:
    """Leaves the queue at once while waiting; does nothing once granted.

    A granted unit is given back with `DynamicResource.release(request)`, as in
    SimPy, where `cancel` never releases a unit either.
    """
    if not self.triggered:
        self.resource._remove(self)
```

## desflow.resources.DynamicRelease

```python
DynamicRelease(resource, request=None)
```

Bases: `Event`

The release of a unit of a `ResourceBase`, as SimPy's `Release` event.

It is triggered when it is made, because a release is served at once. The resource then tries the head of its queue one event later, when this event is processed. A subclass of this class, set as `release = BoundClass(MyRelease)` on a `ResourceBase` subclass, replaces it.

Attributes:

| Name       | Type                               | Description                                                                                                      |
| ---------- | ---------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `resource` | `ResourceBase`                     | The resource it gives a unit back to.                                                                            |
| `request`  | `Optional[DynamicResourceRequest]` | The request it releases. A release made with no request holds the oldest user, or None when nobody holds a unit. |
| `proc`     |                                    | The process that made the release.                                                                               |

Source code in `src/desflow/resources/resource.py`

```python
def __init__(
    self,
    resource: ResourceBase,
    request: Optional[DynamicResourceRequest] = None,
):
    super().__init__(resource.env)
    self.resource = resource
    if request is None and resource.users:
        request = resource.users[0]
    self.request = request
    self.proc = resource.env.active_process

    resource.get_queue.append(self)
    self.callbacks.append(resource._trigger_put)
    resource._trigger_get(None)
    if resource._stats is not None and resource._stats.on_change:
        resource._called()
```

## desflow.resources.ResourceUnit

```python
ResourceUnit(env, path, name, idle, skills=None)
```

A named unit of a resource, as a granted request shows it.

Attributes:

| Name       | Type                               | Description                                                                            |
| ---------- | ---------------------------------- | -------------------------------------------------------------------------------------- |
| `name`     | `str`                              | Its name.                                                                              |
| `user`     | `Optional[DynamicResourceRequest]` | The request that holds it, or None.                                                    |
| `finished` | `int`                              | How many requests have given it back. One that lost it to a preemption does not count. |
| `skills`   | `Optional[Sequence[str]]`          | What it can do, or None for everything.                                                |

Source code in `src/desflow/resources/resource.py`

```python
def __init__(
    self,
    env: Any,
    path: str,
    name: str,
    idle: int,
    skills: Optional[Sequence[str]] = None,
):
    self.name = name
    self.skills = skills
    self.user: Optional[DynamicResourceRequest] = None
    self.finished = 0
    self._speed = env.registry.get(f"{path}.speed")
    self._on_duty = env.registry.get(f"{path}.on_duty")
    # Counts up over the resource, so the smallest has been free for longest
    self._idle = idle
    # The seconds at work, those on duty or at work, and what held since `_noted`
    self._env = env
    self._worked = self._present = 0.0
    self._noted = env.now
    self._was = (False, self.on_duty)
```

### Attributes

#### busy_share

```python
busy_share
```

float: The share of its time on duty that it has been at work, from 0 to 1. Work that it finishes off duty counts as time on duty.

#### on_duty

```python
on_duty
```

bool: Whether it takes work now.

#### speed

```python
speed
```

float: How fast it works now: divide a service time by it.

### Methods:

#### can

```python
can(skill)
```

Whether it can serve a request.

Parameters:

| Name    | Type            | Description                                                         | Default    |
| ------- | --------------- | ------------------------------------------------------------------- | ---------- |
| `skill` | `Optional[str]` | The skill the request asks for, or None for one that asks for none. | *required* |

Returns:

| Name   | Type   | Description                                              |
| ------ | ------ | -------------------------------------------------------- |
| `bool` | `bool` | True when it has the skill, or has no skills of its own. |

Source code in `src/desflow/resources/resource.py`

```python
def can(self, skill: Optional[str]) -> bool:
    """Whether it can serve a request.

    Args:
        skill: The skill the request asks for, or None for one that asks for none.

    Returns:
        bool: True when it has the skill, or has no `skills` of its own.
    """
    return skill is None or self.skills is None or skill in self.skills
```

## desflow.resources.PreemptRule

```python
PreemptRule(when=None, victim=None)
```

How a resource chooses the user a request preempts, and when it may.

Each argument is a function of the new request and a holder, both `DynamicResourceRequest`s. The resource gives the functions the request that found no free unit, and the holders that use a unit.

Parameters:

| Name     | Type                                  | Description                                                                                                                                                                                         | Default |
| -------- | ------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------- |
| `when`   | `Optional[Callable[[Any, Any], Any]]` | Returns whether request takes the unit of holder. None is SimPy's rule: the holder's key sorts after the request's.                                                                                 | `None`  |
| `victim` | `Optional[Callable[[Any, Any], Any]]` | Returns a value for each holder, and the holder with the highest value is the one when is asked about; among equal values the holder granted first. None ranks holders by their key, as SimPy does. | `None`  |

Source code in `src/desflow/resources/resource.py`

```python
def __init__(
    self,
    when: Optional[Callable[[Any, Any], Any]] = None,
    victim: Optional[Callable[[Any, Any], Any]] = None,
) -> None:
    self.when = when
    self.victim = victim
```

## desflow.resources.QueueFull

Bases: `RuntimeError`

A request was refused because its resource's waiting line is full.

It is a `RuntimeError` with SimPy's message, as `SortedQueue(maxlen)` raises.

## desflow.resources.DynamicContainerPut

```python
DynamicContainerPut(resource, *args, rank=None, **kwargs)
```

Bases: `_Ranked`, `_CancelReports`, `ContainerPut`

The put event of `ContainerBase`: SimPy's `ContainerPut`, whose `cancel()` also reports the change of the queue length. Its `rank` keyword ranks it in a queue that `DynamicContainer` was built to rank. Subclass it and set `put = BoundClass(MyPut)`.

Source code in `src/desflow/resources/base.py`

```python
def __init__(self, resource: Any, *args: Any, rank: Any = None, **kwargs: Any):
    if rank is not None:
        # NaN compares false with every rank, so one would break the order
        self.rank = checked_priority(rank, "rank")
    super().__init__(resource, *args, **kwargs)  # type: ignore[call-arg]
```

## desflow.resources.DynamicContainerGet

```python
DynamicContainerGet(resource, *args, rank=None, **kwargs)
```

Bases: `_Ranked`, `_CancelReports`, `ContainerGet`

The get event of `ContainerBase`: SimPy's `ContainerGet`, whose `cancel()` also reports the change of the queue length. Its `rank` keyword ranks it in a queue that `DynamicContainer` was built to rank. Subclass it and set `get = BoundClass(MyGet)`.

Source code in `src/desflow/resources/base.py`

```python
def __init__(self, resource: Any, *args: Any, rank: Any = None, **kwargs: Any):
    if rank is not None:
        # NaN compares false with every rank, so one would break the order
        self.rank = checked_priority(rank, "rank")
    super().__init__(resource, *args, **kwargs)  # type: ignore[call-arg]
```

## desflow.resources.DynamicStorePut

```python
DynamicStorePut(resource, *args, rank=None, **kwargs)
```

Bases: `_Ranked`, `_CancelReports`, `StorePut`

The put event of `StoreBase`: SimPy's `StorePut`, whose `cancel()` also reports the change of the queue length. Its `rank` keyword ranks it in a queue that `DynamicStore` was built to rank. Subclass it and set `put = BoundClass(MyPut)`.

Source code in `src/desflow/resources/base.py`

```python
def __init__(self, resource: Any, *args: Any, rank: Any = None, **kwargs: Any):
    if rank is not None:
        # NaN compares false with every rank, so one would break the order
        self.rank = checked_priority(rank, "rank")
    super().__init__(resource, *args, **kwargs)  # type: ignore[call-arg]
```

## desflow.resources.DynamicStoreGet

```python
DynamicStoreGet(resource, *args, rank=None, **kwargs)
```

Bases: `_Ranked`, `_CancelReports`, `StoreGet`

The get event of `StoreBase`: SimPy's `StoreGet`, whose `cancel()` also reports the change of the queue length. Its `rank` keyword ranks it in a queue that `DynamicStore` was built to rank. Subclass it and set `get = BoundClass(MyGet)`.

Source code in `src/desflow/resources/base.py`

```python
def __init__(self, resource: Any, *args: Any, rank: Any = None, **kwargs: Any):
    if rank is not None:
        # NaN compares false with every rank, so one would break the order
        self.rank = checked_priority(rank, "rank")
    super().__init__(resource, *args, **kwargs)  # type: ignore[call-arg]
```

## desflow.resources.DynamicFilterStoreGet

```python
DynamicFilterStoreGet(resource, *args, rank=None, **kwargs)
```

Bases: `_Ranked`, `_CancelReports`, `FilterStoreGet`

The get event of a filtered store: SimPy's `FilterStoreGet`, whose `cancel()` also reports the change of the queue length. It takes a `rank` keyword, as `DynamicStoreGet` does.

Source code in `src/desflow/resources/base.py`

```python
def __init__(self, resource: Any, *args: Any, rank: Any = None, **kwargs: Any):
    if rank is not None:
        # NaN compares false with every rank, so one would break the order
        self.rank = checked_priority(rank, "rank")
    super().__init__(resource, *args, **kwargs)  # type: ignore[call-arg]
```
