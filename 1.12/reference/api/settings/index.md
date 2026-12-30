# Setting Classes

The settings of a task, a signal, a scenario and a run, as classes. [Python API](https://jaehyeon.me/desflow/latest/reference/api/index.md) lists every name.

A class has the names of the YAML keys, and refuses a name that it does not know or a value of the wrong type. `next: {weights: {ship: 9, pack: 1}}` in YAML is `next=Next(weights={"ship": 9, "pack": 1})` in Python. The key `from` is a word of Python itself, so it is `from_` in `Fire` and `Decide`.

## Next Task

### desflow.Next

Bases: `Setting`

The task that follows, chosen by rules in order or by weights.

Attributes:

| Name      | Type                                          | Description                                                                              |
| --------- | --------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `when`    | `Optional[List[Rule]]`                        | The rules. The first whose condition holds decides.                                      |
| `default` | `Optional[str]`                               | The task when no rule holds.                                                             |
| `weights` | `Optional[Dict[str, Union[int, float, str]]]` | A weight for each task, in place of when and default. Each is a number or an expression. |

### desflow.Rule

Bases: `Setting`

One rule of a `Next`: a condition and the task it leads to.

Attributes:

| Name        | Type  | Description                       |
| ----------- | ----- | --------------------------------- |
| `condition` | `str` | The expression.                   |
| `task`      | `str` | The task that runs when it holds. |

## Waiting

### desflow.Wait

Bases: `Setting`

What a task waits for, or opens to wait for later. It has one kind of event.

Attributes:

| Name         | Type                              | Description                                               |
| ------------ | --------------------------------- | --------------------------------------------------------- |
| `task`       | `Optional[str]`                   | A task that runs for the same entity.                     |
| `args`       | `Optional[Dict[str, Any]]`        | What that task's flow reads as arg.<name>.                |
| `share_args` | `Optional[bool]`                  | True gives it the arguments of this flow.                 |
| `timeout`    | `Place`                           | A time to wait, or an After.                              |
| `signal`     | `Optional[Named]`                 | A signal.                                                 |
| `condition`  | `Optional[str]`                   | An expression that must hold.                             |
| `request`    | `Optional[Union[Named, Request]]` | A unit of a resource: its name, or a Request.             |
| `get`        | `Any`                             | What to take from a store or a container.                 |
| `put`        | `Any`                             | What to add to a store or a container.                    |
| `running`    | `Optional[Running]`               | The running instances of a task.                          |
| `handle`     | `Optional[str]`                   | An event that the flow opened.                            |
| `index`      | `Optional[Union[int, str]]`       | One element of an opened group, with handle.              |
| `suspend`    | `Optional[bool]`                  | True waits until a Resume names the task.                 |
| `any`        | `Optional[Dict[str, Wait]]`       | Named waits, of which one must be done.                   |
| `all`        | `Optional[Dict[str, Wait]]`       | Named waits, which must all be done.                      |
| `at_least`   | `Optional[int]`                   | How many of the waits in of must be done.                 |
| `when`       | `Optional[str]`                   | An expression on the waits in of that must hold.          |
| `of`         | `Optional[Dict[str, Wait]]`       | The named waits of at_least or when.                      |
| `each`       | `Place`                           | A number or a list. branch is made once for each element. |
| `branch`     | `Optional[Wait]`                  | The wait made for each element.                           |
| `group`      | `Optional[Union[str, Group]]`     | all, any or a Group, with each.                           |

### desflow.After

Bases: `Setting`

A timeout that ends with a value.

Attributes:

| Name    | Type    | Description               |
| ------- | ------- | ------------------------- |
| `after` | `Place` | The time to wait.         |
| `value` | `Any`   | What the waiter receives. |

### desflow.Running

Bases: `Setting`

The running instances of a task.

Attributes:

| Name         | Type            | Description                                       |
| ------------ | --------------- | ------------------------------------------------- |
| `task`       | `str`           | The task.                                         |
| `where`      | `Optional[str]` | An expression that picks some of the instances.   |
| `whole_flow` | `bool`          | True waits for the end of the whole flow of each. |

### desflow.Group

Bases: `Setting`

When a wait with `each` is done.

Attributes:

| Name       | Type                        | Description                                         |
| ---------- | --------------------------- | --------------------------------------------------- |
| `at_least` | `Optional[Union[int, str]]` | How many of its events must be done.                |
| `when`     | `Optional[str]`             | An expression that must hold, in place of at_least. |

### desflow.Request

Bases: `Setting`

A request for a unit of a resource, with its own priority.

Attributes:

| Name       | Type                               | Description                                                |
| ---------- | ---------------------------------- | ---------------------------------------------------------- |
| `resource` | `Named`                            | The resource.                                              |
| `priority` | `Optional[Union[int, float, str]]` | A number or an expression. The lowest is served first.     |
| `preempt`  | `Optional[Union[bool, str]]`       | Whether it may take a unit from a task of a higher number. |
| `patience` | `Place`                            | The longest wait for the unit, for a task's seize only.    |

### desflow.Member

Bases: `Setting`

One member of a family of resources, stores, containers or signals.

Attributes:

| Name     | Type                    | Description                                                                                      |
| -------- | ----------------------- | ------------------------------------------------------------------------------------------------ |
| `of`     | `Union[str, List[str]]` | The family's name, or a list of declared names that key picks from.                              |
| `key`    | `Any`                   | The member's key: a constant or an expression.                                                   |
| `lowest` | `Optional[str]`         | An expression read for each member, in place of key. The member with the lowest result is taken. |

### desflow.Listen

Bases: `Setting`

Actions that run when an event happens, while the task goes on.

Attributes:

| Name     | Type                        | Description                                        |
| -------- | --------------------------- | -------------------------------------------------- |
| `signal` | `Optional[Named]`           | The signal to listen to.                           |
| `handle` | `Optional[str]`             | An event that the flow opened, in place of signal. |
| `index`  | `Optional[Union[int, str]]` | One element of an opened group, with handle.       |
| `on`     | `List[On]`                  | The actions.                                       |

### desflow.Cancel

Bases: `Setting`

The opened event that a task cancels.

Attributes:

| Name     | Type                        | Description                     |
| -------- | --------------------------- | ------------------------------- |
| `handle` | `str`                       | The name it was opened under.   |
| `index`  | `Optional[Union[int, str]]` | One element of an opened group. |

## Units and Queues

### desflow.Release

Bases: `Setting`

The unit that a task gives back.

Attributes:

| Name       | Type                        | Description                                             |
| ---------- | --------------------------- | ------------------------------------------------------- |
| `resource` | `Optional[Named]`           | The resource.                                           |
| `task`     | `Optional[str]`             | With resource, the task whose instances hold the units. |
| `where`    | `Optional[str]`             | An expression that picks some of those instances.       |
| `handle`   | `Optional[str]`             | The name of an opened request, in place of resource.    |
| `index`    | `Optional[Union[int, str]]` | One element of an opened group, with handle.            |

### desflow.QueueOrder

Bases: `Setting`

The order of a queue.

Attributes:

| Name   | Type            | Description                                |
| ------ | --------------- | ------------------------------------------ |
| `rank` | `str`           | An expression. The lowest is served first. |
| `ties` | `Optional[str]` | fifo or lifo, the order of equal ranks.    |

### desflow.PreemptRule

Bases: `Setting`

When a request takes a unit from the task that holds it.

Attributes:

| Name     | Type            | Description                                                       |
| -------- | --------------- | ----------------------------------------------------------------- |
| `when`   | `Optional[str]` | An expression on request and holder.                              |
| `victim` | `Optional[str]` | An expression. The holder with the highest result loses its unit. |

### desflow.Batch

Bases: `Setting`

Entities that one unit serves together.

Attributes:

| Name         | Type            | Description                                            |
| ------------ | --------------- | ------------------------------------------------------ |
| `size`       | `Place`         | How many close the batch.                              |
| `timeout`    | `Place`         | The longest that the first one waits.                  |
| `close_when` | `Optional[str]` | An expression that closes the batch early.             |
| `started`    | `Optional[str]` | close or service, when the started event is published. |
| `name`       | `Optional[str]` | A name that tasks give to share one batch.             |

## Actions

### desflow.On

Bases: `Setting`

One action that runs when a task or a signal is done.

Attributes:

| Name         | Type                              | Description                                                  |
| ------------ | --------------------------------- | ------------------------------------------------------------ |
| `fire`       | `Optional[Fire]`                  | A signal to fire.                                            |
| `spawn`      | `Optional[Spawn]`                 | Entities to start.                                           |
| `interrupt`  | `Optional[Interrupt]`             | Instances to interrupt.                                      |
| `resume`     | `Optional[Resume]`                | Suspended instances to wake.                                 |
| `activate`   | `Optional[Union[str, List[str]]]` | An arrival, or a list of them, to turn on.                   |
| `deactivate` | `Optional[Union[str, List[str]]]` | An arrival, or a list of them, to turn off.                  |
| `path`       | `Optional[str]`                   | A registry path to set, with value.                          |
| `value`      | `Any`                             | The value to set.                                            |
| `when`       | `Optional[str]`                   | An expression. The action is left out when it does not hold. |

### desflow.Fire

Bases: `Setting`

A signal to fire.

Attributes:

| Name       | Type            | Description                                                    |
| ---------- | --------------- | -------------------------------------------------------------- |
| `signal`   | `Named`         | The signal.                                                    |
| `value`    | `Any`           | What its waiters receive.                                      |
| `from_`    | `Optional[str]` | The signal or task whose outcome it copies, in place of value. |
| `urgent`   | `bool`          | True fires it before the other events of its time.             |
| `after`    | `Place`         | The time from now to the firing.                               |
| `priority` | `Optional[int]` | Its order among the events of its time, the lowest first.      |
| `fail`     | `bool`          | True fails the signal, with value as the reason.               |
| `defused`  | `bool`          | True lets the run go on when nothing handles the failure.      |

### desflow.Spawn

Bases: `Setting`

New entities to start.

Attributes:

| Name              | Type                       | Description                                         |
| ----------------- | -------------------------- | --------------------------------------------------- |
| `task`            | `str`                      | The task each begins at.                            |
| `after`           | `Place`                    | The time from now to their start.                   |
| `count`           | `Place`                    | How many. One by default.                           |
| `copy_attributes` | `bool`                     | True gives each a copy of this entity's attributes. |
| `args`            | `Optional[Dict[str, Any]]` | What each one's flow reads as arg.<name>.           |

### desflow.Interrupt

Bases: `Setting`

What to interrupt.

Attributes:

| Name     | Type                        | Description                                         |
| -------- | --------------------------- | --------------------------------------------------- |
| `task`   | `Optional[str]`             | The task whose running instances are interrupted.   |
| `where`  | `Optional[str]`             | An expression that picks some of the instances.     |
| `cause`  | `Any`                       | What the interrupted task reads as cause.           |
| `handle` | `Optional[str]`             | The name of an opened child flow, in place of task. |
| `index`  | `Optional[Union[int, str]]` | One element of an opened group, with handle.        |

### desflow.Resume

Bases: `Setting`

The suspended instances to wake.

Attributes:

| Name    | Type            | Description                               |
| ------- | --------------- | ----------------------------------------- |
| `task`  | `str`           | Their task.                               |
| `where` | `Optional[str]` | An expression that picks some of them.    |
| `value` | `Any`           | What each one's wait receives.            |
| `limit` | `Place`         | The most to wake. All of them by default. |

## Decisions

### desflow.Decide

Bases: `Setting`

A decision that a task asks a source for.

Attributes:

| Name      | Type                       | Description                                 |
| --------- | -------------------------- | ------------------------------------------- |
| `from_`   | `str`                      | The source, added with add_decision.        |
| `into`    | `str`                      | The entity attribute that takes the answer. |
| `send`    | `Optional[Dict[str, Any]]` | The values that the source decides on.      |
| `timeout` | `Place`                    | The longest wait for the answer.            |
| `default` | `Any`                      | The answer when none comes.                 |

## Runs and Scenarios

### desflow.Step

Bases: `Setting`

What happens at one time of a scenario.

A step sets a registry `path` to a `value`, publishes a `record`, interrupts a task, turns arrivals on or off, or does more than one of these.

Attributes:

| Name         | Type                                            | Description                                                                                                          |
| ------------ | ----------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `at`         | `Optional[Union[float, str]]`                   | Seconds, or a duration such as "10 min", from the start of the run. A step has either this or daily.                 |
| `path`       | `Optional[str]`                                 | A registry path to set, with value.                                                                                  |
| `value`      | `Any`                                           | The value to set.                                                                                                    |
| `record`     | `Optional[Mapping[str, Any]]`                   | A ground-truth record to publish.                                                                                    |
| `interrupt`  | `Optional[Union[Interrupt, Mapping[str, Any]]]` | An Interrupt of the running instances of a task.                                                                     |
| `activate`   | `Optional[Union[str, List[str]]]`               | An arrival, or a list of them, to turn on.                                                                           |
| `deactivate` | `Optional[Union[str, List[str]]]`               | An arrival, or a list of them, to turn off.                                                                          |
| `key`        | `Optional[str]`                                 | The one key of the mapping variable at path to set, or to remove when value is None.                                 |
| `daily`      | `Optional[str]`                                 | A time of day such as "17:00", at which the step applies each day.                                                   |
| `days`       | `Optional[Union[str, List[str]]]`               | The days of a daily step: a day from mon to sun, a range such as "mon-fri", or a list of them. Every day by default. |

#### Methods:

##### as_mapping

```python
as_mapping()
```

The step with the names that were given, a `path` always with its `value`.

Source code in `src/desflow/models/scenario.py`

```python
def as_mapping(self) -> Dict[str, Any]:
    """The step with the names that were given, a `path` always with its `value`."""
    found = super().as_mapping()
    return {**found, "value": self.value} if self.path is not None else found
```

### desflow.Stop

Bases: `Setting`

What ends a run before `until`.

Attributes:

| Name        | Type              | Description                         |
| ----------- | ----------------- | ----------------------------------- |
| `signal`    | `Optional[Named]` | A signal, at its next firing.       |
| `condition` | `Optional[str]`   | An expression, when it first holds. |

### desflow.Drain

Bases: `Setting`

How a run ends once its arrivals have stopped.

Attributes:

| Name    | Type    | Description                         |
| ------- | ------- | ----------------------------------- |
| `limit` | `Place` | The longest it goes on after until. |

### desflow.Segment

Bases: `Setting`

One part of a run, after which a reading of the run is published.

Attributes:

| Name    | Type                         | Description                                                                                |
| ------- | ---------------------------- | ------------------------------------------------------------------------------------------ |
| `until` | `Place`                      | The time at which it ends.                                                                 |
| `stop`  | `Optional[Union[str, Stop]]` | What ends it, in place of until.                                                           |
| `look`  | `Optional[str]`              | A task whose new entity runs at the end of the part, before the other events of that time. |
| `sync`  | `Optional[bool]`             | True sets the clock to the wall clock as the part starts.                                  |

### desflow.StartEntity

Bases: `StartPlace`

An entity that is in the model when the run starts.

Attributes:

| Name         | Type                       | Description               |
| ------------ | -------------------------- | ------------------------- |
| `key`        | `Union[int, str]`          | Its key.                  |
| `arrival`    | `Optional[str]`            | The arrival it came from. |
| `attributes` | `Optional[Dict[str, Any]]` | What it carries.          |

### desflow.StartPlace

Bases: `Setting`

Where a flow is when the run starts.

Attributes:

| Name         | Type                                                                        | Description                                                                                  |
| ------------ | --------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| `task`       | `str`                                                                       | The task it is at.                                                                           |
| `waiting`    | `Place`                                                                     | How long it has waited there.                                                                |
| `in_service` | `Place`                                                                     | How long its service has gone on.                                                            |
| `unit`       | `Optional[str]`                                                             | The named unit that serves it.                                                               |
| `args`       | `Optional[Dict[str, Any]]`                                                  | What it reads as arg.<name>.                                                                 |
| `branches`   | `Optional[Dict[str, Union[str, StartPlace, List[Union[str, StartPlace]]]]]` | The place of each child flow that the task waits for: done, a StartPlace, or a list of them. |
