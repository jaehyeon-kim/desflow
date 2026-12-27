# YAML Keys

Every key a blueprint file takes, generated from the JSON Schema that ships with desflow. [YAML Blueprints](https://jaehyeon.me/desflow/latest/user-guide/writing-a-model/blueprints/index.md) explains how a file is read. [Set Up Your Editor](https://jaehyeon.me/desflow/latest/how-to/tools/set-up-your-editor/index.md) shows how to have your editor complete and check these keys as you type.

Each section below is a top-level key. A table lists the keys that an entry of it takes, and a section follows for each entry nested in it. Where a value is a number, a whole number, `true` or `false`, or one of a fixed set of names, a `${VAR}` or `${VAR:-default}` reference is also accepted, and a number can also be written in quotes, such as `'1000'`. A duration such as `5 min` is accepted where the type says Duration.

A key typed `Value` takes a constant or a generator, and `Generator` is the generator part of a type: a mapping with a `gen` key that names its kind, such as `{gen: integer, bounds: [1, 6]}`. [What a Generator Is](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is) explains both.

## simulation

Type: mapping. Required.

The `simulation` section: the arguments of `SimulationContext`.

`logical_start_time` and `go_live_at` take `now`, a signed duration from now such as `-1d` or `-10m`, an ISO datetime, or a `!python` datetime. Both read the same `now`, the moment the file is validated, so `-10m` and `now` are exactly ten minutes apart. `now` and a time without an offset are read in `timezone`, an IANA name, UTC by default.

`strict` makes a step raise `RuntimeError` when the run is more than `factor` seconds behind the wall clock, as SimPy's real-time environment does. Left unset it is true for a paced run or one with `go_live_at`, and false at `factor: 0` with no `go_live_at`. At `factor: 0`, `strict: true` raises once the wall clock has moved, as SimPy's does. `environment` is a subclass of `DynamicRealtimeEnvironment` the run is built on. `log_level` sets how much desflow logs: the level of the `desflow` logger, set when the context is built. `desflow run --log-level` overrides it, and the other commands log at WARNING whatever it says.

| Key                  | Type                                      | Default  |
| -------------------- | ----------------------------------------- | -------- |
| `sim_id`             | text                                      | required |
| `factor`             | number                                    | `1.0`    |
| `random_seed`        | integer                                   | none     |
| `timezone`           | text                                      | none     |
| `logical_start_time` | Time                                      | none     |
| `go_live_at`         | Time                                      | none     |
| `warmup`             | integer or number or Duration             | none     |
| `initial_time`       | integer or number or Duration             | `0.0`    |
| `lag_interval`       | number or Duration                        | none     |
| `strict`             | boolean                                   | none     |
| `environment`        | !python reference                         | none     |
| `log_level`          | `debug` or `info` or `warning` or `error` | none     |

## resources

Type: mapping of names to [Resource](#resources). Optional.

A `resources` entry: its capacity, the order its queue is served in, whether a request of a lower priority value preempts a user, how many requests may wait, the class it is built from, and how it breaks down.

`current_cap` defaults to 1 and `max_cap` to `current_cap`, so `{}` is a resource of one unit. `.inf` makes a resource with no limit. `type` is a `!python` subclass of `ResourceBase`. `queue` is `fifo`, `lifo`, `priority`, or a `{rank, ties}` rule that ranks each request by an expression; `preempt` is true or false, or a `{when, victim}` rule, and needs `queue: priority` or a rank. `queue_limit` is also the registry path `<sim_id>.resources.<name>.queue_limit`, so a scenario, an `on:` entry or an ingress message can change it: the new limit applies from the next request and removes nobody who waits, and `null` is no limit.

`family: true` makes the entry a family: one resource for each key, made from this entry. `members` is a count place read once when the run is built, for the keys 0 to n - 1; without it the family starts empty. A task names a member with `{of: <family>, key: <expression>}`, and a member is made at its first use. In a family, `current_cap` and `max_cap` may be expression text, read once when a member is made.

`units` gives each unit a name, such as the workers of a team, in place of `current_cap` and `max_cap`: the capacity is the number of units on duty. `choose` says which free unit takes the next request: `longest_idle` (the default) or `in_order`, the first as written. Expressions read the unit that serves the task as `unit.name` and `unit.speed`.

| Key           | Type                                      | Default  |
| ------------- | ----------------------------------------- | -------- |
| `current_cap` | integer or number or text                 | none     |
| `max_cap`     | integer or number or text                 | none     |
| `units`       | mapping of names to [UnitSpec](#unitspec) | none     |
| `choose`      | `longest_idle` or `in_order`              | none     |
| `queue`       | text or [QueueRule](#queuerule)           | `"fifo"` |
| `preempt`     | boolean or [PreemptRule](#preemptrule)    | `false`  |
| `queue_limit` | integer                                   | none     |
| `type`        | !python reference                         | none     |
| `breakdown`   | [Breakdown](#breakdown)                   | none     |
| `family`      | boolean                                   | `false`  |
| `members`     | Generator or integer or text              | none     |

### UnitSpec

One entry of a resource's `units`: how fast the unit works, and whether it takes work.

`speed` divides the service time of the task that the unit serves, and is above 0. A unit with `on_duty: false` takes no work until a scenario step, an `on:` entry or an ingress message sets it to true.

| Key       | Type    | Default |
| --------- | ------- | ------- |
| `speed`   | number  | `1.0`   |
| `on_duty` | boolean | `true`  |

### QueueRule

A `queue` of a resource, or a `get_queue` or `put_queue` of a store or container, written as a rank: `rank` is an expression read once as each request, get or put is made, in the scope of the task that makes it, and the lowest rank is served first. `ties` orders equal ranks: `fifo` (the default) serves the oldest first and `lifo` the latest first. On a resource, `ties` orders the queue only: it changes neither a request's key nor who preempts.

| Key    | Type             | Default  |
| ------ | ---------------- | -------- |
| `rank` | text             | required |
| `ties` | `fifo` or `lifo` | `"fifo"` |

### PreemptRule

A `preempt` of a resource written as a rule. `when` is tested when a request finds no free unit, and the request takes the unit if it holds. `victim` gives each holder a value, and the holder with the highest value is the one `when` is tested on, the first granted among equals. Both read `request.rank`, `request.time`, `request.preempt` and `request.key`, and `holder.rank`, `holder.time`, `holder.preempt`, `holder.key`, `holder.since` and `holder.attr.<name>`, and the run's own names, `t`, `users.`, `queue.`, `level.` and `registry[...]`. With neither, the rule is SimPy's: the holder whose key sorts last is taken when it sorts after the request's.

| Key      | Type | Default |
| -------- | ---- | ------- |
| `when`   | text | none    |
| `victim` | text | none    |

### Breakdown

A resource's `breakdown`: the time to each failure, the repair time, whether the tasks being served are interrupted or finish, and which time the time to failure counts. `clock: calendar` (the default) counts it from the start or the last repair, busy or idle. `clock: busy` counts it only while the resource holds at least one unit; a time to failure of 0 then fails at the grant.

| Key               | Type                      | Default       |
| ----------------- | ------------------------- | ------------- |
| `time_to_failure` | [Distribution](#services) | required      |
| `repair`          | [Distribution](#services) | required      |
| `work`            | `interrupt` or `finish`   | `"interrupt"` |
| `clock`           | `calendar` or `busy`      | `"calendar"`  |

## containers

Type: mapping of names to [Container](#containers). Optional.

A `containers` entry: its capacity, the largest level, its starting level and the class it is built from.

`current_cap` defaults to `max_cap`, and with neither the container has no limit; `.inf` is no limit too. `max_cap` defaults to `current_cap`. `type` is a `!python` subclass of `ContainerBase`. `get_queue` and `put_queue` rank the waiting gets and puts by an expression, as a resource's `queue` ranks its requests; they are not allowed with `type`. With `family: true` the entry is a family of containers, as for a resource, and `current_cap`, `max_cap` and `level` may be expression text.

| Key           | Type                         | Default |
| ------------- | ---------------------------- | ------- |
| `current_cap` | integer or number or text    | none    |
| `max_cap`     | integer or number or text    | none    |
| `level`       | integer or number or text    | `0`     |
| `type`        | !python reference            | none    |
| `get_queue`   | [QueueRule](#queuerule)      | none    |
| `put_queue`   | [QueueRule](#queuerule)      | none    |
| `family`      | boolean                      | `false` |
| `members`     | Generator or integer or text | none    |

## stores

Type: mapping of names to [Store](#stores). Optional.

A `stores` entry: how many items it holds, whether it serves by priority, the items it holds when the run starts, and the class it is built from.

`current_cap` defaults to `max_cap`, and with neither the store has no limit; `.inf` is no limit too. `max_cap` defaults to `current_cap`. A capacity is a whole number or `.inf`. `items` are returned in the order given; a priority store's items are `[priority, item]` pairs. `type` is a `!python` subclass of `StoreBase`, which sets its own order, so it cannot be given with `priority`. An item is a constant or a `{gen: ...}` generator, drawn once when the run starts. `get_queue` and `put_queue` rank the waiting gets and puts by an expression, as a resource's `queue` ranks its requests; `priority` still ranks the items. They are not allowed with `type`. With `family: true` the entry is a family of stores, as for a resource, each member made with the `items` given.

| Key           | Type                         | Default |
| ------------- | ---------------------------- | ------- |
| `current_cap` | integer or number or text    | none    |
| `max_cap`     | integer or number or text    | none    |
| `priority`    | boolean                      | `false` |
| `items`       | list of Value                |         |
| `type`        | !python reference            | none    |
| `get_queue`   | [QueueRule](#queuerule)      | none    |
| `put_queue`   | [QueueRule](#queuerule)      | none    |
| `family`      | boolean                      | `false` |
| `members`     | Generator or integer or text | none    |

## services

Type: mapping of names to [Distribution](#services). Optional.

A `services` entry: a distribution family and its parameters.

Time-valued parameters (`mean`, `std`, `low`, `mode`, `high`, `scale`, `value`, and an `empirical`'s `values` and `edges`) take seconds or a duration such as `5 min`; `rate` is a number per second. An `exponential` takes `mean`, the average gap, in place of `rate`, and its registry path is still `rate`, 1 / `mean`.

| Key       | Type                                  | Default  |
| --------- | ------------------------------------- | -------- |
| `dist`    | text                                  | required |
| `rate`    | integer or number                     | none     |
| `mean`    | integer or number or Duration         | none     |
| `std`     | integer or number or Duration         | none     |
| `low`     | integer or number or Duration         | none     |
| `value`   | integer or number or Duration         | none     |
| `high`    | integer or number or Duration         | none     |
| `mode`    | integer or number or Duration         | none     |
| `shape`   | integer or number                     | none     |
| `scale`   | integer or number or Duration         | none     |
| `values`  | list of integer or number or Duration | none     |
| `weights` | list of number                        | none     |
| `edges`   | list of number or Duration            | none     |
| `counts`  | list of number                        | none     |
| `p`       | integer or number                     | none     |

## arrivals

Type: mapping of names to [Arrival](#arrivals). Optional.

An `arrivals` entry: a distribution, or a `replay` of recorded rows, the task it spawns, and the attributes each entity it starts carries.

File order is creation order: arrivals are made in the order they are written, then the `processes`. Events due at one time run in the order they were scheduled, so this order decides only ties between first due times.

An `attributes` value is a constant or a `{gen: ...}` generator, drawn once for each entity when it starts, in the order the entities are made. A mapping with a `gen` key is a generator; `{gen: literal, value: ...}` keeps a mapping as data.

The entities come from exactly one of `dist`, `replay`, `stream` or `gap`. A `replay` with `on_end: switch` is written beside the `dist` or the `stream` that follows its last row. `gap` is a number of seconds, a duration such as `5 min`, an expression or a generator, read at the start of each gap, so a gap may read `registry[...]`, `level.<name>` and `t`. `first_at` is the simulation time of the first arrival, which waits for it in place of a gap; the gaps after it follow. A time already past arrives at once. `max_events` is how many times the arrival starts its task, in all: the arrival stops after the last, and its last start draws no further gap. A start whose key belongs to an entity of the arrival that is still running is skipped with a warning and counts as one.

`group` is how many entities one arrival starts, a count place read once at each arrival, after the gap: 0 or less starts nobody and the next gap still runs, and a dropped or empty arrival uses no key number. `initial` creates that many entities when the run is built, after the arrival's source starts and in file order, with the arrival's keys, and an arrival with `initial` alone needs no `dist`, `replay`, `stream` or `gap`. `active: false` makes a source that starts off, and a task, an `on:` entry or a scenario step turns it on or off with `activate` and `deactivate`. With `off_mode: drop`, the default, the clock keeps running and an arrival while off starts nobody. With `restart` the pending arrival is dropped when the source goes off and `activate` starts a full new gap. An action on a source already in that state does nothing, and an arrival that falls at the instant of an action whose event comes first is dropped.

`count` makes that many entities, each with a loop of its own: it starts its task after each gap, `first_at` is the time of its first start, and `max_events` is how many times each entity starts. `keys` is a list of keys instead, one entity for each, and gives the number. `keys` may also be a mapping of each key to its own attributes, fixed values or generators, which are merged over the arrival's `attributes`: a key's value wins, and a key's generator draws from a sequence of its own. `stagger` is the time between the starts of two entities, read after each one. `key` is a value place read once for each entity, for its key; `vars` are named values read once for each entity before its attributes and key, which read them as bare names. Every one of these places reads the run only: `attr` is refused in them, because the entity has none yet. The `key` of a replay or a stream is the exception: it reads the row's or the message's fields, as in `key: {gen: attr, name: order_id}`. `count` has no argument of `add_arrival`; `max_events` and `vars` do. `count`, `keys`, `first_at` and `stagger` do not apply to a replay or a stream. `count`, `keys`, `max_events` and `stagger` set how the arrival starts its task, so each needs `spawn`; `stagger` also needs `count` or `keys`. `key`, `vars`, `gap` and `first_at` are read by `wait_for_arrival` too, so an arrival without `spawn` may carry them.

| Key          | Type                                                                     | Default  |
| ------------ | ------------------------------------------------------------------------ | -------- |
| `dist`       | text                                                                     | none     |
| `rate`       | integer or number                                                        | none     |
| `mean`       | integer or number or Duration                                            | none     |
| `std`        | integer or number or Duration                                            | none     |
| `low`        | integer or number or Duration                                            | none     |
| `value`      | integer or number or Duration                                            | none     |
| `high`       | integer or number or Duration                                            | none     |
| `mode`       | integer or number or Duration                                            | none     |
| `shape`      | integer or number                                                        | none     |
| `scale`      | integer or number or Duration                                            | none     |
| `values`     | list of integer or number or Duration                                    | none     |
| `weights`    | list of number                                                           | none     |
| `edges`      | list of number or Duration                                               | none     |
| `counts`     | list of number                                                           | none     |
| `p`          | integer or number                                                        | none     |
| `replay`     | [Replay](#replay)                                                        | none     |
| `stream`     | [Stream](#stream)                                                        | none     |
| `gap`        | Generator or integer or number or text or Duration or expression         | none     |
| `first_at`   | integer or number or Duration                                            | none     |
| `count`      | Generator or integer or text                                             | none     |
| `keys`       | list of integer or text or mapping of names to mapping of names to Value | none     |
| `key`        | Value                                                                    | none     |
| `vars`       | mapping of names to Value                                                |          |
| `stagger`    | Generator or integer or number or text or Duration or expression         | `0`      |
| `max_events` | Generator or integer or text                                             | none     |
| `spawn`      | text                                                                     | none     |
| `attributes` | mapping of names to Value                                                |          |
| `group`      | Generator or integer or text                                             | `1`      |
| `active`     | boolean                                                                  | `true`   |
| `off_mode`   | `drop` or `restart`                                                      | `"drop"` |
| `initial`    | integer                                                                  | `0`      |

### Replay

An arrival's `replay`: recorded rows, each one arrival at its time.

`path` is a CSV or Parquet file, relative to the blueprint, or with `filesystem` a file on object storage: the mapping the storage sinks take, with a `type` of `s3`, `gcs` or `azure`. In place of `path`, `query` is a PostgreSQL query ordered by time and `dsn` the connection string of its database. `time` is the column of times; `unit` `ms`, `s`, `min` or `h` from the start of the run, or `timestamp` for a date and time read from `simulation.logical_start_time`; `fields` the columns each entity carries, or `all`; `on_invalid` `error` or `skip` for a row with no valid time.

`fraction` keeps each row with that probability. `on_end` is what follows the last row: `stop`; `loop`, which starts the rows again; or `switch`, which goes on with the `dist` or the `stream` written beside `replay`.

| Key          | Type                                       | Default   |
| ------------ | ------------------------------------------ | --------- |
| `path`       | text                                       | `""`      |
| `filesystem` | mapping                                    | none      |
| `query`      | text                                       | none      |
| `dsn`        | text                                       | none      |
| `time`       | text                                       | `"time"`  |
| `unit`       | `ms` or `s` or `min` or `h` or `timestamp` | `"s"`     |
| `fields`     | text or list of text                       | `"all"`   |
| `on_invalid` | `error` or `skip`                          | `"error"` |
| `fraction`   | integer or number                          | `1`       |
| `on_end`     | `stop` or `loop` or `switch`               | `"stop"`  |

### Stream

An arrival's `stream`: the messages of the `ingress` entry that names the arrival, each one arrival at the simulation time it is read.

`fields` is the fields each entity carries, or `all`; `time` the field with the message's date and time; `max_lateness` how many seconds a message may be older than the simulation clock before it is late; `on_late` `keep`, which starts an entity for a late message too, or `drop`. The last two need `time`.

| Key            | Type                          | Default  |
| -------------- | ----------------------------- | -------- |
| `fields`       | text or list of text          | `"all"`  |
| `time`         | text                          | none     |
| `max_lateness` | integer or number or Duration | `0`      |
| `on_late`      | `keep` or `drop`              | `"keep"` |

## variables

Type: mapping. Optional.

## signals

Type: mapping of names to [SignalSpec](#signals) or list of names. Optional.

A `signals` entry in the mapping form: `{closing: {once: true, on: [...]}}`.

A signal fires once, as SimPy's `Event` does, unless it says `once: false`, which re-arms it after each firing. `on` lists actions run when the signal fires, as a task's `on` lists actions run when it ends. `defused: true` makes every failure of the signal that no waiter handles go unraised, as a callback's `event.defused = True` does; without it, a one-shot signal's failure with no waiter stops the run under `on_unhandled_failure: stop`. `family: true` makes the entry a family of signals, one for each key, as for a resource; `members` makes the keys 0 to n - 1 when the run is built.

| Key       | Type                         | Default |
| --------- | ---------------------------- | ------- |
| `once`    | boolean                      | `true`  |
| `on`      | list of [OnEntry](#onentry)  |         |
| `defused` | boolean                      | `false` |
| `family`  | boolean                      | `false` |
| `members` | Generator or integer or text | none    |

### OnEntry

One entry of an `on:` list: exactly one of a fire, spawn, interrupt or resume action, or a `path` with a `value` as a scenario step sets a registry value. A `value` is a constant or a `{gen: ...}` generator evaluated when the entry runs; a mapping with no `gen` key is data, and a generator nested in it is stored as written. `when` is an expression read when the entry would run: a false result skips the entry, and one that fails is a run failure.

| Key          | Type                                | Default |
| ------------ | ----------------------------------- | ------- |
| `fire`       | [FireAction](#fireaction)           | none    |
| `spawn`      | [SpawnAction](#spawnaction)         | none    |
| `interrupt`  | [InterruptAction](#interruptaction) | none    |
| `resume`     | [ResumeSpec](#resumespec)           | none    |
| `activate`   | text or list of text                | none    |
| `deactivate` | text or list of text                | none    |
| `path`       | text                                | none    |
| `value`      | Value                               | none    |
| `when`       | text                                | none    |

### FireAction

An `on:` fire action: fire `signal` with a `value` (a constant, or a `{gen: ...}` generator evaluated when the action runs; a mapping with no `gen` key is data, and a generator nested in it is stored as written), or with the outcome `from` copies from a signal or a task. `urgent` runs the firing ahead of the other events at its time, `priority` orders it among them (the lowest number first), and `after` delays it, as SimPy's `env.schedule(event, priority, delay)` does. All three need a one-shot signal. `urgent` is priority 0, `priority` is an integer that is 1 when it is left out, and the two are not given together.

`fail: true` fails the signal in place of firing it, as `Event.fail` does, and `value` is the reason; the task that fired goes on. `defused: true` is for a failure that no waiter handles: it does not stop the run, as `event.defused = True` does (`signals.<name>.defused` does the same for every failure of a signal).

| Key        | Type                          | Default  |
| ---------- | ----------------------------- | -------- |
| `signal`   | text or [Ref](#ref)           | required |
| `value`    | Value                         | none     |
| `from`     | text                          | none     |
| `urgent`   | boolean                       | `false`  |
| `after`    | integer or number or Duration | none     |
| `priority` | integer                       | none     |
| `fail`     | boolean                       | `false`  |
| `defused`  | boolean                       | `false`  |

### Ref

A name a task computes, where a task names a resource, a store, a container or a signal: `{of: <family>, key: <expression>}` is the member of a family that `key` gives, made when it is first used, and `{of: <family>, lowest: <expression>}` is the member whose value is the lowest, `lowest` being read once for each member as `member.key`, `member.users`, `member.queue`, `member.level`, `member.count`, `member.putters` and `member.getters`. `of` may be a list of declared names, and `key` then gives one of them. A reference takes `key` or `lowest`, not both.

| Key      | Type                 | Default  |
| -------- | -------------------- | -------- |
| `of`     | text or list of text | required |
| `key`    | text or integer      | none     |
| `lowest` | text                 | none     |

### SpawnAction

A `spawn:` key or an `on:` spawn action: start `task` as a new entity, after an optional delay. `count` is how many entities one spawn starts: a whole number, an expression or a generator, read once in the parent's step (0 or less starts none, as `range` gives none). `copy_attributes: true` gives each child a copy of the parent's attributes, one level deep, so a nested mapping stays shared with the parent; `parent` is the parent's key as always. `args` gives each child its local names, read there as `arg.<name>`; each value is read in the parent's step, once for each child. `after` applies to each child.

| Key               | Type                          | Default  |
| ----------------- | ----------------------------- | -------- |
| `task`            | text                          | required |
| `after`           | integer or number or Duration | none     |
| `count`           | Generator or integer or text  | `1`      |
| `copy_attributes` | boolean                       | `false`  |
| `args`            | mapping of names to Value     | none     |

### InterruptAction

An `interrupt` on a task or a scenario step: interrupt every running instance of `task` whose `where` condition holds, with `cause`, a constant or a `{gen: ...}` generator evaluated at the moment of the interrupt. A task's own `interrupt` may instead give `handle`, the name of a child flow the task or an earlier task of its flow opened with `open`, and interrupts that one child, as `process.interrupt(cause)` does; it takes no `where`, and it fails the run when the child has ended. A scenario step and an `on:` entry take `task` only.

| Key      | Type            | Default |
| -------- | --------------- | ------- |
| `task`   | text            | none    |
| `handle` | text            | none    |
| `index`  | integer or text | none    |
| `where`  | text            | none    |
| `cause`  | Value           | none    |

### ResumeSpec

A `resume`, a task key and an `on:` entry: wakes the instances of `task` that are suspended in a `wait: {suspend: true}`, in the order they suspended, as `event.succeed(value)` wakes the process that waits for the event. `where` keeps the instances whose scope it holds for (as `interrupt` reads it), `limit` is how many to wake at most (no `limit` wakes all, and 0 wakes nobody), and `value` is what each one's `wait.suspend.value` reads. `limit` and `value` are read once for each `resume`. A `resume` that finds nobody suspended does nothing.

| Key     | Type                         | Default  |
| ------- | ---------------------------- | -------- |
| `task`  | text                         | required |
| `where` | text                         | none     |
| `value` | Value                        | none     |
| `limit` | Generator or integer or text | none     |

## tasks

Type: mapping of names to [Task](#tasks). Optional.

A `tasks` entry, built with `SimulationContext.task`.

Text in a value place stays text. A time place reads a number as seconds, text `time_to_seconds` accepts as a duration, and other text as an expression.

`payload` is the value of the `finished` event: a mapping, or a `!python` function called as `payload(task_id, context)`. `payload: null` publishes no `finished` record and the task runs its other steps; a store `put` on such a task is refused, because the put carries the payload. `id_field` adds the task id to a mapping payload under that key, `key_field` names the payload field whose value becomes the key of the finished event, and so the Kafka message key (the `queued` and `started` records keep the entity's key; a payload without the field fails the run), `item_field` adds the item its store `get` took, and `attributes` adds the named entity attributes. `key` is a value place for the key of the task's records, drawn once for each instance at its first record and written as text; it replaces `key_field`, and the two are not given together. A task with a `service` and no `resource` is a timed step; one with neither, and no `get`, emits its payload as soon as it is spawned.

`service_time` is the task's own time, in place of a `service`, and the two are not given together: seconds, a duration such as `30 s`, an expression, or a `{gen: ...}` generator, read after the task has its resource and, for a `get`, its item. It may read `vars_once` and `vars` as bare names, and `item.<field>` after a store get. A result below 0 fails the run. A task with a `resource` needs a `service` or a `service_time`.

`priority` is a number or an expression such as `attr.priority`, for a resource whose `queue` is `priority`. `patience` is seconds, a duration such as `30 s`, an expression or a generator; `balk` is a condition checked before the task joins the queue. `resource` is one resource or a list, acquired in the order listed; `keep` hands units to the next task. `on_interrupt` is `resume`, `restart` or `abandon`, and `interrupt` interrupts the running instances of a task when this one finishes. `wait` is what the task waits for first: a signal, a child task, a timeout or a condition, or any or all of several. `signal` names a signal the task fires when it finishes. `fail` is a condition checked after the service: when it holds the task publishes `failed` with `fail_reason`, and goes to `on_fail`. `fail_reason` is text, or a `{gen: ...}` generator read in the step the failure happens, and it is the `reason` of the record, of the failed `signal` and of `upstream.reason`. `get` and `put` take from and add to a store or container. `next` is a task name, `when` rules or `weights`, whose values are numbers or expressions read when the task finishes, with one draw for the choice. `set` gives the entity attribute values when the task finishes. `set_args` writes this process's own local names, read as `arg.<name>` by this task and by the tasks that follow in the same flow (not by a child flow, which has its own). It is read after `set`, so a payload reads the value from before the write. A parent passes names to a child with `args` on a `task` branch of its `wait`, or on a `spawn`; a read of a name that was neither passed nor written is a run failure. `activate` and `deactivate` turn the sources of the named arrivals on and off when the task finishes, after `set_args`. `cause.<name>` reads why the task was interrupted, in a task that an `on_interrupt_next` edge reaches: `by`, `usage_since` and `resource` after a preemption, `value` after an `interrupt`, and `left`, the service time that was left. `upstream.<field>` is the payload of the task that routed here, `item` is the whole item a store get took, and it lasts through the `next` chain.

`on_interrupt_run` names a task that runs as a child flow of the same entity after each interrupt or preemption the task meets under `resume` or `restart`, and the task then goes on with the time left, or a new time under `restart`, as a SimPy loop `try: yield env.timeout(left) except Interrupt: yield from repair()` does. The child runs in the task's process. An interrupt that arrives while it runs reaches the child at its next wait and follows the child's own `on_interrupt`. The child reads `cause.<name>` as a task reached by `on_interrupt_next` does. It is refused with `abandon`, with a `resource` and with a request in the `wait`, because it is for work that holds no unit of its own. A child that fails fails the task. `on_renege` and `on_balk` name the task an instance goes to after it reneges (its `patience` ran out) or balks (its `balk` condition holds, or the line of its resource, `seize` or `open` is full), in place of the end of its flow. The instance still publishes `reneged` or `balked`, and that task reads the record as `upstream.status`. `on_fail` needs no `fail`: a failed `wait`, a failed child flow, a step that raises and an expression that cannot be evaluated go to it, and it reads the failure as `upstream.status` and `upstream.reason`. An interrupt is not a failure, and `on_fail` does not see it. `suspend` and `resume` are described on their models.

`open` names branches that start at once and are not waited for, so a later step can wait for, cancel, release or interrupt them by name. A branch of `open` is a `timeout`, `request`, `get`, `put`, `task` or `signal`, or an `any` or `all` group of `timeout`, `task`, `signal` and `handle` branches. The other kinds a `wait` takes (`condition`, `running`, `at_least`, `when`) are refused at load, as is a `request`, `get` or `put` inside a group.

`listen` adds callbacks to a signal or to an opened name when the task starts, after `open` and before `wait`: its `on` entries run on the next firing of the event, in the order the callbacks were added, as `event.callbacks.append(f)` does. An `on` entry of a task, a signal or a `listen` may carry a `when` expression that skips the entry when it is false.

The cause of an interrupt, the holders of a resource and the entries of a queue are lists and mappings an expression reads: `held(m)` and `waiting(m)` for a resource, `putting(s)` and `getting(s)` for a store or container, `running(task)` and `running(task, condition)`, `peek()`, `process.key` and `process.flow_name`, `signal.<name>.processed`, and in the `when` of a wait group `done_count`.

A value place takes a constant, a list, a mapping or a `{gen: ...}` generator: a mapping with a `gen` key is a generator, and `{gen: literal, value: ...}` keeps a mapping as data. The kinds of `gen` are `uniform`, `integer`, `normal`, `sample`, `one_of`, `weighted`, `pick`, `switch` (key `on`), `when`, `boolean`, `uuid`, `sequence`, `now`, `format_time`, `format`, `lower`, `upper`, `fake`, `add`, `subtract`, `multiply`, `divide`, `min`, `max`, `wave`, `expr`, `var`, `attr`, `entity`, `param`, `repeat`, `literal`, `object`, `call`, `row`, `lookup`, `previous`, `upstream` and `aggregate`; `null_rate`, `unique`, `omit_rate` and `omit_when` go on any of them. `payload` may be such a mapping, or one generator that gives a mapping or null. A null gives a `finished` record whose value is null, which a Kafka sink with `envelope: false` writes as a tombstone. `id_field`, `item_field` and `attributes` need a mapping, so with them a null fails the task, which `on_fail` handles as any failure. `key_field` needs a mapping too, and with it a null fails the run, as a payload without the field does. A store `put` on the task puts the null as its item. `set` values and the `cause` of an interrupt are evaluated when the task finishes or interrupts. `vars_once` names are drawn once for each entity and task, at the first use, and may be read by a `wait` timeout `value`. `vars` are drawn in order, once for each instance of the task: when it starts if `on_start` is given, otherwise after the service, just before the payload; a `service_time` that reads a var draws it first. `{gen: entity}` gives the entity's key, in a task only. A var reads the vars above it with `{gen: var, name: ...}` or as a bare name in an `expr`. `on_start` values are published as one event record when the task starts. `finish_vars` are drawn after the service and may read the vars. A bare var name also reads in `put`, `fail` and `next.when`, but not in `next.weights`, which read the entity and the run. A var name is an identifier, not a name an expression already uses, and is in one of the three groups only. Every generator node draws from its own stream of the run's seed, so adding a node does not change the draws of the others.

A task keeps its last `history` finished payloads (default 1,000,000) when a `lookup` or `aggregate` in the file names it, or when `history` is written. A task that looks up another does not start before the other has a row: an arrival's start is dropped, and one INFO line says how long the task waited in simulation time. A task reached by `next` that has no row to look up ends its flow in the same way. `previous` reads the last finished payload of the same task on the same stream: the arrival, or the entity for an arrival with `count` or `keys`. `upstream` reads the payload of the task that routed here, in a task reached by `next`. `aggregate` is `mean`, `sum`, `min`, `max` or `count` over the last rows of a task that `where`, an expression over the row's fields, keeps.

An expression uses Python's arithmetic: `/` gives a float, and `//` rounds down and gives an integer for two integers. `and` and `or` stop at the first operand that decides the result and do not absorb an error: an operand that cannot be evaluated fails the expression. `**` raises to a power (an integer power above 10000 is refused), `abs`, `min`, `max`, `round`, `floor`, `ceil`, `sqrt`, `exp`, `log`, `log10`, `sin`, `cos` and `tan` are calls on numbers, `clamp(x, low, high)` keeps `x` from `low` to `high`, `pi` and `e` are the constants of Python's `math` module (a var or `names` entry of the same name hides one), and `has(attr.x)` is true when the entity has the attribute `x`.

An expression also reads a process's local names `arg.<name>`, the interrupt that reached the task as `cause.<name>`, the payload of the task that routed here as `upstream.<field>` (at any depth), `process.key` and `process.flow_name`, the bare `item` and `item_priority` after a store get, and `signal.<name>.processed`. `held(<resource>)`, `waiting(<resource>)`, `putting(<store or container>)` and `getting(<store or container>)` give lists of mappings (with `entity`, and `rank`, `time`, `preempt`, `key` and `since` for a resource, `item` for a store put and `amount` for a container); `running(<task>[, <condition>])` counts the instances of a task, and `peek()` is the time of the next event. Lists `[1, 2]`, mappings `{'a': 1}`, one-clause comprehensions `[x * 2 for x in list if x > 1]`, subscripts and slices, `is None`, `in`, and dotted reads at any depth work on them. The functions `len`, `sum`, `sorted`, `range`, `any`, `all`, `str`, `int`, `float`, `bool`, `get_key(mapping, key, default)`, `set_key(mapping, key, value)` and `drop_key(mapping, key)` work on lists and mappings; `min` and `max` take a list. `set_key` and `drop_key` give a new mapping. A reading makes at most 1,000,000 items, and `%` on text is refused.

| Key                 | Type                                                                                                                                                                                                                                                                                                                                                                                                                        | Default    |
| ------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `service`           | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `service_time`      | Generator or integer or number or text or Duration or expression                                                                                                                                                                                                                                                                                                                                                            | none       |
| `resource`          | text or [Ref](#ref) or list of text or [Ref](#ref)                                                                                                                                                                                                                                                                                                                                                                          | none       |
| `payload`           | Payload or !python reference                                                                                                                                                                                                                                                                                                                                                                                                | required   |
| `id_field`          | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `key`               | Value                                                                                                                                                                                                                                                                                                                                                                                                                       | none       |
| `key_field`         | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `item_field`        | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `attributes`        | list of text                                                                                                                                                                                                                                                                                                                                                                                                                |            |
| `priority`          | integer or number or text                                                                                                                                                                                                                                                                                                                                                                                                   | none       |
| `patience`          | Generator or integer or number or text or Duration or expression                                                                                                                                                                                                                                                                                                                                                            | none       |
| `balk`              | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `get`               | [TransferStep](#transferstep)                                                                                                                                                                                                                                                                                                                                                                                               | none       |
| `put`               | [TransferStep](#transferstep)                                                                                                                                                                                                                                                                                                                                                                                               | none       |
| `next`              | text or [Next](#next)                                                                                                                                                                                                                                                                                                                                                                                                       | none       |
| `set`               | mapping of names to Value                                                                                                                                                                                                                                                                                                                                                                                                   |            |
| `set_args`          | mapping of names to Value                                                                                                                                                                                                                                                                                                                                                                                                   |            |
| `activate`          | text or list of text                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `deactivate`        | text or list of text                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `vars`              | mapping of names to Value                                                                                                                                                                                                                                                                                                                                                                                                   |            |
| `vars_once`         | mapping of names to Value                                                                                                                                                                                                                                                                                                                                                                                                   |            |
| `on_start`          | mapping of names to Value                                                                                                                                                                                                                                                                                                                                                                                                   |            |
| `finish_vars`       | mapping of names to Value                                                                                                                                                                                                                                                                                                                                                                                                   |            |
| `history`           | integer                                                                                                                                                                                                                                                                                                                                                                                                                     | `1000000`  |
| `wait`              | [SignalWait](#signalwait) or [TaskWait](#taskwait) or [TimeoutWait](#timeoutwait) or [ConditionWait](#conditionwait) or [AnyWait](#anywait) or [AllWait](#allwait) or [AtLeastWait](#atleastwait) or [WhenWait](#whenwait) or [RequestWait](#requestwait) or [GetWait](#getwait) or [PutWait](#putwait) or [RunningWait](#runningwait) or [HandleWait](#handlewait) or [SuspendWait](#suspendwait) or [EachWait](#eachwait) | none       |
| `open`              | mapping of names to [SignalWait](#signalwait) or [TaskWait](#taskwait) or [TimeoutWait](#timeoutwait) or [ConditionWait](#conditionwait) or [AnyWait](#anywait) or [AllWait](#allwait) or [AtLeastWait](#atleastwait) or [WhenWait](#whenwait) or [RequestWait](#requestwait) or [GetWait](#getwait) or [PutWait](#putwait) or [RunningWait](#runningwait) or [HandleWait](#handlewait) or [EachWait](#eachwait)            | none       |
| `listen`            | [ListenSpec](#listenspec)                                                                                                                                                                                                                                                                                                                                                                                                   | none       |
| `decide`            | [DecideSpec](#decidespec)                                                                                                                                                                                                                                                                                                                                                                                                   | none       |
| `cancel`            | text or [HandleRef](#handleref)                                                                                                                                                                                                                                                                                                                                                                                             | none       |
| `seize`             | text or [SeizeSpec](#seizespec)                                                                                                                                                                                                                                                                                                                                                                                             | none       |
| `release`           | text or [Ref](#ref) or [ReleaseSpec](#releasespec)                                                                                                                                                                                                                                                                                                                                                                          | none       |
| `signal`            | text or [Ref](#ref)                                                                                                                                                                                                                                                                                                                                                                                                         | none       |
| `fail`              | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `fail_reason`       | Value                                                                                                                                                                                                                                                                                                                                                                                                                       | none       |
| `on_fail`           | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `on_renege`         | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `on_balk`           | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `keep`              | list of text                                                                                                                                                                                                                                                                                                                                                                                                                |            |
| `preempt`           | boolean or text                                                                                                                                                                                                                                                                                                                                                                                                             | `true`     |
| `on_interrupt`      | `resume` or `restart` or `abandon`                                                                                                                                                                                                                                                                                                                                                                                          | `"resume"` |
| `on_interrupt_next` | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `on_interrupt_run`  | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `interrupt`         | [InterruptAction](#interruptaction)                                                                                                                                                                                                                                                                                                                                                                                         | none       |
| `resume`            | [ResumeSpec](#resumespec)                                                                                                                                                                                                                                                                                                                                                                                                   | none       |
| `batch`             | [BatchSpec](#batchspec)                                                                                                                                                                                                                                                                                                                                                                                                     | none       |
| `spawn`             | [SpawnAction](#spawnaction)                                                                                                                                                                                                                                                                                                                                                                                                 | none       |
| `subscribe`         | mapping                                                                                                                                                                                                                                                                                                                                                                                                                     | none       |
| `on`                | list of [OnEntry](#onentry)                                                                                                                                                                                                                                                                                                                                                                                                 |            |

### TransferStep

A task's `get` or `put`: one `container` with an `amount`, or one `store`.

`amount` is a number or an expression such as `payload.quantity`, and 1 when it is left out. `priority` is for a put into a priority store, lowest served first, and 0 when it is left out. Text is an expression such as `attr.priority`; any other value is used as written: a number, a list (which orders element by element, as a tuple does), a mapping, null, a date or a bool. `filter` is a condition for a store get, such as `item.size == attr.size`, where `item.<field>` reads the item offered: the get takes the oldest item that matches. `wait: false` makes the get or put and does not wait for it: the task goes on at once. `item` is for a store `put`: the value to put, a constant, text, a list, a mapping or a `{gen: ...}` generator read as the put is made, a generator nested at any depth of a mapping or list included; left out, the put adds the task's payload. The bare name `item` in `{gen: expr, expr: item}` is the whole item a get took, so `item: {gen: expr, expr: item}` puts it back.

| Key         | Type                      | Default |
| ----------- | ------------------------- | ------- |
| `container` | text or [Ref](#ref)       | none    |
| `store`     | text or [Ref](#ref)       | none    |
| `amount`    | integer or number or text | `1.0`   |
| `priority`  | None                      | `0.0`   |
| `filter`    | text                      | none    |
| `wait`      | boolean                   | `true`  |
| `item`      | Value                     | none    |

### Next

A task's `next`: `when` rules with an optional `default`, or `weights`.

| Key       | Type                               | Default |
| --------- | ---------------------------------- | ------- |
| `when`    | list of [Rule](#rule)              |         |
| `default` | text                               | none    |
| `weights` | mapping of names to number or text | none    |

### Rule

A `next.when` entry: a condition and the task it leads to.

| Key         | Type | Default  |
| ----------- | ---- | -------- |
| `condition` | text | required |
| `task`      | text | required |

### SignalWait

A `wait` branch for a signal's next firing, or for a member of a family of signals, `{signal: {of: <family>, key: <expression>}}`.

| Key      | Type                | Default  |
| -------- | ------------------- | -------- |
| `signal` | text or [Ref](#ref) | required |

### TaskWait

A `wait` branch for a child flow: it starts `task` for the same entity. `args` are value places read in the parent's scope when the child starts, and the child flow reads them as `arg.<name>`; each child has its own, as a SimPy process has its own arguments. With `share_args: true` the child has those of this flow instead: it reads each name, and this flow reads what the child writes with `set_args`.

| Key          | Type                      | Default  |
| ------------ | ------------------------- | -------- |
| `task`       | text                      | required |
| `args`       | mapping of names to Value | none     |
| `share_args` | boolean                   | `false`  |

### TimeoutWait

A `wait` branch of a time place: a number of seconds, a duration such as `30 s`, an expression, a `{gen: ...}` generator, or `{after, value}` with a value the waiter receives. An expression or a generator is read when the wait starts.

| Key       | Type                                                                    | Default  |
| --------- | ----------------------------------------------------------------------- | -------- |
| `timeout` | Generator or integer or number or text or [TimeoutAfter](#timeoutafter) | required |

### TimeoutAfter

A `wait` timeout with a value: `{after: 40 s, value: ...}`, as SimPy's `env.timeout(delay, value)` carries a value the waiter receives. The value is a constant or a `{gen: ...}` generator evaluated when the wait starts, so it may read `vars_once` names but no `vars`. `after` is a time place: seconds, a duration, an expression or a generator, read when the wait starts.

| Key     | Type                                   | Default  |
| ------- | -------------------------------------- | -------- |
| `after` | Generator or integer or number or text | required |
| `value` | Value                                  | none     |

### ConditionWait

A `wait` branch for a condition, checked again after each change.

| Key         | Type | Default  |
| ----------- | ---- | -------- |
| `condition` | text | required |

### AnyWait

A `wait` done when the first of its named branches is.

| Key   | Type                                                                                                                                                                                                                                                                                                                                                                                                                                            | Default  |
| ----- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- |
| `any` | mapping of names to [SignalWait](#signalwait) or [TaskWait](#taskwait) or [TimeoutWait](#timeoutwait) or [ConditionWait](#conditionwait) or [AnyWait](#anywait) or [AllWait](#allwait) or [AtLeastWait](#atleastwait) or [WhenWait](#whenwait) or [RequestWait](#requestwait) or [GetWait](#getwait) or [PutWait](#putwait) or [RunningWait](#runningwait) or [HandleWait](#handlewait) or [SuspendWait](#suspendwait) or [EachWait](#eachwait) | required |

### AllWait

A `wait` done when every one of its named branches is.

| Key   | Type                                                                                                                                                                                                                                                                                                                                                                                                                                            | Default  |
| ----- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- |
| `all` | mapping of names to [SignalWait](#signalwait) or [TaskWait](#taskwait) or [TimeoutWait](#timeoutwait) or [ConditionWait](#conditionwait) or [AnyWait](#anywait) or [AllWait](#allwait) or [AtLeastWait](#atleastwait) or [WhenWait](#whenwait) or [RequestWait](#requestwait) or [GetWait](#getwait) or [PutWait](#putwait) or [RunningWait](#runningwait) or [HandleWait](#handlewait) or [SuspendWait](#suspendwait) or [EachWait](#eachwait) | required |

### AtLeastWait

A `wait` done when at least `at_least` of its named branches are.

| Key        | Type                                                                                                                                                                                                                                                                                                                                                                                                                                            | Default  |
| ---------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- |
| `at_least` | integer                                                                                                                                                                                                                                                                                                                                                                                                                                         | required |
| `of`       | mapping of names to [SignalWait](#signalwait) or [TaskWait](#taskwait) or [TimeoutWait](#timeoutwait) or [ConditionWait](#conditionwait) or [AnyWait](#anywait) or [AllWait](#allwait) or [AtLeastWait](#atleastwait) or [WhenWait](#whenwait) or [RequestWait](#requestwait) or [GetWait](#getwait) or [PutWait](#putwait) or [RunningWait](#runningwait) or [HandleWait](#handlewait) or [SuspendWait](#suspendwait) or [EachWait](#eachwait) | required |

### WhenWait

A `wait` done when the expression `when` holds. It is read each time a branch of `of` is processed, and once at the start for a branch already processed, as SimPy's `Condition(env, evaluate, events)` does. It reads `wait.<branch>.done`, `.ok` and `.value` of the branches and `done_count`. A branch that fails fails the wait, and an empty `of` succeeds at once.

| Key    | Type                                                                                                                                                                                                                                                                                                                                                                                                                                            | Default  |
| ------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- |
| `when` | text                                                                                                                                                                                                                                                                                                                                                                                                                                            | required |
| `of`   | mapping of names to [SignalWait](#signalwait) or [TaskWait](#taskwait) or [TimeoutWait](#timeoutwait) or [ConditionWait](#conditionwait) or [AnyWait](#anywait) or [AllWait](#allwait) or [AtLeastWait](#atleastwait) or [WhenWait](#whenwait) or [RequestWait](#requestwait) or [GetWait](#getwait) or [PutWait](#putwait) or [RunningWait](#runningwait) or [HandleWait](#handlewait) or [SuspendWait](#suspendwait) or [EachWait](#eachwait) | required |

### RequestWait

A `wait` branch for a resource unit: the task holds it if it wins.

| Key       | Type                                               | Default  |
| --------- | -------------------------------------------------- | -------- |
| `request` | text or [Ref](#ref) or [RequestSpec](#requestspec) | required |

### RequestSpec

A `request` of a `wait` or an `open` with options: the `resource`, a `priority` (a number or an expression read as the request is made) and a `preempt` flag (true or false, or an expression). With a mapping, the task's `priority` and `preempt` do not apply to this request: a key it leaves out is SimPy's default, priority 0 and preempt true. With a name they do.

| Key        | Type                      | Default  |
| ---------- | ------------------------- | -------- |
| `resource` | text or [Ref](#ref)       | required |
| `priority` | integer or number or text | none     |
| `preempt`  | boolean or text           | none     |

### GetWait

A `wait` branch for a store or container get.

| Key   | Type                          | Default  |
| ----- | ----------------------------- | -------- |
| `get` | [TransferStep](#transferstep) | required |

### PutWait

A `wait` branch for a store or container put.

| Key   | Type                          | Default  |
| ----- | ----------------------------- | -------- |
| `put` | [TransferStep](#transferstep) | required |

### RunningWait

A `wait` branch for the running instances of a task: done when they all end.

| Key       | Type                            | Default  |
| --------- | ------------------------------- | -------- |
| `running` | [RunningTarget](#runningtarget) | required |

### RunningTarget

A `running` wait branch target: the task whose running instances to wait for, narrowed by an optional `where` condition read in each instance's scope. The wait is for the end of the instance's task, or, with `whole_flow: true`, for the end of the whole flow the instance belongs to (its `next` chain and the tasks it waits for in child flows), as `yield process` waits for a SimPy process. A flow selected that way is any flow of the model that is running when the wait begins, or that ended while an instance of a task with such a wait was running and still is; a flow with no match ends the wait at once. Its last task's payload is the branch's value.

| Key          | Type    | Default  |
| ------------ | ------- | -------- |
| `task`       | text    | required |
| `where`      | text    | none     |
| `whole_flow` | boolean | `false`  |

### HandleWait

A `wait` branch for an event that `open` made: `handle` is the name it was opened under. A handle already processed gives its value at once, and a handle waited for through an interrupt under `resume` or `restart` is the same event after it, with its first end and its place in the queue. `index` names one element of an opened `each` group; it is read when the wait starts.

| Key      | Type            | Default  |
| -------- | --------------- | -------- |
| `handle` | text            | required |
| `index`  | integer or text | none     |

### SuspendWait

A `wait` branch that suspends the instance until a `resume` of another task wakes it (`suspend: true`). The branch's value is the `value` of that `resume`, so `wait.suspend.value` reads it. An interrupt that reaches a suspended instance follows the task's `on_interrupt`: under `resume` the instance stays suspended in its place, under `restart` it suspends again behind the others, and under `abandon` it ends. `open` does not take it.

| Key       | Type    | Default  |
| --------- | ------- | -------- |
| `suspend` | boolean | required |

### EachWait

A `wait` on a computed number of events: `branch` is made once for each element of `each`, in order, when the wait starts. `each` is a whole number, a list, an expression or a generator, read once. Inside `branch`, `each.index` is the place from 0 and `each.value` is the element, or the index when `each` is a number. `group` is `all` (the default), `any`, `{at_least: n}` or `{when: expression}`. An empty `each` is done at once. `wait.<name>.values` and `.flags` are lists in element order.

| Key      | Type                                                                                                                                                                                                                                                                                                                                                                                                                        | Default  |
| -------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- |
| `each`   | Generator or integer or text or list of any value                                                                                                                                                                                                                                                                                                                                                                           | required |
| `group`  | `all` or `any` or [AtLeastGroup](#atleastgroup) or [WhenGroup](#whengroup)                                                                                                                                                                                                                                                                                                                                                  | `"all"`  |
| `branch` | [SignalWait](#signalwait) or [TaskWait](#taskwait) or [TimeoutWait](#timeoutwait) or [ConditionWait](#conditionwait) or [AnyWait](#anywait) or [AllWait](#allwait) or [AtLeastWait](#atleastwait) or [WhenWait](#whenwait) or [RequestWait](#requestwait) or [GetWait](#getwait) or [PutWait](#putwait) or [RunningWait](#runningwait) or [HandleWait](#handlewait) or [SuspendWait](#suspendwait) or [EachWait](#eachwait) | required |

### AtLeastGroup

The `group` of an `each` wait done when at least `at_least` elements are, a whole number or an expression read when the wait starts.

| Key        | Type            | Default  |
| ---------- | --------------- | -------- |
| `at_least` | integer or text | required |

### WhenGroup

The `group` of an `each` wait done when the expression `when` holds, read as for a `when` wait, with `done_count` and `wait.<name>.values` and `.flags`.

| Key    | Type | Default  |
| ------ | ---- | -------- |
| `when` | text | required |

### ListenSpec

A task's `listen`: callbacks added to an event, as `event.callbacks.append(f)` does, when the task starts, after its `open` and before it waits.

Exactly one of `signal` and `handle` names the event: a signal, or a member of a family of signals `{of: <family>, key: <expression>}`, takes the callbacks on its next firing; a `handle` is an event the flow opened, and `index` picks one element of an opened `each` group. `on` lists the entries to run, each read in the scope of the entity that listens. They run once, on the next firing of the signal or the event of the handle, in the order the callbacks were added: before the waiters added later and after the ones added earlier. To go on listening, a flow listens again. A signal whose firing was processed already, or an event that was processed, takes no callback, which fails the task as `event.callbacks.append` raising does.

| Key      | Type                        | Default |
| -------- | --------------------------- | ------- |
| `signal` | text or [Ref](#ref)         | none    |
| `handle` | text                        | none    |
| `index`  | integer or text             | none    |
| `on`     | list of [OnEntry](#onentry) |         |

### DecideSpec

A task's `decide`: a value it asks a source of `decisions` for, once it has its resource and before its service.

`from` names the source, and `send` holds the values it decides on. The answer is stored in the entity attribute `into`, so the service, the payload and `next` read it as `attr.<into>`. After `timeout` simulation seconds `default` is the answer, and also when the source fails. While the run's factor is 0 the clock stops until the answer comes, and the source's `wait_limit` applies in place of `timeout`. An interrupt ends the request, and the task asks again when it resumes. `patience` does not count this wait.

| Key       | Type                      | Default  |
| --------- | ------------------------- | -------- |
| `from`    | text                      | required |
| `into`    | text                      | required |
| `send`    | mapping of names to Value |          |
| `timeout` | integer or number or text | none     |
| `default` | None                      | none     |

### HandleRef

The name of an opened event, as `{handle: <name>}`, or one element of an opened `each` group, as `{handle: <name>, index: <expression>}`.

| Key      | Type            | Default  |
| -------- | --------------- | -------- |
| `handle` | text            | required |
| `index`  | integer or text | none     |

### SeizeSpec

A `seize` with options: the `resource`, a `priority` (a number or an expression read as the request is made), a `preempt` flag (true or false, or an expression), and a `patience`, which is the task's patience for the time it waits for the unit. `priority` and `preempt` default to the task's. A task gives its `patience` on the task or here, not both.

| Key        | Type                                                             | Default  |
| ---------- | ---------------------------------------------------------------- | -------- |
| `resource` | text or [Ref](#ref)                                              | required |
| `priority` | integer or number or text                                        | none     |
| `preempt`  | boolean or text                                                  | none     |
| `patience` | Generator or integer or number or text or Duration or expression | none     |

### ReleaseSpec

A `release` with options: `{handle: <name>}` frees the unit of that opened request, and `{resource, task, where}` frees the units of `resource` that the instances of `task` hold, however they asked (`resource`, `seize`, `open` or a `request` in a wait) and whichever flow they are in, oldest grant first; `where` is read in the instance's scope, and without it every holder of that task is freed. The holder is not told. A resource name alone frees the oldest unit of it that the flow holds.

| Key        | Type                | Default |
| ---------- | ------------------- | ------- |
| `handle`   | text                | none    |
| `index`    | integer or text     | none    |
| `resource` | text or [Ref](#ref) | none    |
| `task`     | text                | none    |
| `where`    | text                | none    |

### BatchSpec

A task's `batch`: its members wait together and one run of the task's `resource` and service serves them all.

The batch closes when `size` members have joined, `timeout` after its first member, or when `close_when` holds as a member joins, whichever is first. `size` is a number, or text read as an expression in the scope of the first member when it joins; 1 or below closes the batch at its first member. `close_when` reads `batch.size` (how many members it holds) and `batch.age` (seconds since its first member). `name` names the batch and defaults to the task's name: tasks with the same `name` share one open batch, so they must have the same `size`, `timeout`, `close_when`, `started`, `resource` and service (`service` or `service_time`), or the file is refused at load. `started: service` publishes `started` for the members once the batch holds its resource, in place of as it closes. Values are compared by what they mean, so a generator written the same way, an expression with other spacing and a number written as text agree. Each member keeps its own `on_interrupt`, `patience`, payload and `next`, and follows its own `next` in the order the members joined.

| Key          | Type                                                             | Default   |
| ------------ | ---------------------------------------------------------------- | --------- |
| `name`       | text                                                             | none      |
| `size`       | integer or number or text                                        | required  |
| `timeout`    | Generator or integer or number or text or Duration or expression | none      |
| `close_when` | text                                                             | none      |
| `started`    | `close` or `service`                                             | `"close"` |

## telemetry

Type: list of [Telemetry](#telemetry). Optional.

A `telemetry` entry: custom readings published every `interval` seconds.

It takes exactly one of `function` and `readings`. `function` is a `!python` function called as `function(context)`, which publishes with `context.publish`. `readings` maps a reading name to an expression read over the run (`level.`, `users.`, `queue.`, `signal.`, `registry[...]`, `t` and the functions of the expression language, and no name of an entity or a task). Each interval publishes one telemetry record for each reading, named `<sim_id>.<reading>`, as `context.publish` names one, in the order the readings are written. An expression that cannot be evaluated stops the run. Resource, store and container readings come from `stats` instead.

| Key        | Type                     | Default  |
| ---------- | ------------------------ | -------- |
| `interval` | number                   | required |
| `function` | !python reference        | none     |
| `readings` | mapping of names to text | none     |

## processes

Type: list of [Process](#processes) or !python reference. Optional.

A `processes` entry: a generator function and extra keyword arguments.

The function is called as `function(context, **kwargs)` when the run starts. The processes are made after the arrivals, in the order they are written.

| Key        | Type              | Default  |
| ---------- | ----------------- | -------- |
| `function` | !python reference | required |
| `kwargs`   | mapping           |          |

## scenario

Type: list of [ScenarioStep](#scenario). Optional.

A `scenario` entry: at simulation time `at`, set `path` to `value`, publish a ground-truth record of `record`, or both.

`at` is seconds from the start of the run, or a duration such as `"10 min"`. A step with a `record` publishes a ground-truth record, `stream_type: label`, with the path, the value before and after, and the `record` mapping, to the sinks with `when: labels` only. A step with an `interrupt` interrupts the running instances of a task, as a task's `interrupt` does. A step with `activate` or `deactivate`, an arrival name or a list of them, turns those arrivals on or off, as a task's `activate` and `deactivate` do, in place of a `path` and `value`; each arrival must have a `spawn`. A `key` beside the `path` of a mapping variable sets that one key to `value`, and removes it when `value` is null. A `value` and each `record` value are constants or `{gen: ...}` generators: `value` is evaluated just before the change and `record` just after it.

| Key          | Type                                | Default  |
| ------------ | ----------------------------------- | -------- |
| `at`         | integer or number or Duration       | required |
| `path`       | text                                | none     |
| `key`        | text                                | none     |
| `value`      | Value                               | none     |
| `record`     | mapping of names to Value           | none     |
| `interrupt`  | [InterruptAction](#interruptaction) | none     |
| `activate`   | text or list of text                | none     |
| `deactivate` | text or list of text                | none     |

## start_state

Type: [StartState](#start_state). Optional.

The entities that are in the model when the run starts: a list, or the path of a `.jsonl` file with one entity on each line, relative to the blueprint.

| Key        | Type                                      | Default  |
| ---------- | ----------------------------------------- | -------- |
| `entities` | list of [OpenEntity](#openentity) or text | required |

### OpenEntity

An entity of `start_state`: its `key`, where it is, and the `attributes` it carries. An attribute of its arrival that is not given is drawn. `arrival` is the arrival it came from, which a model with one arrival can leave out.

| Key          | Type                                                                                           | Default  |
| ------------ | ---------------------------------------------------------------------------------------------- | -------- |
| `task`       | text                                                                                           | required |
| `waiting`    | number or Duration                                                                             | none     |
| `in_service` | number or Duration                                                                             | none     |
| `unit`       | text                                                                                           | none     |
| `args`       | mapping                                                                                        | none     |
| `branches`   | mapping of names to text or [OpenPlace](#openplace) or list of text or [OpenPlace](#openplace) | none     |
| `key`        | text or integer                                                                                | required |
| `arrival`    | text                                                                                           | none     |
| `attributes` | mapping                                                                                        |          |

### OpenPlace

Where a flow is when the run starts. `waiting` is how long it has waited at `task`, and `in_service` how long its service has gone on, as seconds or a duration; one with neither begins the task. `unit` is the named unit that serves it. `args` are the names the flow reads as `arg.<name>`. `branches` gives the place of each child flow that the task waits for: `done`, or a place of its own, and a list of them for a branch with `each`.

| Key          | Type                                                                                           | Default  |
| ------------ | ---------------------------------------------------------------------------------------------- | -------- |
| `task`       | text                                                                                           | required |
| `waiting`    | number or Duration                                                                             | none     |
| `in_service` | number or Duration                                                                             | none     |
| `unit`       | text                                                                                           | none     |
| `args`       | mapping                                                                                        | none     |
| `branches`   | mapping of names to text or [OpenPlace](#openplace) or list of text or [OpenPlace](#openplace) | none     |

## decisions

Type: mapping of names to [KafkaDecision](#kafkadecision) or [PythonDecision](#pythondecision) or [LogDecision](#logdecision). Optional.

### KafkaDecision

A `decisions` entry that a program answers over two Kafka topics.

Each request is a JSON message on `request_topic` with `id`, `key`, `visit`, `task`, `sim_ts` and `send`. The program writes `{"id": ..., "value": ...}` to `answer_topic`. `config` holds further settings of the Kafka clients, such as `security_protocol`.

| Key                 | Type    | Default  |
| ------------------- | ------- | -------- |
| `type`              | text    | required |
| `bootstrap_servers` | text    | required |
| `request_topic`     | text    | required |
| `answer_topic`      | text    | required |
| `topic_policy`      | None    | none     |
| `wait_limit`        | number  | `60.0`   |
| `config`            | mapping |          |

### PythonDecision

A `decisions` entry that a Python function answers.

The function takes the request, a mapping with `id`, `key`, `visit`, `task`, `sim_ts` and `send`, and returns the answer. It may be an async function. At most `max_in_flight` calls run at once.

| Key             | Type              | Default  |
| --------------- | ----------------- | -------- |
| `type`          | text              | required |
| `function`      | !python reference | required |
| `max_in_flight` | integer           | `1`      |
| `wait_limit`    | number            | `60.0`   |

### LogDecision

A `decisions` entry that repeats the decisions of an earlier run.

`path` is a JSONL or Parquet file of that run's events, or a folder of them. Each decision is found by the entity's key, the task and the visit, and comes after the same delay.

| Key    | Type | Default  |
| ------ | ---- | -------- |
| `type` | text | required |
| `path` | text | required |

## ingress

Type: list of [Connector](#ingress). Optional.

An `ingress` entry, with the arrival its messages start entities of.

`arrival` names an arrival with a `stream`. Each message of the connector then starts an entity of that arrival, and its fields become the entity's attributes. Without it each message is a parameter change. `Kafka`, `Redis` and a `!python` class that takes an `arrival` argument accept it.

| Key       | Type                            | Default  |
| --------- | ------------------------------- | -------- |
| `type`    | short name or !python reference | required |
| `config`  | mapping                         |          |
| `arrival` | text                            | none     |

## egress

Type: list of [EgressConnector](#egress). Optional.

An `egress` entry, with the per-provider options of `add_egress`.

`when` is `history`, `live`, `events`, `telemetry`, `labels`, `trace`, a mapping `{expr: ...}` or a `!python` function taking one record. `history` sends the records stamped before `simulation.go_live_at`, and `live` sends the records stamped at or after it. `events` sends the event records and `telemetry` the telemetry records. `labels` sends the ground-truth records of scenario steps with a `record`, and nothing else. `trace` sends the records of `stats.trace`, one for each event the environment processes, and nothing else; no other entry receives them.

`envelope: false` makes the entry plain output: the sink writes each event's value without the record around it (`stream_type`, `sim_ts`, `timestamp`, `key`, `task` and `instance`), and it receives no telemetry record and no `queued` or `started` record of a task. A Kafka sink sends a null value as a tombstone, a message with the record's key and a null value, and sends any other value that is not a mapping as JSON. A Redis sink sends a value that is not a mapping as JSON, null included. A storage, Iceberg or PostgreSQL sink skips it, with one warning. The message key of Kafka stays the record's key, and a `topic_router` still receives the whole record. Ground-truth records of a `when: labels` entry are not affected.

`faults` makes the entry receive some records late, more than once, damaged or not at all. `name` is the entry's name in the paths of its faults.

| Key              | Type                                                                                                                | Default  |
| ---------------- | ------------------------------------------------------------------------------------------------------------------- | -------- |
| `type`           | short name or !python reference                                                                                     | required |
| `config`         | mapping                                                                                                             |          |
| `when`           | `history` or `live` or `events` or `telemetry` or `labels` or `trace` or [WhenExpr](#whenexpr) or !python reference | none     |
| `envelope`       | boolean                                                                                                             | `true`   |
| `name`           | text                                                                                                                | none     |
| `faults`         | [DeliveryFaults](#deliveryfaults)                                                                                   | none     |
| `batch_size`     | integer                                                                                                             | none     |
| `flush_interval` | number                                                                                                              | none     |

### WhenExpr

An egress `when` written as an expression: `when: {expr: <expression>}`.

The expression reads the record the sink is offered: `record.stream_type` (`event` or `telemetry`), `record.key`, `record.task` and `record.value.<field>`. A name the record lacks reads as None, so `record.value.event_type == 'order_packed'` is false for a telemetry record and for an event without that field. The sink receives the record when the expression is true. An expression that fails on a record, such as `record.value.amount > 100` on a record whose value has no `amount`, fails the run.

| Key    | Type | Default  |
| ------ | ---- | -------- |
| `expr` | text | required |

### DeliveryFaults

The `faults` of an `egress` entry: records its sink receives late, more than once, damaged or not at all, while the other sinks receive every record once.

Each record gets one outcome at most, so the rates add up to 1 or less. Each rate is also the registry path `<sim_id>.faults.<name>.<fault>.rate`, where `<name>` is the entry's `name`, or its position from 0, so a scenario step can switch a fault on and off. Each change of a rate is a ground-truth record. `where` is an expression that reads the record, as `when: {expr: ...}` does, and limits the faults to the records it is true for. `streams` names the kinds of record that can be faulted, `event` when it is not given. The counters `system.faults.<name>.<counter>` are published every `report_interval`.

| Key               | Type                           | Default     |
| ----------------- | ------------------------------ | ----------- |
| `drop`            | [DropFault](#dropfault)        | none        |
| `repeat`          | [RepeatFault](#repeatfault)    | none        |
| `delay`           | [TimedFault](#timedfault)      | none        |
| `null_field`      | [NullFault](#nullfault)        | none        |
| `shift_time`      | [TimedFault](#timedfault)      | none        |
| `change_value`    | [ChangeFault](#changefault)    | none        |
| `where`           | text                           | none        |
| `streams`         | list of `event` or `telemetry` | `["event"]` |
| `report_interval` | integer or number or Duration  | `60`        |

### DropFault

Records that never arrive: `rate` is their share, from 0 to 1.

| Key    | Type   | Default  |
| ------ | ------ | -------- |
| `rate` | number | required |

### RepeatFault

Records that arrive more than once: `rate` is their share, from 0 to 1, and `times` how many extra copies of each arrive.

| Key     | Type    | Default  |
| ------- | ------- | -------- |
| `rate`  | number  | required |
| `times` | integer | `1`      |

### TimedFault

Records that arrive late, under `delay`, or with a wrong `timestamp`, under `shift_time`: `rate` is their share, from 0 to 1, and `seconds` a number, a duration or a generator.

| Key       | Type   | Default  |
| --------- | ------ | -------- |
| `rate`    | number | required |
| `seconds` | Value  | required |

### NullFault

Records that arrive with `fields` of their value set to null: `rate` is their share, from 0 to 1.

| Key      | Type         | Default  |
| -------- | ------------ | -------- |
| `rate`   | number       | required |
| `fields` | list of text | required |

### ChangeFault

Records followed by a second one with the same key and other `fields`, each a constant or a generator: `rate` is their share, from 0 to 1.

| Key      | Type                      | Default  |
| -------- | ------------------------- | -------- |
| `rate`   | number                    | required |
| `fields` | mapping of names to Value | required |

## batching

Type: [Batching](#batching). Optional.

The `batching` section: the arguments of `with_batching`.

| Key                   | Type    | Default  |
| --------------------- | ------- | -------- |
| `batch_size`          | integer | required |
| `flush_interval`      | number  | required |
| `max_queued_batches`  | integer | none     |
| `drain_stall_seconds` | number  | none     |

## stats

Type: [Stats](#stats) or level name. Optional.

The `stats` section: the built-in statistics level and how often to publish.

Written as a level alone (`stats: basic`) or as a mapping (`stats: {level: all, interval: 60}`). The interval is in seconds or a duration such as `5 min`. A mapping needs a `level`, unless it sets only `trace`, when the level is `none`. `on_change: true` also publishes a resource's readings at each `request` and `release` call on it, so it needs a level above `none`. `trace: true` publishes one record for each event the environment processes, of the kind `trace`, to the egress entries with `when: trace`.

| Key         | Type                                                 | Default |
| ----------- | ---------------------------------------------------- | ------- |
| `level`     | `none` or `minimal` or `basic` or `typical` or `all` |         |
| `interval`  | integer or number or Duration                        | `10.0`  |
| `on_change` | boolean                                              | `false` |
| `trace`     | boolean                                              | `false` |

## run

Type: mapping. Optional.

The `run` section.

`before` lists `!python` functions called with no arguments before the run starts, for setup such as creating topics or tables. `stop` ends the run before `until` at the next firing of a signal, `{signal: name}`, or when a condition first holds, `{condition: ...}`. `drain`, `true` or `{limit: 1 h}`, stops the arrivals at `until` and runs on until no entity is left in the model.

`segments` runs the model in parts and publishes a reading after each, as a SimPy program that calls `env.run(until=...)` in a loop does: a list of `RunSegment`, or `{every: <time>}` for equal parts up to `until`. `steps: true` publishes `system.simulation.step`, `{step, now, peek}`, after each model event, as a loop of `env.step()` and `env.peek()` reads them. `sync: true` calls `env.sync()` as the run starts. A run with no `until` ends when no model event is left, except that a list of segments with no `until` whose last entry has an `until` or a `stop` ends there, as a SimPy program that stops calling `env.run` does; a last entry `{}` runs to the end.

| Key                    | Type                                                               | Default  |
| ---------------------- | ------------------------------------------------------------------ | -------- |
| `until`                | integer or number or Duration                                      | none     |
| `before`               | list of !python reference                                          |          |
| `stop`                 | mapping                                                            | none     |
| `drain`                | boolean or [Drain](#drain)                                         | `false`  |
| `on_unhandled_failure` | `stop` or `continue`                                               | `"stop"` |
| `segments`             | list of [RunSegment](#runsegment) or [SegmentEvery](#segmentevery) | none     |
| `steps`                | boolean                                                            | `false`  |
| `sync`                 | boolean                                                            | `false`  |

### Drain

A `run.drain` mapping: the longest a drain may run after `until`.

| Key     | Type               | Default |
| ------- | ------------------ | ------- |
| `limit` | number or Duration | none    |

### RunSegment

A `run.segments` entry: the run goes on to `until` or to `stop`, then waits for the next entry.

An entry has at most one of `until` and `stop`; `{}` runs to the end. After the segment stops, `look` names a task whose new entity reads the model before any event at the stop time runs, and `sync` re-anchors the wall clock at the start of the segment. A record at `system.simulation.segment` reports `index`, `now` and `peek` (null when no model event is left) as the segment ends.

| Key     | Type                                  | Default |
| ------- | ------------------------------------- | ------- |
| `until` | integer or number or text or Duration | none    |
| `stop`  | mapping                               | none    |
| `look`  | text                                  | none    |
| `sync`  | boolean                               | `false` |

### SegmentEvery

`run.segments: {every: 10 s}`: a segment every `every` seconds up to `run.until`.

| Key     | Type                                  | Default  |
| ------- | ------------------------------------- | -------- |
| `every` | integer or number or text or Duration | required |

## tests

Type: list of [BlueprintTest](#tests). Optional.

A `tests` entry: the statistics a model must give at one seed, checked by `desflow test`.

`expect` maps a statistic name, as `measures` in an experiment file names it (`tasks.pack_order.finished`), to the number it must have, or to `{value, within}` for a tolerance. A number is compared exactly. `seed` defaults to the file's `simulation.random_seed` and `until` to `run.until`. The entry runs the model once, unpaced, with no ingress and no egress, so a test contacts no service.

A test states the measures at one seed in one version of desflow. A new release may draw its random numbers differently, so a test does not promise that exact seeded records or values stay the same across versions; run `desflow test --fix` to write the new values and read them before you keep them.

| Key      | Type                                                                       | Default  |
| -------- | -------------------------------------------------------------------------- | -------- |
| `name`   | text                                                                       | required |
| `seed`   | integer                                                                    | none     |
| `until`  | integer or number or text or Duration                                      | none     |
| `expect` | mapping of names to [ExpectedWithin](#expectedwithin) or integer or number |          |

### ExpectedWithin

An `expect` value with a tolerance: the measured statistic passes when it is within `within` of `value`, in absolute terms. Use it for a value whose last digits change with the platform's floating point.

| Key      | Type              | Default  |
| -------- | ----------------- | -------- |
| `value`  | integer or number | required |
| `within` | integer or number | required |

## pattern

Type: [Pattern](#pattern). Optional.

The `pattern` block: what a program or an AI agent reads to find a simulation on the server, and the parameters that it may change.

`adjustable` maps a registry path to its limits. A path that is not listed cannot be changed through the server's MCP tools. The pages and the REST API still change every parameter.

| Key           | Type                                          | Default  |
| ------------- | --------------------------------------------- | -------- |
| `description` | text                                          | required |
| `tags`        | list of text                                  |          |
| `adjustable`  | mapping of names to [Adjustable](#adjustable) |          |

### Adjustable

What an agent may do with one parameter. `min` and `max` hold for a value that a run starts with and for a live change, `max_step` and `pace` for a live change.

`max_step` is the most that one change moves a number. `pace` is the real time, in seconds or as a duration, before the same parameter can be changed again.

| Key        | Type               | Default |
| ---------- | ------------------ | ------- |
| `min`      | integer or number  | none    |
| `max`      | integer or number  | none    |
| `max_step` | integer or number  | none    |
| `pace`     | number or Duration | `1.0`   |
| `unit`     | text               | none    |

## evaluation

Type: [Evaluation](#evaluation). Optional.

The `evaluation` block: a task for an AI agent, with faults that the server plants without saying so, and how the answer is scored.

`faults` maps a name to a fault. The seed decides which one is planted and when, and `no_fault` is the share of the evaluations with none. The agent may make `max_calls` calls, and an evaluation without a call for `idle` of real time ends.

| Key         | Type                                | Default  |
| ----------- | ----------------------------------- | -------- |
| `task`      | text                                | required |
| `until`     | number or Duration                  | none     |
| `faults`    | mapping of names to [Fault](#fault) | required |
| `no_fault`  | number                              | `0.0`    |
| `goal`      | [Goal](#goal)                       | none     |
| `max_calls` | integer                             | `200`    |
| `idle`      | number or Duration                  | `3600.0` |

### Fault

A fault: the `steps` that are all applied at the time `at`, counted from the start of the run. `at` is a time, or `{gen: uniform, low: ..., high: ...}`.

| Key     | Type                                          | Default  |
| ------- | --------------------------------------------- | -------- |
| `steps` | list of [FaultStep](#faultstep)               | required |
| `at`    | [FaultTime](#faulttime) or number or Duration | required |

### FaultStep

One change that a fault makes: the registry `path`, its new `value`, and a `key` for one entry of a mapping, as in a `scenario` step.

| Key     | Type      | Default  |
| ------- | --------- | -------- |
| `path`  | text      | required |
| `value` | any value | required |
| `key`   | text      | none     |

### FaultTime

A time drawn evenly between `low` and `high`, with the seed of the evaluation.

| Key    | Type               | Default  |
| ------ | ------------------ | -------- |
| `gen`  | text               | required |
| `low`  | number or Duration | required |
| `high` | number or Duration | required |

### Goal

What the model must reach after the answer: a `measure`, such as `tasks.pack_order.wait_mean`, that is at most `max`, at least `min`, or both. The statistics start again when the agent has answered.

| Key       | Type              | Default  |
| --------- | ----------------- | -------- |
| `measure` | text              | required |
| `min`     | integer or number | none     |
| `max`     | integer or number | none     |

## Generators

A value place takes a constant or a generator: a mapping with a `gen` key that names its kind. `null_rate`, `unique`, `omit_rate` and `omit_when` go on any kind.

The [Generators](https://jaehyeon.me/desflow/latest/generators/index.md) section has a page for each kind, with its keys, an example and its JSON Schema.
