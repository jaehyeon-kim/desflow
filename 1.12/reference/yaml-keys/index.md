# YAML Keys

Every key that a blueprint file takes, and what it does. The page is generated from the JSON Schema that ships with desflow. [YAML Blueprints](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/yaml-blueprints/index.md) explains how a file is read. [Set Up Your Editor](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/set-up-your-editor/index.md) shows how to have your editor complete and check these keys as you type.

Each section below is a top-level key. A table lists the keys that an entry of it takes, and a section follows for each entry nested in it. **Exact rules** opens the details, such as which keys cannot stand together.

Where a value is a number, a whole number, `true` or `false`, or one of a fixed set of names, a `${VAR}` or `${VAR:-default}` reference is also accepted, and a number can also be written in quotes, such as `'1000'`. A duration such as `5 min` is accepted where the type says Duration.

A key typed `Value` takes a constant or a generator, and `Generator` is the generator part of a type: a mapping with a `gen` key that names its kind, such as `{gen: integer, bounds: [1, 6]}`. [What a Generator Is](https://jaehyeon.me/desflow/latest/generators/#what-a-generator-is) explains both.

## simulation

How the run is set up, such as its name, its speed and its seed.

Type: mapping. Required.

| Key                  | What it does                                                                     | Type                                      | Default  |
| -------------------- | -------------------------------------------------------------------------------- | ----------------------------------------- | -------- |
| `sim_id`             | the name of the model, and the first part of every registry path                 | text                                      | required |
| `factor`             | real seconds for one simulated second: `1` is real time, `0` as fast as possible | number                                    | `1.0`    |
| `random_seed`        | the seed of every random draw. The same seed gives the same run                  | integer                                   | none     |
| `timezone`           | the time zone of the times, such as `Australia/Sydney`                           | text                                      | none     |
| `logical_start_time` | the date and time that simulation time 0 stands for                              | Time                                      | none     |
| `go_live_at`         | the moment at which a run that began in the past goes over to real time          | Time                                      | none     |
| `warmup`             | seconds at the start that the statistics leave out                               | integer or number or Duration             | none     |
| `initial_time`       | the simulation time at which the clock starts                                    | integer or number or Duration             | `0.0`    |
| `lag_interval`       | seconds between two readings of how far the run is behind real time              | number or Duration                        | none     |
| `strict`             | `true` stops a run that falls too far behind real time                           | boolean                                   | none     |
| `environment`        | a class of your own for the environment                                          | !python reference                         | none     |
| `log_level`          | how much desflow logs                                                            | `debug` or `info` or `warning` or `error` | none     |

Exact rules

The `simulation` section: the arguments of `SimulationContext`.

`logical_start_time` and `go_live_at` take `now`, a signed duration from now such as `-1d` or `-10m`, an ISO datetime, or a `!python` datetime. Both read the same `now`, the moment the file is validated, so `-10m` and `now` are exactly ten minutes apart. `now` and a time without an offset are read in `timezone`, an IANA name, UTC by default.

`strict` makes a step raise `RuntimeError` when the run is more than `factor` seconds behind the wall clock, as SimPy's real-time environment does. Left unset it is true for a paced run or one with `go_live_at`, and false at `factor: 0` with no `go_live_at`. At `factor: 0`, `strict: true` raises once the wall clock has moved, as SimPy's does. `environment` is a subclass of `DynamicRealtimeEnvironment` the run is built on. `log_level` sets how much desflow logs: the level of the `desflow` logger, set when the context is built. `desflow run --log-level` overrides it, and the other commands log at WARNING whatever it says.

## resources

What the work needs and has to wait for, such as packers.

Type: mapping of names to [Resource](#resources). Optional.

| Key           | What it does                                                             | Type                                                                         | Default  |
| ------------- | ------------------------------------------------------------------------ | ---------------------------------------------------------------------------- | -------- |
| `current_cap` | how many units there are                                                 | integer or number or text                                                    | none     |
| `max_cap`     | the most units that a change can give it                                 | integer or number or text                                                    | none     |
| `units`       | named units, such as the workers of a team, in place of `current_cap`    | mapping of names to [UnitSpec](#unitspec)                                    | none     |
| `choose`      | which free unit takes the next request                                   | `longest_idle` or `in_order` or `fastest` or `least_busy` or `fewest_skills` | none     |
| `queue`       | who is served first                                                      | text or [QueueRule](#queuerule)                                              | `"fifo"` |
| `preempt`     | `true` lets an urgent request take a unit from a less urgent task        | boolean or [PreemptRule](#preemptrule)                                       | `false`  |
| `queue_limit` | how many may wait. One more is turned away                               | integer                                                                      | none     |
| `type`        | a class of your own, as `!python module.Class`                           | !python reference                                                            | none     |
| `breakdown`   | how often it fails, and how long a repair takes                          | [Breakdown](#breakdown)                                                      | none     |
| `family`      | `true` makes one for each key, in place of a single one                  | boolean                                                                      | `false`  |
| `members`     | how many of a family exist at the start, with the keys 0, 1, 2 and so on | Generator or integer or text                                                 | none     |

Exact rules

A `resources` entry: its capacity, the order its queue is served in, whether a request of a lower priority value preempts a user, how many requests may wait, the class it is built from, and how it breaks down.

`current_cap` defaults to 1 and `max_cap` to `current_cap`, so `{}` is a resource of one unit. `.inf` makes a resource with no limit. `type` is a `!python` subclass of `ResourceBase`. `queue` is `fifo`, `lifo`, `priority`, or a `{rank, ties}` rule that ranks each request by an expression; `preempt` is true or false, or a `{when, victim}` rule, and needs `queue: priority` or a rank. `queue_limit` is also the registry path `<sim_id>.resources.<name>.queue_limit`, so a scenario, an `on:` entry or an ingress message can change it: the new limit applies from the next request and removes nobody who waits, and `null` is no limit.

`family: true` makes the entry a family: one resource for each key, made from this entry. `members` is a count place read once when the run is built, for the keys 0 to n - 1; without it the family starts empty. A task names a member with `{of: <family>, key: <expression>}`, and a member is made at its first use. In a family, `current_cap` and `max_cap` may be expression text, read once when a member is made.

`units` gives each unit a name, such as the workers of a team, in place of `current_cap` and `max_cap`: the capacity is the number of units on duty. `choose` says which free unit takes the next request: `longest_idle` (the default), `in_order`, the first as written, `fastest`, `least_busy`, the smallest share of its time on duty at work, or `fewest_skills`, which keeps the units that can do most free. Equal units go by the longest idle. Expressions read the unit that serves the task as `unit.name` and `unit.speed`.

### UnitSpec

One entry of a resource's `units`: how fast the unit works, and whether it takes work.

| Key       | What it does                                   | Type         | Default |
| --------- | ---------------------------------------------- | ------------ | ------- |
| `speed`   | how fast it works: `2` halves the service time | number       | `1.0`   |
| `on_duty` | `false` while it takes no work                 | boolean      | `true`  |
| `skills`  | what it can do. Without it, everything         | list of text | none    |

Exact rules

`speed` divides the service time of the task that the unit serves, and is above 0. A unit with `on_duty: false` takes no work until a scenario step, an `on:` entry or an ingress message sets it to true. `skills` lists what it can do: a task with a `skill` is served only by a unit that has it. A unit without `skills` does everything.

### QueueRule

A `queue` of a resource, or a `get_queue` or `put_queue` of a store or container, written as a rank: `rank` is an expression read once as each request, get or put is made, in the scope of the task that makes it, and the lowest rank is served first.

| Key    | What it does                                    | Type             | Default  |
| ------ | ----------------------------------------------- | ---------------- | -------- |
| `rank` | an expression. The lowest value is served first | text             | required |
| `ties` | `fifo` or `lifo`, for equal ranks               | `fifo` or `lifo` | `"fifo"` |

Exact rules

`ties` orders equal ranks: `fifo` (the default) serves the oldest first and `lifo` the latest first. On a resource, `ties` orders the queue only: it changes neither a request's key nor who preempts.

### PreemptRule

A `preempt` of a resource written as a rule.

| Key      | What it does                                                    | Type | Default |
| -------- | --------------------------------------------------------------- | ---- | ------- |
| `when`   | a condition: the request takes the unit when it holds           | text | none    |
| `victim` | an expression: the holder with the highest value loses the unit | text | none    |

Exact rules

`when` is tested when a request finds no free unit, and the request takes the unit if it holds. `victim` gives each holder a value, and the holder with the highest value is the one `when` is tested on, the first granted among equals. Both read `request.rank`, `request.time`, `request.preempt` and `request.key`, and `holder.rank`, `holder.time`, `holder.preempt`, `holder.key`, `holder.since` and `holder.attr.<name>`, and the run's own names, `t`, `users.`, `queue.`, `level.` and `registry[...]`. With neither, the rule is SimPy's: the holder whose key sorts last is taken when it sorts after the request's.

### Breakdown

A resource's `breakdown`: the time to each failure, the repair time, whether the tasks being served are interrupted or finish, and which time the time to failure counts.

| Key               | What it does                                                 | Type                      | Default       |
| ----------------- | ------------------------------------------------------------ | ------------------------- | ------------- |
| `time_to_failure` | the time until it fails                                      | [Distribution](#services) | required      |
| `repair`          | how long the repair takes                                    | [Distribution](#services) | required      |
| `work`            | whether the task in service is interrupted or finishes first | `interrupt` or `finish`   | `"interrupt"` |
| `clock`           | `calendar` counts all time, `busy` only the time in use      | `calendar` or `busy`      | `"calendar"`  |

Exact rules

`clock: calendar` (the default) counts it from the start or the last repair, busy or idle. `clock: busy` counts it only while the resource holds at least one unit; a time to failure of 0 then fails at the grant.

## containers

Stock that is an amount, such as litres of fuel.

Type: mapping of names to [Container](#containers). Optional.

| Key           | What it does                                                             | Type                         | Default |
| ------------- | ------------------------------------------------------------------------ | ---------------------------- | ------- |
| `current_cap` | how much it holds at most                                                | integer or number or text    | none    |
| `max_cap`     | the most that a change can raise `current_cap` to                        | integer or number or text    | none    |
| `level`       | how much is in it at the start                                           | integer or number or text    | `0`     |
| `type`        | a class of your own, as `!python module.Class`                           | !python reference            | none    |
| `get_queue`   | which waiting `get` is served first                                      | [QueueRule](#queuerule)      | none    |
| `put_queue`   | which waiting `put` is served first                                      | [QueueRule](#queuerule)      | none    |
| `family`      | `true` makes one for each key, in place of a single one                  | boolean                      | `false` |
| `members`     | how many of a family exist at the start, with the keys 0, 1, 2 and so on | Generator or integer or text | none    |

Exact rules

A `containers` entry: its capacity, the largest level, its starting level and the class it is built from.

`current_cap` defaults to `max_cap`, and with neither the container has no limit; `.inf` is no limit too. `max_cap` defaults to `current_cap`. `type` is a `!python` subclass of `ContainerBase`. `get_queue` and `put_queue` rank the waiting gets and puts by an expression, as a resource's `queue` ranks its requests; they are not allowed with `type`. With `family: true` the entry is a family of containers, as for a resource, and `current_cap`, `max_cap` and `level` may be expression text.

## stores

Stock whose items differ from each other, such as parcels.

Type: mapping of names to [Store](#stores). Optional.

| Key           | What it does                                                             | Type                         | Default |
| ------------- | ------------------------------------------------------------------------ | ---------------------------- | ------- |
| `current_cap` | how many items it holds at most                                          | integer or number or text    | none    |
| `max_cap`     | the most that a change can raise `current_cap` to                        | integer or number or text    | none    |
| `priority`    | `true` gives out the item with the lowest priority value first           | boolean                      | `false` |
| `items`       | the items in it at the start                                             | list of Value                |         |
| `type`        | a class of your own, as `!python module.Class`                           | !python reference            | none    |
| `get_queue`   | which waiting `get` is served first                                      | [QueueRule](#queuerule)      | none    |
| `put_queue`   | which waiting `put` is served first                                      | [QueueRule](#queuerule)      | none    |
| `family`      | `true` makes one for each key, in place of a single one                  | boolean                      | `false` |
| `members`     | how many of a family exist at the start, with the keys 0, 1, 2 and so on | Generator or integer or text | none    |

Exact rules

A `stores` entry: how many items it holds, whether it serves by priority, the items it holds when the run starts, and the class it is built from.

`current_cap` defaults to `max_cap`, and with neither the store has no limit; `.inf` is no limit too. `max_cap` defaults to `current_cap`. A capacity is a whole number or `.inf`. `items` are returned in the order given; a priority store's items are `[priority, item]` pairs. `type` is a `!python` subclass of `StoreBase`, which sets its own order, so it cannot be given with `priority`. An item is a constant or a `{gen: ...}` generator, drawn once when the run starts. `get_queue` and `put_queue` rank the waiting gets and puts by an expression, as a resource's `queue` ranks its requests; `priority` still ranks the items. They are not allowed with `type`. With `family: true` the entry is a family of stores, as for a resource, each member made with the `items` given.

## services

How long each kind of work takes. [Choose a Distribution](https://jaehyeon.me/desflow/latest/build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution) shows which family takes which of the parameters below.

Type: mapping of names to [Distribution](#services). Optional.

| Key       | What it does                                            | Type                                  | Default  |
| --------- | ------------------------------------------------------- | ------------------------------------- | -------- |
| `dist`    | the family, such as `exponential`                       | text                                  | required |
| `rate`    | arrivals or services each second, for `exponential`     | integer or number                     | none     |
| `mean`    | the average                                             | integer or number or Duration         | none     |
| `std`     | the standard deviation                                  | integer or number or Duration         | none     |
| `low`     | the lowest value                                        | integer or number or Duration         | none     |
| `value`   | the value of a `constant`                               | integer or number or Duration         | none     |
| `high`    | the highest value                                       | integer or number or Duration         | none     |
| `mode`    | the most likely value, for `triangular`                 | integer or number or Duration         | none     |
| `shape`   | the shape, for `gamma` and `weibull`                    | integer or number                     | none     |
| `scale`   | the scale, for `gamma` and `weibull`                    | integer or number or Duration         | none     |
| `values`  | the values to draw from, for `empirical`                | list of integer or number or Duration | none     |
| `weights` | how often each of `values` comes, for `empirical`       | list of number                        | none     |
| `edges`   | the borders of the bins of a histogram, for `empirical` | list of number or Duration            | none     |
| `counts`  | how many values fell in each bin, for `empirical`       | list of number                        | none     |
| `p`       | the chance of success on each try, for `geometric`      | integer or number                     | none     |

Exact rules

A `services` entry: a distribution family and its parameters.

Time-valued parameters (`mean`, `std`, `low`, `mode`, `high`, `scale`, `value`, and an `empirical`'s `values` and `edges`) take seconds or a duration such as `5 min`; `rate` is a number per second. An `exponential` takes `mean`, the average gap, in place of `rate`, and its registry path is still `rate`, 1 / `mean`.

## arrivals

What comes into the model, how often, and which task it starts.

Type: mapping of names to [Arrival](#arrivals). Optional.

| Key          | What it does                                                                         | Type                                                                     | Default  |
| ------------ | ------------------------------------------------------------------------------------ | ------------------------------------------------------------------------ | -------- |
| `dist`       | the family, such as `exponential`                                                    | text                                                                     | none     |
| `rate`       | arrivals or services each second, for `exponential`                                  | integer or number                                                        | none     |
| `mean`       | the average                                                                          | integer or number or Duration                                            | none     |
| `std`        | the standard deviation                                                               | integer or number or Duration                                            | none     |
| `low`        | the lowest value                                                                     | integer or number or Duration                                            | none     |
| `value`      | the value of a `constant`                                                            | integer or number or Duration                                            | none     |
| `high`       | the highest value                                                                    | integer or number or Duration                                            | none     |
| `mode`       | the most likely value, for `triangular`                                              | integer or number or Duration                                            | none     |
| `shape`      | the shape, for `gamma` and `weibull`                                                 | integer or number                                                        | none     |
| `scale`      | the scale, for `gamma` and `weibull`                                                 | integer or number or Duration                                            | none     |
| `values`     | the values to draw from, for `empirical`                                             | list of integer or number or Duration                                    | none     |
| `weights`    | how often each of `values` comes, for `empirical`                                    | list of number                                                           | none     |
| `edges`      | the borders of the bins of a histogram, for `empirical`                              | list of number or Duration                                               | none     |
| `counts`     | how many values fell in each bin, for `empirical`                                    | list of number                                                           | none     |
| `p`          | the chance of success on each try, for `geometric`                                   | integer or number                                                        | none     |
| `replay`     | rows of a file or a query, each one arrival at its time                              | [Replay](#replay)                                                        | none     |
| `stream`     | messages of an `ingress` entry, each one arrival                                     | [Stream](#stream)                                                        | none     |
| `gap`        | the time to the next arrival, as a number, an expression or a generator              | Generator or integer or number or text or Duration or expression         | none     |
| `first_at`   | when the first one comes                                                             | integer or number or Duration                                            | none     |
| `count`      | how many entities there are, each of which comes again and again                     | Generator or integer or text                                             | none     |
| `keys`       | the names of those entities, in place of `count`                                     | list of integer or text or mapping of names to mapping of names to Value | none     |
| `key`        | the key of each entity, in place of `orders-1`, `orders-2`                           | Value                                                                    | none     |
| `vars`       | values drawn once for each entity, which its key and attributes can use              | mapping of names to Value                                                |          |
| `stagger`    | the time between the first starts of two entities, with `count` or `keys`            | Generator or integer or number or text or Duration or expression         | `0`      |
| `max_events` | how many arrivals there are in all                                                   | Generator or integer or text                                             | none     |
| `spawn`      | the task that each one starts                                                        | text                                                                     | none     |
| `attributes` | what each entity carries, such as its size                                           | mapping of names to Value                                                |          |
| `group`      | how many entities come together                                                      | Generator or integer or text                                             | `1`      |
| `active`     | `false` starts the run with the arrivals switched off                                | boolean                                                                  | `true`   |
| `off_mode`   | what switching off does: `drop` loses the arrivals, `restart` begins a new gap later | `drop` or `restart`                                                      | `"drop"` |
| `initial`    | how many entities are there at the start                                             | integer                                                                  | `0`      |

Exact rules

An `arrivals` entry: a distribution, or a `replay` of recorded rows, the task it spawns, and the attributes each entity it starts carries.

File order is creation order: arrivals are made in the order they are written, then the `processes`. Events due at one time run in the order they were scheduled, so this order decides only ties between first due times.

An `attributes` value is a constant or a `{gen: ...}` generator, drawn once for each entity when it starts, in the order the entities are made. A mapping with a `gen` key is a generator; `{gen: literal, value: ...}` keeps a mapping as data.

The entities come from exactly one of `dist`, `replay`, `stream` or `gap`. A `replay` with `on_end: switch` is written beside the `dist` or the `stream` that follows its last row. `gap` is a number of seconds, a duration such as `5 min`, an expression or a generator, read at the start of each gap, so a gap may read `registry[...]`, `level.<name>` and `t`. `first_at` is the simulation time of the first arrival, which waits for it in place of a gap; the gaps after it follow. A time already past arrives at once. `max_events` is how many times the arrival starts its task, in all: the arrival stops after the last, and its last start draws no further gap. A start whose key belongs to an entity of the arrival that is still running is skipped with a warning and counts as one.

`group` is how many entities one arrival starts, a count place read once at each arrival, after the gap: 0 or less starts nobody and the next gap still runs, and a dropped or empty arrival uses no key number. `initial` creates that many entities when the run is built, after the arrival's source starts and in file order, with the arrival's keys, and an arrival with `initial` alone needs no `dist`, `replay`, `stream` or `gap`. `active: false` makes a source that starts off, and a task, an `on:` entry or a scenario step turns it on or off with `activate` and `deactivate`. With `off_mode: drop`, the default, the clock keeps running and an arrival while off starts nobody. With `restart` the pending arrival is dropped when the source goes off and `activate` starts a full new gap. An action on a source already in that state does nothing, and an arrival that falls at the instant of an action whose event comes first is dropped.

`count` makes that many entities, each with a loop of its own: it starts its task after each gap, `first_at` is the time of its first start, and `max_events` is how many times each entity starts. `keys` is a list of keys instead, one entity for each, and gives the number. `keys` may also be a mapping of each key to its own attributes, fixed values or generators, which are merged over the arrival's `attributes`: a key's value wins, and a key's generator draws from a sequence of its own. `stagger` is the time between the starts of two entities, read after each one. `key` is a value place read once for each entity, for its key; `vars` are named values read once for each entity before its attributes and key, which read them as bare names. Every one of these places reads the run only: `attr` is refused in them, because the entity has none yet. The `key` of a replay or a stream is the exception: it reads the row's or the message's fields, as in `key: {gen: attr, name: order_id}`. `count` has no argument of `add_arrival`; `max_events` and `vars` do. `count`, `keys`, `first_at` and `stagger` do not apply to a replay or a stream. `count`, `keys`, `max_events` and `stagger` set how the arrival starts its task, so each needs `spawn`; `stagger` also needs `count` or `keys`. `key`, `vars`, `gap` and `first_at` are read by `wait_for_arrival` too, so an arrival without `spawn` may carry them.

### Replay

An arrival's `replay`: recorded rows, each one arrival at its time.

| Key          | What it does                                              | Type                                       | Default   |
| ------------ | --------------------------------------------------------- | ------------------------------------------ | --------- |
| `path`       | a CSV or Parquet file                                     | text                                       | `""`      |
| `filesystem` | the object storage that holds the file                    | mapping                                    | none      |
| `query`      | a PostgreSQL query, in place of `path`                    | text                                       | none      |
| `dsn`        | the connection string for `query`                         | text                                       | none      |
| `time`       | the column that holds the times                           | text                                       | `"time"`  |
| `unit`       | the unit of the times, or `timestamp` for a date and time | `ms` or `s` or `min` or `h` or `timestamp` | `"s"`     |
| `fields`     | the columns that each entity carries, or `all`            | text or list of text                       | `"all"`   |
| `on_invalid` | what to do with a row without a valid time                | `error` or `skip`                          | `"error"` |
| `fraction`   | the share of the rows to use, from 0 to 1                 | integer or number                          | `1`       |
| `on_end`     | what follows the last row: `stop`, `loop` or `switch`     | `stop` or `loop` or `switch`               | `"stop"`  |

Exact rules

`path` is a CSV or Parquet file, relative to the blueprint, or with `filesystem` a file on object storage: the mapping the storage sinks take, with a `type` of `s3`, `gcs` or `azure`. In place of `path`, `query` is a PostgreSQL query ordered by time and `dsn` the connection string of its database. `time` is the column of times; `unit` `ms`, `s`, `min` or `h` from the start of the run, or `timestamp` for a date and time read from `simulation.logical_start_time`; `fields` the columns each entity carries, or `all`; `on_invalid` `error` or `skip` for a row with no valid time.

`fraction` keeps each row with that probability. `on_end` is what follows the last row: `stop`; `loop`, which starts the rows again; or `switch`, which goes on with the `dist` or the `stream` written beside `replay`.

### Stream

An arrival's `stream`: the messages of the `ingress` entry that names the arrival, each one arrival at the simulation time it is read.

| Key            | What it does                                  | Type                          | Default  |
| -------------- | --------------------------------------------- | ----------------------------- | -------- |
| `fields`       | the fields that each entity carries, or `all` | text or list of text          | `"all"`  |
| `time`         | the field that holds the message's time       | text                          | none     |
| `max_lateness` | how many seconds late a message may be        | integer or number or Duration | `0`      |
| `on_late`      | `keep` or `drop` a message that is later      | `keep` or `drop`              | `"keep"` |

Exact rules

`fields` is the fields each entity carries, or `all`; `time` the field with the message's date and time; `max_lateness` how many seconds a message may be older than the simulation clock before it is late; `on_late` `keep`, which starts an entity for a late message too, or `drop`. The last two need `time`.

## variables

Named values that the run can read and change. An expression reads one as `registry['Shop.variables.<name>']`, and a scenario step or an ingress message changes it.

Type: mapping. Optional.

## signals

Things that happen once or again and again, and that tasks can wait for.

Type: mapping of names to [SignalSpec](#signals) or list of names. Optional.

| Key       | What it does                                                             | Type                         | Default |
| --------- | ------------------------------------------------------------------------ | ---------------------------- | ------- |
| `once`    | `false` lets it fire again                                               | boolean                      | `true`  |
| `on`      | what to do when it fires                                                 | list of [OnEntry](#onentry)  |         |
| `defused` | `true` lets the run go on when it fails and nobody waits for it          | boolean                      | `false` |
| `family`  | `true` makes one for each key, in place of a single one                  | boolean                      | `false` |
| `members` | how many of a family exist at the start, with the keys 0, 1, 2 and so on | Generator or integer or text | none    |

Exact rules

A `signals` entry in the mapping form: `{closing: {once: true, on: [...]}}`.

A signal fires once, as SimPy's `Event` does, unless it says `once: false`, which re-arms it after each firing. `on` lists actions run when the signal fires, as a task's `on` lists actions run when it ends. `defused: true` makes every failure of the signal that no waiter handles go unraised, as a callback's `event.defused = True` does; without it, a one-shot signal's failure with no waiter stops the run under `on_unhandled_failure: stop`. `family: true` makes the entry a family of signals, one for each key, as for a resource; `members` makes the keys 0 to n - 1 when the run is built.

### OnEntry

One entry of an `on:` list: exactly one of a fire, spawn, interrupt or resume action, or a `path` with a `value` as a scenario step sets a registry value.

| Key          | What it does                                            | Type                                | Default |
| ------------ | ------------------------------------------------------- | ----------------------------------- | ------- |
| `fire`       | a signal to fire                                        | [FireAction](#fireaction)           | none    |
| `spawn`      | a task to start as a new entity                         | [SpawnAction](#spawnaction)         | none    |
| `interrupt`  | a task to interrupt                                     | [InterruptAction](#interruptaction) | none    |
| `resume`     | a suspended task to wake                                | [ResumeSpec](#resumespec)           | none    |
| `activate`   | arrivals to switch on                                   | text or list of text                | none    |
| `deactivate` | arrivals to switch off                                  | text or list of text                | none    |
| `path`       | a registry path to set                                  | text                                | none    |
| `value`      | the new value for `path`                                | Value                               | none    |
| `when`       | a condition: the entry is skipped when it does not hold | text                                | none    |

Exact rules

A `value` is a constant or a `{gen: ...}` generator evaluated when the entry runs; a mapping with no `gen` key is data, and a generator nested in it is stored as written. `when` is an expression read when the entry would run: a false result skips the entry, and one that fails is a run failure.

### FireAction

An `on:` fire action: fire `signal` with a `value` (a constant, or a `{gen: ...}` generator evaluated when the action runs; a mapping with no `gen` key is data, and a generator nested in it is stored as written), or with the outcome `from` copies from a signal or a task.

| Key        | What it does                                              | Type                          | Default  |
| ---------- | --------------------------------------------------------- | ----------------------------- | -------- |
| `signal`   | the signal                                                | text or [Ref](#ref)           | required |
| `value`    | a value that the waiting tasks receive                    | Value                         | none     |
| `from`     | a signal or a task whose outcome is passed on             | text                          | none     |
| `urgent`   | `true` fires it before everything else at the same moment | boolean                       | `false`  |
| `after`    | a delay before it fires                                   | integer or number or Duration | none     |
| `priority` | the order among events at the same moment, lowest first   | integer                       | none     |
| `fail`     | `true` makes it fail in place of firing                   | boolean                       | `false`  |
| `defused`  | `true` lets the run go on when nobody handles the failure | boolean                       | `false`  |

Exact rules

`urgent` runs the firing ahead of the other events at its time, `priority` orders it among them (the lowest number first), and `after` delays it, as SimPy's `env.schedule(event, priority, delay)` does. All three need a one-shot signal. `urgent` is priority 0, `priority` is an integer that is 1 when it is left out, and the two are not given together.

`fail: true` fails the signal in place of firing it, as `Event.fail` does, and `value` is the reason; the task that fired goes on. `defused: true` is for a failure that no waiter handles: it does not stop the run, as `event.defused = True` does (`signals.<name>.defused` does the same for every failure of a signal).

### Ref

A name a task computes, where a task names a resource, a store, a container or a signal: `{of: <family>, key: <expression>}` is the member of a family that `key` gives, made when it is first used, and `{of: <family>, lowest: <expression>}` is the member whose value is the lowest, `lowest` being read once for each member as `member.key`, `member.users`, `member.queue`, `member.level`, `member.count`, `member.putters` and `member.getters`.

| Key      | What it does                                             | Type                 | Default  |
| -------- | -------------------------------------------------------- | -------------------- | -------- |
| `of`     | the family, or a list of names                           | text or list of text | required |
| `key`    | an expression that gives the member                      | integer or text      | none     |
| `lowest` | an expression: the member with the lowest value is taken | text                 | none     |

Exact rules

`of` may be a list of declared names, and `key` then gives one of them. A reference takes `key` or `lowest`, not both.

### SpawnAction

A `spawn:` key or an `on:` spawn action: start `task` as a new entity, after an optional delay.

| Key               | What it does                                              | Type                          | Default  |
| ----------------- | --------------------------------------------------------- | ----------------------------- | -------- |
| `task`            | the task that each new entity starts with                 | text                          | required |
| `after`           | a delay before it starts                                  | integer or number or Duration | none     |
| `count`           | how many to start                                         | Generator or integer or text  | `1`      |
| `copy_attributes` | `true` gives each one the attributes of the parent        | boolean                       | `false`  |
| `args`            | values for the new flow, which reads them as `arg.<name>` | mapping of names to Value     | none     |

Exact rules

`count` is how many entities one spawn starts: a whole number, an expression or a generator, read once in the parent's step (0 or less starts none, as `range` gives none). `copy_attributes: true` gives each child a copy of the parent's attributes, one level deep, so a nested mapping stays shared with the parent; `parent` is the parent's key as always. `args` gives each child its local names, read there as `arg.<name>`; each value is read in the parent's step, once for each child. `after` applies to each child.

### InterruptAction

An `interrupt` on a task or a scenario step: interrupt every running instance of `task` whose `where` condition holds, with `cause`, a constant or a `{gen: ...}` generator evaluated at the moment of the interrupt.

| Key      | What it does                                     | Type            | Default |
| -------- | ------------------------------------------------ | --------------- | ------- |
| `task`   | the task whose running instances are interrupted | text            | none    |
| `handle` | the name that `open` gave it                     | text            | none    |
| `index`  | which one of an opened `each` group              | integer or text | none    |
| `where`  | a condition that chooses among them              | text            | none    |
| `cause`  | a value that says why                            | Value           | none    |

Exact rules

A task's own `interrupt` may instead give `handle`, the name of a child flow the task or an earlier task of its flow opened with `open`, and interrupts that one child, as `process.interrupt(cause)` does; it takes no `where`, and it fails the run when the child has ended. A scenario step and an `on:` entry take `task` only.

### ResumeSpec

A `resume`, a task key and an `on:` entry: wakes the instances of `task` that are suspended in a `wait: {suspend: true}`, in the order they suspended, as `event.succeed(value)` wakes the process that waits for the event.

| Key     | What it does                                 | Type                         | Default  |
| ------- | -------------------------------------------- | ---------------------------- | -------- |
| `task`  | the suspended task                           | text                         | required |
| `where` | a condition that chooses among its instances | text                         | none     |
| `value` | a value that each one receives               | Value                        | none     |
| `limit` | how many to wake at most                     | Generator or integer or text | none     |

Exact rules

`where` keeps the instances whose scope it holds for (as `interrupt` reads it), `limit` is how many to wake at most (no `limit` wakes all, and 0 wakes nobody), and `value` is what each one's `wait.suspend.value` reads. `limit` and `value` are read once for each `resume`. A `resume` that finds nobody suspended does nothing.

## tasks

The steps of the work, and where the work goes after each one.

Type: mapping of names to [Task](#tasks). Optional.

| Key                 | What it does                                                        | Type                                                                                                                                                                                                                                                                                                                                                                                                                        | Default    |
| ------------------- | ------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| `service`           | how long the work takes, as the name of a `services` entry          | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `service_time`      | the time itself, in place of `service`                              | Generator or integer or number or text or Duration or expression                                                                                                                                                                                                                                                                                                                                                            | none       |
| `resource`          | what the work needs. It waits here until a unit is free             | text or [Ref](#ref) or list of text or [Ref](#ref)                                                                                                                                                                                                                                                                                                                                                                          | none       |
| `payload`           | the record that the task writes when it ends                        | Payload or !python reference                                                                                                                                                                                                                                                                                                                                                                                                | required   |
| `id_field`          | the payload field that gets the task's number                       | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `key`               | the key of the task's records, in place of the entity's             | Value                                                                                                                                                                                                                                                                                                                                                                                                                       | none       |
| `key_field`         | the payload field that becomes the record's key                     | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `item_field`        | the payload field that gets the item that `get` took                | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `attributes`        | the attributes of the entity to add to the payload                  | list of text                                                                                                                                                                                                                                                                                                                                                                                                                |            |
| `priority`          | how urgent the request is, lowest first                             | integer or number or text                                                                                                                                                                                                                                                                                                                                                                                                   | none       |
| `skill`             | what the unit that serves it must be able to do                     | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `patience`          | how long it waits before it gives up                                | Generator or integer or number or text or Duration or expression                                                                                                                                                                                                                                                                                                                                                            | none       |
| `balk`              | a condition: it does not join the queue when it holds               | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `get`               | stock to take before the work                                       | [TransferStep](#transferstep)                                                                                                                                                                                                                                                                                                                                                                                               | none       |
| `put`               | stock to add after the work                                         | [TransferStep](#transferstep)                                                                                                                                                                                                                                                                                                                                                                                               | none       |
| `next`              | where the entity goes: a task, rules or weights                     | text or [Next](#next)                                                                                                                                                                                                                                                                                                                                                                                                       | none       |
| `set`               | attributes of the entity to change at the end                       | mapping of names to Value                                                                                                                                                                                                                                                                                                                                                                                                   |            |
| `set_args`          | the flow's own values to change at the end, read as `arg.<name>`    | mapping of names to Value                                                                                                                                                                                                                                                                                                                                                                                                   |            |
| `activate`          | arrivals to switch on at the end                                    | text or list of text                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `deactivate`        | arrivals to switch off at the end                                   | text or list of text                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `vars`              | values drawn for this task, which its payload can use               | mapping of names to Value                                                                                                                                                                                                                                                                                                                                                                                                   |            |
| `vars_once`         | values drawn once for each entity and task                          | mapping of names to Value                                                                                                                                                                                                                                                                                                                                                                                                   |            |
| `on_start`          | a record to write when the task starts                              | mapping of names to Value                                                                                                                                                                                                                                                                                                                                                                                                   |            |
| `finish_vars`       | values drawn after the work                                         | mapping of names to Value                                                                                                                                                                                                                                                                                                                                                                                                   |            |
| `history`           | how many of its payloads to keep for `lookup` and `aggregate`       | integer                                                                                                                                                                                                                                                                                                                                                                                                                     | `1000000`  |
| `wait`              | what must happen before the work starts                             | [SignalWait](#signalwait) or [TaskWait](#taskwait) or [TimeoutWait](#timeoutwait) or [ConditionWait](#conditionwait) or [AnyWait](#anywait) or [AllWait](#allwait) or [AtLeastWait](#atleastwait) or [WhenWait](#whenwait) or [RequestWait](#requestwait) or [GetWait](#getwait) or [PutWait](#putwait) or [RunningWait](#runningwait) or [HandleWait](#handlewait) or [SuspendWait](#suspendwait) or [EachWait](#eachwait) | none       |
| `open`              | waits that start now and that a later step picks up by name         | mapping of names to [SignalWait](#signalwait) or [TaskWait](#taskwait) or [TimeoutWait](#timeoutwait) or [ConditionWait](#conditionwait) or [AnyWait](#anywait) or [AllWait](#allwait) or [AtLeastWait](#atleastwait) or [WhenWait](#whenwait) or [RequestWait](#requestwait) or [GetWait](#getwait) or [PutWait](#putwait) or [RunningWait](#runningwait) or [HandleWait](#handlewait) or [EachWait](#eachwait)            | none       |
| `listen`            | what to do when a signal or an opened wait happens                  | [ListenSpec](#listenspec)                                                                                                                                                                                                                                                                                                                                                                                                   | none       |
| `decide`            | a decision to ask a program for, before the work                    | [DecideSpec](#decidespec)                                                                                                                                                                                                                                                                                                                                                                                                   | none       |
| `cancel`            | opened waits to give up                                             | text or [HandleRef](#handleref)                                                                                                                                                                                                                                                                                                                                                                                             | none       |
| `seize`             | units to take and to keep until a `release`                         | text or [SeizeSpec](#seizespec)                                                                                                                                                                                                                                                                                                                                                                                             | none       |
| `release`           | units to give back                                                  | text or [Ref](#ref) or [ReleaseSpec](#releasespec)                                                                                                                                                                                                                                                                                                                                                                          | none       |
| `signal`            | a signal to fire at the end                                         | text or [Ref](#ref)                                                                                                                                                                                                                                                                                                                                                                                                         | none       |
| `fail`              | a condition: the work has failed when it holds                      | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `fail_reason`       | the reason in the record of the failure                             | Value                                                                                                                                                                                                                                                                                                                                                                                                                       | none       |
| `on_fail`           | the task that follows a failure                                     | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `on_renege`         | the task that follows when patience runs out                        | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `on_balk`           | the task that follows when it does not join the queue               | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `keep`              | units to hold until the next task has started                       | list of text                                                                                                                                                                                                                                                                                                                                                                                                                |            |
| `preempt`           | `false` waits its turn on a resource that allows preemption         | boolean or text                                                                                                                                                                                                                                                                                                                                                                                                             | `true`     |
| `on_interrupt`      | after an interrupt: `resume` the work, `restart` it or `abandon` it | `resume` or `restart` or `abandon`                                                                                                                                                                                                                                                                                                                                                                                          | `"resume"` |
| `on_interrupt_next` | the task that follows an interrupt                                  | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `on_interrupt_run`  | a task to do first, before the work goes on                         | text                                                                                                                                                                                                                                                                                                                                                                                                                        | none       |
| `interrupt`         | a task to interrupt at the end                                      | [InterruptAction](#interruptaction)                                                                                                                                                                                                                                                                                                                                                                                         | none       |
| `resume`            | a suspended task to wake at the end                                 | [ResumeSpec](#resumespec)                                                                                                                                                                                                                                                                                                                                                                                                   | none       |
| `batch`             | how many entities to serve together                                 | [BatchSpec](#batchspec)                                                                                                                                                                                                                                                                                                                                                                                                     | none       |
| `spawn`             | new entities to start at the end                                    | [SpawnAction](#spawnaction)                                                                                                                                                                                                                                                                                                                                                                                                 | none       |
| `subscribe`         | tasks and signals whose end interrupts this one                     | mapping                                                                                                                                                                                                                                                                                                                                                                                                                     | none       |
| `on`                | what to do at the end, as a list                                    | list of [OnEntry](#onentry)                                                                                                                                                                                                                                                                                                                                                                                                 |            |

Exact rules

A `tasks` entry, built with `SimulationContext.task`.

Text in a value place stays text. A time place reads a number as seconds, text `time_to_seconds` accepts as a duration, and other text as an expression.

`payload` is the value of the `finished` event: a mapping, or a `!python` function called as `payload(task_id, context)`. `payload: null` publishes no `finished` record and the task runs its other steps; a store `put` on such a task is refused, because the put carries the payload. `id_field` adds the task id to a mapping payload under that key, `key_field` names the payload field whose value becomes the key of the finished event, and so the Kafka message key (the `queued` and `started` records keep the entity's key; a payload without the field fails the run), `item_field` adds the item its store `get` took, and `attributes` adds the named entity attributes. `key` is a value place for the key of the task's records, drawn once for each instance at its first record and written as text; it replaces `key_field`, and the two are not given together. A task with a `service` and no `resource` is a timed step; one with neither, and no `get`, emits its payload as soon as it is spawned.

`service_time` is the task's own time, in place of a `service`, and the two are not given together: seconds, a duration such as `30 s`, an expression, or a `{gen: ...}` generator, read after the task has its resource and, for a `get`, its item. It may read `vars_once` and `vars` as bare names, and `item.<field>` after a store get. A result below 0 fails the run. A task with a `resource` needs a `service` or a `service_time`.

`priority` is a number or an expression such as `attr.priority`, for a resource whose `queue` is `priority`. `skill` is an expression such as `attr.device`, or `"'phone'"` for one that is always the same: only a unit whose `skills` hold it serves the task. It is read once, when the task first asks for its unit, and needs one `resource` with `units`. `patience` is seconds, a duration such as `30 s`, an expression or a generator; `balk` is a condition checked before the task joins the queue. `resource` is one resource or a list, acquired in the order listed; `keep` holds units until the next task has started, and not to its end: for that, give this task `seize` and the later one `release`. `on_interrupt` is `resume`, `restart` or `abandon`, and `interrupt` interrupts the running instances of a task when this one finishes. `wait` is what the task waits for first: a signal, a child task, a timeout or a condition, or any or all of several. `signal` names a signal the task fires when it finishes. `fail` is a condition checked after the service: when it holds the task publishes `failed` with `fail_reason`, and goes to `on_fail`. `fail_reason` is text, or a `{gen: ...}` generator read in the step the failure happens, and it is the `reason` of the record, of the failed `signal` and of `upstream.reason`. `get` and `put` take from and add to a store or container. `next` is a task name, `when` rules or `weights`, whose values are numbers or expressions read when the task finishes, with one draw for the choice. `set` gives the entity attribute values when the task finishes. `set_args` writes this process's own local names, read as `arg.<name>` by this task and by the tasks that follow in the same flow (not by a child flow, which has its own). It is read after `set`, so a payload reads the value from before the write. A parent passes names to a child with `args` on a `task` branch of its `wait`, or on a `spawn`; a read of a name that was neither passed nor written is a run failure. `activate` and `deactivate` turn the sources of the named arrivals on and off when the task finishes, after `set_args`. `cause.<name>` reads why the task was interrupted, in a task that an `on_interrupt_next` edge reaches: `by`, `usage_since` and `resource` after a preemption, `value` after an `interrupt`, and `left`, the service time that was left. `upstream.<field>` is the payload of the task that routed here, `item` is the whole item a store get took, and it lasts through the `next` chain.

`on_interrupt_run` names a task that runs as a child flow of the same entity after each interrupt or preemption the task meets under `resume` or `restart`, and the task then goes on with the time left, or a new time under `restart`, as a SimPy loop `try: yield env.timeout(left) except Interrupt: yield from repair()` does. The child runs in the task's process. An interrupt that arrives while it runs reaches the child at its next wait and follows the child's own `on_interrupt`. The child reads `cause.<name>` as a task reached by `on_interrupt_next` does. It is refused with `abandon`, with a `resource` and with a request in the `wait`, because it is for work that holds no unit of its own. A child that fails fails the task. `on_renege` and `on_balk` name the task an instance goes to after it reneges (its `patience` ran out) or balks (its `balk` condition holds, or the line of its resource, `seize` or `open` is full), in place of the end of its flow. The instance still publishes `reneged` or `balked`, and that task reads the record as `upstream.status`. `on_fail` needs no `fail`: a failed `wait`, a failed child flow, a step that raises and an expression that cannot be evaluated go to it, and it reads the failure as `upstream.status` and `upstream.reason`. An interrupt is not a failure, and `on_fail` does not see it. `suspend` and `resume` are described on their models.

`open` names branches that start at once and are not waited for, so a later step can wait for, cancel, release or interrupt them by name. A branch of `open` is a `timeout`, `request`, `get`, `put`, `task` or `signal`, or an `any` or `all` group of `timeout`, `task`, `signal` and `handle` branches. The other kinds a `wait` takes (`condition`, `running`, `at_least`, `when`) are refused at load, as is a `request`, `get` or `put` inside a group.

`listen` adds callbacks to a signal or to an opened name when the task starts, after `open` and before `wait`: its `on` entries run on the next firing of the event, in the order the callbacks were added, as `event.callbacks.append(f)` does. An `on` entry of a task, a signal or a `listen` may carry a `when` expression that skips the entry when it is false.

The cause of an interrupt, the holders of a resource and the entries of a queue are lists and mappings an expression reads: `held(m)` and `waiting(m)` for a resource, `putting(s)` and `getting(s)` for a store or container, `running(task)` and `running(task, condition)`, `peek()`, `process.key` and `process.flow_name`, `signal.<name>.processed`, and in the `when` of a wait group `done_count`.

A value place takes a constant, a list, a mapping or a `{gen: ...}` generator: a mapping with a `gen` key is a generator, and `{gen: literal, value: ...}` keeps a mapping as data. The kinds of `gen` are `uniform`, `integer`, `normal`, `sample`, `one_of`, `weighted`, `pick`, `switch` (key `on`), `when`, `boolean`, `uuid`, `sequence`, `now`, `format_time`, `format`, `lower`, `upper`, `fake`, `add`, `subtract`, `multiply`, `divide`, `min`, `max`, `wave`, `expr`, `var`, `attr`, `entity`, `param`, `repeat`, `literal`, `object`, `call`, `row`, `lookup`, `previous`, `upstream` and `aggregate`; `null_rate`, `unique`, `omit_rate` and `omit_when` go on any of them. `payload` may be such a mapping, or one generator that gives a mapping or null. A null gives a `finished` record whose value is null, which a Kafka sink with `envelope: false` writes as a tombstone. `id_field`, `item_field` and `attributes` need a mapping, so with them a null fails the task, which `on_fail` handles as any failure. `key_field` needs a mapping too, and with it a null fails the run, as a payload without the field does. A store `put` on the task puts the null as its item. `set` values and the `cause` of an interrupt are evaluated when the task finishes or interrupts. `vars_once` names are drawn once for each entity and task, at the first use, and may be read by a `wait` timeout `value`. `vars` are drawn in order, once for each instance of the task: when it starts if `on_start` is given, otherwise after the service, just before the payload; a `service_time` that reads a var draws it first. `{gen: entity}` gives the entity's key, in a task only. A var reads the vars above it with `{gen: var, name: ...}` or as a bare name in an `expr`. `on_start` values are published as one event record when the task starts. `finish_vars` are drawn after the service and may read the vars. A bare var name also reads in `put`, `fail`, `next.when` and `next.weights`. A var name is an identifier, not a name an expression already uses, and is in one of the three groups only. Every generator node draws from its own stream of the run's seed, so adding a node does not change the draws of the others.

A task keeps its last `history` finished payloads (default 1,000,000) when a `lookup` or `aggregate` in the file names it, or when `history` is written. A task that looks up another does not start before the other has a row: an arrival's start is dropped, and one INFO line says how long the task waited in simulation time. A task reached by `next` that has no row to look up ends its flow in the same way. `previous` reads the last finished payload of the same task on the same stream: the arrival, or the entity for an arrival with `count` or `keys`. `upstream` reads the payload of the task that routed here, in a task reached by `next`. `aggregate` is `mean`, `sum`, `min`, `max` or `count` over the last rows of a task that `where`, an expression over the row's fields, keeps.

An expression uses Python's arithmetic: `/` gives a float, and `//` rounds down and gives an integer for two integers. `and` and `or` stop at the first operand that decides the result and do not absorb an error: an operand that cannot be evaluated fails the expression. `**` raises to a power (an integer power above 10000 is refused), `abs`, `min`, `max`, `round`, `floor`, `ceil`, `sqrt`, `exp`, `log`, `log10`, `sin`, `cos` and `tan` are calls on numbers, `prod` and `sumprod` multiply lists, `clamp(x, low, high)` keeps `x` from `low` to `high`, `pi` and `e` are the constants of Python's `math` module (a var or `names` entry of the same name hides one), and `has(attr.x)` is true when the entity has the attribute `x`.

An expression also reads a process's local names `arg.<name>`, the interrupt that reached the task as `cause.<name>`, the payload of the task that routed here as `upstream.<field>` (at any depth), `process.key` and `process.flow_name`, the bare `item` and `item_priority` after a store get, and `signal.<name>.processed`. `held(<resource>)`, `waiting(<resource>)`, `putting(<store or container>)` and `getting(<store or container>)` give lists of mappings (with `entity`, and `rank`, `time`, `preempt`, `key` and `since` for a resource, `item` for a store put and `amount` for a container); `running(<task>[, <condition>])` counts the instances of a task, and `peek()` is the time of the next event. Lists `[1, 2]`, mappings `{'a': 1}`, one-clause comprehensions `[x * 2 for x in list if x > 1]`, subscripts and slices, `is None`, `in`, and dotted reads at any depth work on them. The functions `len`, `sum`, `sorted`, `range`, `any`, `all`, `str`, `int`, `float`, `bool`, `get_key(mapping, key, default)`, `set_key(mapping, key, value)` and `drop_key(mapping, key)` work on lists and mappings; `min` and `max` take a list. `set_key` and `drop_key` give a new mapping. A reading makes at most 1,000,000 items, and `%` on text is refused.

### TransferStep

A task's `get` or `put`: one `container` with an `amount`, or one `store`.

| Key         | What it does                                            | Type                      | Default |
| ----------- | ------------------------------------------------------- | ------------------------- | ------- |
| `container` | the container                                           | text or [Ref](#ref)       | none    |
| `store`     | the store, in place of `container`                      | text or [Ref](#ref)       | none    |
| `amount`    | how much to take or to add                              | integer or number or text | `1.0`   |
| `priority`  | the priority of an item that goes into a priority store | any value                 | `0.0`   |
| `filter`    | a condition: take the oldest item for which it holds    | text                      | none    |
| `wait`      | `false` goes on at once, without waiting for it         | boolean                   | `true`  |
| `item`      | the item to add, in place of the payload                | Value                     | none    |

Exact rules

`amount` is a number or an expression such as `payload.quantity`, and 1 when it is left out. `priority` is for a put into a priority store, lowest served first, and 0 when it is left out. Text is an expression such as `attr.priority`; any other value is used as written: a number, a list (which orders element by element, as a tuple does), a mapping, null, a date or a bool. `filter` is a condition for a store get, such as `item.size == attr.size`, where `item.<field>` reads the item offered: the get takes the oldest item that matches. `wait: false` makes the get or put and does not wait for it: the task goes on at once. `item` is for a store `put`: the value to put, a constant, text, a list, a mapping or a `{gen: ...}` generator read as the put is made, a generator nested at any depth of a mapping or list included; left out, the put adds the task's payload. The bare name `item` in `{gen: expr, expr: item}` is the whole item a get took, so `item: {gen: expr, expr: item}` puts it back.

### Next

A task's `next`: `when` rules with an optional `default`, or `weights`.

| Key       | What it does                                           | Type                               | Default |
| --------- | ------------------------------------------------------ | ---------------------------------- | ------- |
| `when`    | rules, read from the top. The first that holds decides | list of [Rule](#rule)              |         |
| `default` | the task when no rule holds                            | text                               | none    |
| `weights` | how often each task follows, as shares                 | mapping of names to number or text | none    |

### Rule

A `next.when` entry: a condition and the task it leads to.

| Key         | What it does                        | Type | Default  |
| ----------- | ----------------------------------- | ---- | -------- |
| `condition` | the condition                       | text | required |
| `task`      | the task that follows when it holds | text | required |

### SignalWait

A `wait` branch for a signal's next firing, or for a member of a family of signals, `{signal: {of: <family>, key: <expression>}}`.

| Key      | What it does           | Type                | Default  |
| -------- | ---------------------- | ------------------- | -------- |
| `signal` | the signal to wait for | text or [Ref](#ref) | required |

### TaskWait

A `wait` branch for a child flow: it starts `task` for the same entity.

| Key          | What it does                                           | Type                      | Default  |
| ------------ | ------------------------------------------------------ | ------------------------- | -------- |
| `task`       | the task to start and to wait for                      | text                      | required |
| `args`       | values for it, which it reads as `arg.<name>`          | mapping of names to Value | none     |
| `share_args` | `true` lets it read and change the values of this flow | boolean                   | `false`  |

Exact rules

`args` are value places read in the parent's scope when the child starts, and the child flow reads them as `arg.<name>`; each child has its own, as a SimPy process has its own arguments. With `share_args: true` the child has those of this flow instead: it reads each name, and this flow reads what the child writes with `set_args`.

### TimeoutWait

A `wait` branch of a time place: a number of seconds, a duration such as `30 s`, an expression, a `{gen: ...}` generator, or `{after, value}` with a value the waiter receives.

| Key       | What it does     | Type                                                                    | Default  |
| --------- | ---------------- | ----------------------------------------------------------------------- | -------- |
| `timeout` | how long to wait | Generator or integer or number or text or [TimeoutAfter](#timeoutafter) | required |

Exact rules

An expression or a generator is read when the wait starts.

### TimeoutAfter

A `wait` timeout with a value: `{after: 40 s, value: ...}`, as SimPy's `env.timeout(delay, value)` carries a value the waiter receives.

| Key     | What it does                  | Type                                   | Default  |
| ------- | ----------------------------- | -------------------------------------- | -------- |
| `after` | how long to wait              | Generator or integer or number or text | required |
| `value` | the value that the wait gives | Value                                  | none     |

Exact rules

The value is a constant or a `{gen: ...}` generator evaluated when the wait starts, so it may read `vars_once` names but no `vars`. `after` is a time place: seconds, a duration, an expression or a generator, read when the wait starts.

### ConditionWait

A `wait` branch for a condition, checked again after each change.

| Key         | What it does                                | Type | Default  |
| ----------- | ------------------------------------------- | ---- | -------- |
| `condition` | an expression, read again after each change | text | required |

### AnyWait

A `wait` done when the first of its named branches is.

| Key   | What it does                                      | Type                                                                                                                                                                                                                                                                                                                                                                                                                                            | Default  |
| ----- | ------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- |
| `any` | the waits, by name. The first that ends is enough | mapping of names to [SignalWait](#signalwait) or [TaskWait](#taskwait) or [TimeoutWait](#timeoutwait) or [ConditionWait](#conditionwait) or [AnyWait](#anywait) or [AllWait](#allwait) or [AtLeastWait](#atleastwait) or [WhenWait](#whenwait) or [RequestWait](#requestwait) or [GetWait](#getwait) or [PutWait](#putwait) or [RunningWait](#runningwait) or [HandleWait](#handlewait) or [SuspendWait](#suspendwait) or [EachWait](#eachwait) | required |

### AllWait

A `wait` done when every one of its named branches is.

| Key   | What it does                           | Type                                                                                                                                                                                                                                                                                                                                                                                                                                            | Default  |
| ----- | -------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- |
| `all` | the waits, by name. Every one must end | mapping of names to [SignalWait](#signalwait) or [TaskWait](#taskwait) or [TimeoutWait](#timeoutwait) or [ConditionWait](#conditionwait) or [AnyWait](#anywait) or [AllWait](#allwait) or [AtLeastWait](#atleastwait) or [WhenWait](#whenwait) or [RequestWait](#requestwait) or [GetWait](#getwait) or [PutWait](#putwait) or [RunningWait](#runningwait) or [HandleWait](#handlewait) or [SuspendWait](#suspendwait) or [EachWait](#eachwait) | required |

### AtLeastWait

A `wait` done when at least `at_least` of its named branches are.

| Key        | What it does       | Type                                                                                                                                                                                                                                                                                                                                                                                                                                            | Default  |
| ---------- | ------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- |
| `at_least` | how many must end  | integer                                                                                                                                                                                                                                                                                                                                                                                                                                         | required |
| `of`       | the waits, by name | mapping of names to [SignalWait](#signalwait) or [TaskWait](#taskwait) or [TimeoutWait](#timeoutwait) or [ConditionWait](#conditionwait) or [AnyWait](#anywait) or [AllWait](#allwait) or [AtLeastWait](#atleastwait) or [WhenWait](#whenwait) or [RequestWait](#requestwait) or [GetWait](#getwait) or [PutWait](#putwait) or [RunningWait](#runningwait) or [HandleWait](#handlewait) or [SuspendWait](#suspendwait) or [EachWait](#eachwait) | required |

### WhenWait

A `wait` done when the expression `when` holds.

| Key    | What it does                     | Type                                                                                                                                                                                                                                                                                                                                                                                                                                            | Default  |
| ------ | -------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- |
| `when` | the condition that ends the wait | text                                                                                                                                                                                                                                                                                                                                                                                                                                            | required |
| `of`   | the waits that it reads, by name | mapping of names to [SignalWait](#signalwait) or [TaskWait](#taskwait) or [TimeoutWait](#timeoutwait) or [ConditionWait](#conditionwait) or [AnyWait](#anywait) or [AllWait](#allwait) or [AtLeastWait](#atleastwait) or [WhenWait](#whenwait) or [RequestWait](#requestwait) or [GetWait](#getwait) or [PutWait](#putwait) or [RunningWait](#runningwait) or [HandleWait](#handlewait) or [SuspendWait](#suspendwait) or [EachWait](#eachwait) | required |

Exact rules

It is read each time a branch of `of` is processed, and once at the start for a branch already processed, as SimPy's `Condition(env, evaluate, events)` does. It reads `wait.<branch>.done`, `.ok` and `.value` of the branches and `done_count`. A branch that fails fails the wait, and an empty `of` succeeds at once.

### RequestWait

A `wait` branch for a resource unit: the task holds it if it wins.

| Key       | What it does                   | Type                                               | Default  |
| --------- | ------------------------------ | -------------------------------------------------- | -------- |
| `request` | the resource to take a unit of | text or [Ref](#ref) or [RequestSpec](#requestspec) | required |

### RequestSpec

A `request` of a `wait` or an `open` with options: the `resource`, a `priority` (a number or an expression read as the request is made) and a `preempt` flag (true or false, or an expression).

| Key        | What it does                            | Type                      | Default  |
| ---------- | --------------------------------------- | ------------------------- | -------- |
| `resource` | the resource                            | text or [Ref](#ref)       | required |
| `priority` | how urgent the request is, lowest first | integer or number or text | none     |
| `preempt`  | `false` waits its turn                  | boolean or text           | none     |

Exact rules

With a mapping, the task's `priority` and `preempt` do not apply to this request: a key it leaves out is SimPy's default, priority 0 and preempt true. With a name they do.

### GetWait

A `wait` branch for a store or container get.

| Key   | What it does      | Type                          | Default  |
| ----- | ----------------- | ----------------------------- | -------- |
| `get` | the stock to take | [TransferStep](#transferstep) | required |

### PutWait

A `wait` branch for a store or container put.

| Key   | What it does     | Type                          | Default  |
| ----- | ---------------- | ----------------------------- | -------- |
| `put` | the stock to add | [TransferStep](#transferstep) | required |

### RunningWait

A `wait` branch for the running instances of a task: done when they all end.

| Key       | What it does                              | Type                            | Default  |
| --------- | ----------------------------------------- | ------------------------------- | -------- |
| `running` | the task whose running instances must end | [RunningTarget](#runningtarget) | required |

### RunningTarget

A `running` wait branch target: the task whose running instances to wait for, narrowed by an optional `where` condition read in each instance's scope.

| Key          | What it does                                 | Type    | Default  |
| ------------ | -------------------------------------------- | ------- | -------- |
| `task`       | the task                                     | text    | required |
| `where`      | a condition that chooses among its instances | text    | none     |
| `whole_flow` | `true` waits for everything that follows too | boolean | `false`  |

Exact rules

The wait is for the end of the instance's task, or, with `whole_flow: true`, for the end of the whole flow the instance belongs to (its `next` chain and the tasks it waits for in child flows), as `yield process` waits for a SimPy process. A flow selected that way is any flow of the model that is running when the wait begins, or that ended while an instance of a task with such a wait was running and still is; a flow with no match ends the wait at once. Its last task's payload is the branch's value.

### HandleWait

A `wait` branch for an event that `open` made: `handle` is the name it was opened under.

| Key      | What it does                        | Type            | Default  |
| -------- | ----------------------------------- | --------------- | -------- |
| `handle` | the name that `open` gave it        | text            | required |
| `index`  | which one of an opened `each` group | integer or text | none     |

Exact rules

A handle already processed gives its value at once, and a handle waited for through an interrupt under `resume` or `restart` is the same event after it, with its first end and its place in the queue. `index` names one element of an opened `each` group; it is read when the wait starts.

### SuspendWait

A `wait` branch that suspends the instance until a `resume` of another task wakes it (`suspend: true`).

| Key       | What it does                                           | Type    | Default  |
| --------- | ------------------------------------------------------ | ------- | -------- |
| `suspend` | `true` waits until another task wakes it with `resume` | boolean | required |

Exact rules

The branch's value is the `value` of that `resume`, so `wait.suspend.value` reads it. An interrupt that reaches a suspended instance follows the task's `on_interrupt`: under `resume` the instance stays suspended in its place, under `restart` it suspends again behind the others, and under `abandon` it ends. `open` does not take it.

### EachWait

A `wait` on a computed number of events: `branch` is made once for each element of `each`, in order, when the wait starts.

| Key      | What it does                                               | Type                                                                                                                                                                                                                                                                                                                                                                                                                        | Default  |
| -------- | ---------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- |
| `each`   | a number or a list. One wait is made for each element      | Generator or integer or text or list of any value                                                                                                                                                                                                                                                                                                                                                                           | required |
| `group`  | how many must end: `all`, `any`, `at_least` or a condition | `all` or `any` or [AtLeastGroup](#atleastgroup) or [WhenGroup](#whengroup)                                                                                                                                                                                                                                                                                                                                                  | `"all"`  |
| `branch` | the wait to make for each element                          | [SignalWait](#signalwait) or [TaskWait](#taskwait) or [TimeoutWait](#timeoutwait) or [ConditionWait](#conditionwait) or [AnyWait](#anywait) or [AllWait](#allwait) or [AtLeastWait](#atleastwait) or [WhenWait](#whenwait) or [RequestWait](#requestwait) or [GetWait](#getwait) or [PutWait](#putwait) or [RunningWait](#runningwait) or [HandleWait](#handlewait) or [SuspendWait](#suspendwait) or [EachWait](#eachwait) | required |

Exact rules

`each` is a whole number, a list, an expression or a generator, read once. Inside `branch`, `each.index` is the place from 0 and `each.value` is the element, or the index when `each` is a number. `group` is `all` (the default), `any`, `{at_least: n}` or `{when: expression}`. An empty `each` is done at once. `wait.<name>.values` and `.flags` are lists in element order.

### AtLeastGroup

The `group` of an `each` wait done when at least `at_least` elements are, a whole number or an expression read when the wait starts.

| Key        | What it does      | Type            | Default  |
| ---------- | ----------------- | --------------- | -------- |
| `at_least` | how many must end | integer or text | required |

### WhenGroup

The `group` of an `each` wait done when the expression `when` holds, read as for a `when` wait, with `done_count` and `wait.<name>.values` and `.flags`.

| Key    | What it does                     | Type | Default  |
| ------ | -------------------------------- | ---- | -------- |
| `when` | the condition that ends the wait | text | required |

### ListenSpec

A task's `listen`: callbacks added to an event, as `event.callbacks.append(f)` does, when the task starts, after its `open` and before it waits.

| Key      | What it does                        | Type                        | Default |
| -------- | ----------------------------------- | --------------------------- | ------- |
| `signal` | the signal to listen to             | text or [Ref](#ref)         | none    |
| `handle` | the name that `open` gave it        | text                        | none    |
| `index`  | which one of an opened `each` group | integer or text             | none    |
| `on`     | what to do when it happens          | list of [OnEntry](#onentry) |         |

Exact rules

Exactly one of `signal` and `handle` names the event: a signal, or a member of a family of signals `{of: <family>, key: <expression>}`, takes the callbacks on its next firing; a `handle` is an event the flow opened, and `index` picks one element of an opened `each` group. `on` lists the entries to run, each read in the scope of the entity that listens. They run once, on the next firing of the signal or the event of the handle, in the order the callbacks were added: before the waiters added later and after the ones added earlier. To go on listening, a flow listens again. A signal whose firing was processed already, or an event that was processed, takes no callback, which fails the task as `event.callbacks.append` raising does.

### DecideSpec

A task's `decide`: a value it asks a source of `decisions` for, once it has its resource and before its service.

| Key       | What it does                                        | Type                      | Default  |
| --------- | --------------------------------------------------- | ------------------------- | -------- |
| `from`    | the name of the `decisions` entry                   | text                      | required |
| `into`    | the attribute that gets the answer                  | text                      | required |
| `send`    | what the program is told                            | mapping of names to Value |          |
| `timeout` | how long to wait for the answer, in simulation time | integer or number or text | none     |
| `default` | the answer when none comes                          | any value                 | none     |

Exact rules

`from` names the source, and `send` holds the values it decides on. The answer is stored in the entity attribute `into`, so the service, the payload and `next` read it as `attr.<into>`. After `timeout` simulation seconds `default` is the answer, and also when the source fails. While the run's factor is 0 the clock stops until the answer comes, and the source's `wait_limit` applies in place of `timeout`. An interrupt ends the request, and the task asks again when it resumes. `patience` does not count this wait.

### HandleRef

The name of an opened event, as `{handle: <name>}`, or one element of an opened `each` group, as `{handle: <name>, index: <expression>}`.

| Key      | What it does                        | Type            | Default  |
| -------- | ----------------------------------- | --------------- | -------- |
| `handle` | the name that `open` gave it        | text            | required |
| `index`  | which one of an opened `each` group | integer or text | none     |

### SeizeSpec

A `seize` with options: the `resource`, a `priority` (a number or an expression read as the request is made), a `preempt` flag (true or false, or an expression), and a `patience`, which is the task's patience for the time it waits for the unit.

| Key        | What it does                            | Type                                                             | Default  |
| ---------- | --------------------------------------- | ---------------------------------------------------------------- | -------- |
| `resource` | the resource                            | text or [Ref](#ref)                                              | required |
| `priority` | how urgent the request is, lowest first | integer or number or text                                        | none     |
| `preempt`  | `false` waits its turn                  | boolean or text                                                  | none     |
| `patience` | how long it waits before it gives up    | Generator or integer or number or text or Duration or expression | none     |

Exact rules

`priority` and `preempt` default to the task's. A task gives its `patience` on the task or here, not both.

### ReleaseSpec

A `release` with options: `{handle: <name>}` frees the unit of that opened request, and `{resource, task, where}` frees the units of `resource` that the instances of `task` hold, however they asked (`resource`, `seize`, `open` or a `request` in a wait) and whichever flow they are in, oldest grant first; `where` is read in the instance's scope, and without it every holder of that task is freed.

| Key        | What it does                                 | Type                | Default |
| ---------- | -------------------------------------------- | ------------------- | ------- |
| `handle`   | the name that `open` gave it                 | text                | none    |
| `index`    | which one of an opened `each` group          | integer or text     | none    |
| `resource` | the resource                                 | text or [Ref](#ref) | none    |
| `task`     | the task whose units are given back          | text                | none    |
| `where`    | a condition that chooses among its instances | text                | none    |

Exact rules

The holder is not told. A resource name alone frees the oldest unit of it that the flow holds.

### BatchSpec

A task's `batch`: its members wait together and one run of the task's `resource` and service serves them all.

| Key          | What it does                                                                 | Type                                                             | Default   |
| ------------ | ---------------------------------------------------------------------------- | ---------------------------------------------------------------- | --------- |
| `name`       | its name. Tasks with the same name share a batch                             | text                                                             | none      |
| `size`       | how many make it full                                                        | integer or number or text                                        | required  |
| `timeout`    | how long the first one waits for the others                                  | Generator or integer or number or text or Duration or expression | none      |
| `close_when` | a condition that closes it earlier                                           | text                                                             | none      |
| `started`    | `service` writes `started` when the unit is there, not when the batch closes | `close` or `service`                                             | `"close"` |

Exact rules

The batch closes when `size` members have joined, `timeout` after its first member, or when `close_when` holds as a member joins, whichever is first. `size` is a number, or text read as an expression in the scope of the first member when it joins; 1 or below closes the batch at its first member. `close_when` reads `batch.size` (how many members it holds) and `batch.age` (seconds since its first member). `name` names the batch and defaults to the task's name: tasks with the same `name` share one open batch, so they must have the same `size`, `timeout`, `close_when`, `started`, `resource` and service (`service` or `service_time`), or the file is refused at load. `started: service` publishes `started` for the members once the batch holds its resource, in place of as it closes. Values are compared by what they mean, so a generator written the same way, an expression with other spacing and a number written as text agree. Each member keeps its own `on_interrupt`, `patience`, payload and `next`, and follows its own `next` in the order the members joined.

## telemetry

Readings of your own, published at an interval.

Type: list of [Telemetry](#telemetry). Optional.

| Key        | What it does                              | Type                     | Default  |
| ---------- | ----------------------------------------- | ------------------------ | -------- |
| `interval` | seconds between two readings              | number                   | required |
| `function` | a Python function that publishes them     | !python reference        | none     |
| `readings` | a name and an expression for each reading | mapping of names to text | none     |

Exact rules

A `telemetry` entry: custom readings published every `interval` seconds.

It takes exactly one of `function` and `readings`. `function` is a `!python` function called as `function(context)`, which publishes with `context.publish`. `readings` maps a reading name to an expression read over the run (`level.`, `users.`, `queue.`, `signal.`, `registry[...]`, `t` and the functions of the expression language, and no name of an entity or a task). Each interval publishes one telemetry record for each reading, named `<sim_id>.<reading>`, as `context.publish` names one, in the order the readings are written. An expression that cannot be evaluated stops the run. Resource, store and container readings come from `stats` instead.

## processes

Python generator functions that run beside the tasks.

Type: list of [Process](#processes) or !python reference. Optional.

| Key        | What it does                                       | Type              | Default  |
| ---------- | -------------------------------------------------- | ----------------- | -------- |
| `function` | a generator function, as `!python module.function` | !python reference | required |
| `kwargs`   | arguments for it                                   | mapping           |          |

Exact rules

A `processes` entry: a generator function and extra keyword arguments.

The function is called as `function(context, **kwargs)` when the run starts. The processes are made after the arrivals, in the order they are written.

## scenario

Changes that you plan, each at its time.

Type: list of [ScenarioStep](#scenario). Optional.

| Key          | What it does                                                            | Type                                | Default |
| ------------ | ----------------------------------------------------------------------- | ----------------------------------- | ------- |
| `at`         | when, from the start of the run                                         | integer or number or Duration       | none    |
| `daily`      | a time of day, such as `'17:00'`, in place of `at`                      | text                                | none    |
| `days`       | the days on which `daily` applies, such as `mon-fri`                    | text or list of text                | none    |
| `path`       | the registry path to set                                                | text                                | none    |
| `key`        | one key of a mapping variable, in place of the whole value              | text                                | none    |
| `value`      | the new value                                                           | Value                               | none    |
| `record`     | a note that goes to the sinks with `when: labels`, to say what happened | mapping of names to Value           | none    |
| `interrupt`  | a task to interrupt                                                     | [InterruptAction](#interruptaction) | none    |
| `activate`   | arrivals to switch on                                                   | text or list of text                | none    |
| `deactivate` | arrivals to switch off                                                  | text or list of text                | none    |

Exact rules

A `scenario` entry: at simulation time `at`, set `path` to `value`, publish a ground-truth record of `record`, or both.

`at` is seconds from the start of the run, or a duration such as `"10 min"`. In its place, `daily` is a time of day in quotes, such as `"17:00"`, on the clocks of `simulation.timezone`, and `days` are the days on which it applies: a day from `mon` to `sun`, a range such as `mon-fri`, or a list of them; every day by default. Such a step needs `simulation.logical_start_time` and `run.until`. A step with a `record` publishes a ground-truth record, `stream_type: label`, with the path, the value before and after, and the `record` mapping, to the sinks with `when: labels` only. A step with an `interrupt` interrupts the running instances of a task, as a task's `interrupt` does. A step with `activate` or `deactivate`, an arrival name or a list of them, turns those arrivals on or off, as a task's `activate` and `deactivate` do, in place of a `path` and `value`; each arrival must have a `spawn`. A `key` beside the `path` of a mapping variable sets that one key to `value`, and removes it when `value` is null. A `value` and each `record` value are constants or `{gen: ...}` generators: `value` is evaluated just before the change and `record` just after it.

## incidents

Faults that come at random and end again.

Type: mapping of names to [Incident](#incidents). Optional.

| Key       | What it does                                          | Type                      | Default  |
| --------- | ----------------------------------------------------- | ------------------------- | -------- |
| `targets` | what it changes, as registry paths                    | list of text              | required |
| `every`   | the time from one to the next                         | [Distribution](#services) | required |
| `lasts`   | how long one goes on                                  | [Distribution](#services) | required |
| `factor`  | how many times longer or shorter each drawn time gets | integer or number         | none     |
| `value`   | the value that the targets get, in place of `factor`  | Value                     | none     |
| `hits`    | how many of the targets one incident takes            | integer                   | none     |
| `record`  | a note for the sinks with `when: labels`              | mapping of names to Value | none     |
| `active`  | `false` starts the run with it switched off           | boolean                   | `true`   |

Exact rules

An `incidents` entry: a fault that comes at random, lasts for a drawn time, and ends, again and again.

`every` is the time from the end of one, or the start of the run, to the start of the next, and `lasts` is how long one goes on. With `factor` each time drawn from its `targets`, which are services or arrivals such as `Shop.service.pay`, is multiplied. With `value` its `targets`, which are registry paths, are set, and each gets back the value it had at the end, unless something else changed it meanwhile. `hits` is how many of the targets one incident takes. Each start and end publishes a ground-truth record for every target, with `incident`, `phase` and the `record` mapping. The registry path `<sim_id>.incidents.<name>.active` turns it off and on, and `active: false` starts the run with it off.

## start_state

The work that is already in the model when the run starts.

Type: [StartState](#start_state). Optional.

| Key        | What it does                                            | Type                                      | Default  |
| ---------- | ------------------------------------------------------- | ----------------------------------------- | -------- |
| `entities` | a list, or a `.jsonl` file with one entity on each line | list of [OpenEntity](#openentity) or text | required |

Exact rules

The entities that are in the model when the run starts: a list, or the path of a `.jsonl` file with one entity on each line, relative to the blueprint.

### OpenEntity

An entity of `start_state`: its `key`, where it is, and the `attributes` it carries.

| Key          | What it does                                    | Type                                                                                           | Default  |
| ------------ | ----------------------------------------------- | ---------------------------------------------------------------------------------------------- | -------- |
| `task`       | the task it is at                               | text                                                                                           | required |
| `waiting`    | how long it has waited there                    | number or Duration                                                                             | none     |
| `in_service` | how long its service has gone on                | number or Duration                                                                             | none     |
| `unit`       | the named unit that serves it                   | text                                                                                           | none     |
| `args`       | the values that its flow reads as `arg.<name>`  | mapping                                                                                        | none     |
| `branches`   | where each child flow is that it waits for      | mapping of names to text or [OpenPlace](#openplace) or list of text or [OpenPlace](#openplace) | none     |
| `key`        | the key of the entity                           | text or integer                                                                                | required |
| `arrival`    | the arrival it came from                        | text                                                                                           | none     |
| `attributes` | what it carries. One that is not given is drawn | mapping                                                                                        |          |

Exact rules

An attribute of its arrival that is not given is drawn. `arrival` is the arrival it came from, which a model with one arrival can leave out.

### OpenPlace

Where a flow is when the run starts.

| Key          | What it does                                   | Type                                                                                           | Default  |
| ------------ | ---------------------------------------------- | ---------------------------------------------------------------------------------------------- | -------- |
| `task`       | the task it is at                              | text                                                                                           | required |
| `waiting`    | how long it has waited there                   | number or Duration                                                                             | none     |
| `in_service` | how long its service has gone on               | number or Duration                                                                             | none     |
| `unit`       | the named unit that serves it                  | text                                                                                           | none     |
| `args`       | the values that its flow reads as `arg.<name>` | mapping                                                                                        | none     |
| `branches`   | where each child flow is that it waits for     | mapping of names to text or [OpenPlace](#openplace) or list of text or [OpenPlace](#openplace) | none     |

Exact rules

`waiting` is how long it has waited at `task`, and `in_service` how long its service has gone on, as seconds or a duration; one with neither begins the task. `unit` is the named unit that serves it. `args` are the names the flow reads as `arg.<name>`. `branches` gives the place of each child flow that the task waits for: `done`, or a place of its own, and a list of them for a branch with `each`.

## decisions

Where a task's `decide` gets its answer, by the name of the source. `type` chooses one of the three kinds below.

Type: mapping of names to [KafkaDecision](#kafkadecision) or [PythonDecision](#pythondecision) or [LogDecision](#logdecision). Optional.

### KafkaDecision

A `decisions` entry that a program answers over two Kafka topics.

| Key                 | What it does                                                                          | Type      | Default  |
| ------------------- | ------------------------------------------------------------------------------------- | --------- | -------- |
| `type`              | `Kafka`: a program answers over two topics                                            | text      | required |
| `bootstrap_servers` | the addresses of the brokers                                                          | text      | required |
| `request_topic`     | the topic of the questions                                                            | text      | required |
| `answer_topic`      | the topic of the answers                                                              | text      | required |
| `topic_policy`      | what to do with the topics before the run: `create`, the default, makes a missing one | any value | none     |
| `wait_limit`        | real seconds to wait for an answer at `factor` 0                                      | number    | `60.0`   |
| `config`            | further settings of the Kafka clients                                                 | mapping   |          |

Exact rules

Each request is a JSON message on `request_topic` with `id`, `key`, `visit`, `task`, `sim_ts` and `send`. The program writes `{"id": ..., "value": ...}` to `answer_topic`. `config` holds further settings of the Kafka clients, such as `security_protocol`.

### PythonDecision

A `decisions` entry that a Python function answers.

| Key             | What it does                                     | Type              | Default  |
| --------------- | ------------------------------------------------ | ----------------- | -------- |
| `type`          | `Python`: a function answers                     | text              | required |
| `function`      | the function, as `!python module.function`       | !python reference | required |
| `max_in_flight` | how many calls run at once                       | integer           | `1`      |
| `wait_limit`    | real seconds to wait for an answer at `factor` 0 | number            | `60.0`   |

Exact rules

The function takes the request, a mapping with `id`, `key`, `visit`, `task`, `sim_ts` and `send`, and returns the answer. It may be an async function. At most `max_in_flight` calls run at once.

### LogDecision

A `decisions` entry that repeats the decisions of an earlier run.

| Key    | What it does                                        | Type | Default  |
| ------ | --------------------------------------------------- | ---- | -------- |
| `type` | `Log`: the answers of an earlier run are used again | text | required |
| `path` | the events of that run, as a file or a folder       | text | required |

Exact rules

`path` is a JSONL or Parquet file of that run's events, or a folder of them. Each decision is found by the entity's key, the task and the visit, and comes after the same delay.

## ingress

Where changes and arrivals come from while the model runs.

Type: list of [Connector](#ingress). Optional.

| Key       | What it does                                                                    | Type                            | Default  |
| --------- | ------------------------------------------------------------------------------- | ------------------------------- | -------- |
| `type`    | the connector, such as `Kafka`                                                  | short name or !python reference | required |
| `config`  | its settings, as the blocks below list them                                     | mapping                         |          |
| `arrival` | the arrival that each message starts. Without it, a message changes a parameter | text                            | none     |

Exact rules

An `ingress` entry, with the arrival its messages start entities of.

`arrival` names an arrival with a `stream`. Each message of the connector then starts an entity of that arrival, and its fields become the entity's attributes. Without it each message is a parameter change. `Kafka`, `Redis` and a `!python` class that takes an `arrival` argument accept it.

`config` depends on `type`. Each block below has the keys of one type:

Local

| Key        | What it does                                                                | Default  |
| ---------- | --------------------------------------------------------------------------- | -------- |
| `schedule` | a list of changes, each as `[seconds from the start, registry path, value]` | required |

File

| Key    | What it does                                                                      | Default  |
| ------ | --------------------------------------------------------------------------------- | -------- |
| `path` | the YAML file to watch. A relative path starts at the folder where the run starts | required |
| `poll` | seconds of real time between two looks at the file                                | `1.0`    |

Kafka

| Key                         | What it does                                                                                                                                                                                        | Default  |
| --------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- |
| `topic`                     | the topic with the changes or messages                                                                                                                                                              | required |
| `bootstrap_servers`         | the brokers, separated by commas                                                                                                                                                                    | required |
| `topic_deserializers`       | a deserializer object for each topic, from Python code                                                                                                                                              | none     |
| `default_deserializer`      | a deserializer object for the other topics, from Python code. Without it, messages are JSON                                                                                                         | none     |
| `topic_policy`              | `create`, the default, makes a missing topic, `drop_and_create` empties it at the start, `manual` makes none. A mapping of `mode`, `partitions`, `replication_factor` and `topic_configs` sets more | none     |
| `ssl`                       | `cafile`, `certfile`, `keyfile` and `password`. Set `security_protocol` too                                                                                                                         | none     |
| `sasl_oauth_token_provider` | `{type: aws_msk_iam, region: <region>}` for Amazon MSK with IAM                                                                                                                                     | none     |
| `arrival`                   | the arrival with a `stream` that starts an entity for each message. In YAML it stands beside `config`, not inside it                                                                                | none     |
| other keys                  | go to the consumer of aiokafka, such as `group_id` or `auto_offset_reset`                                                                                                                           |          |

Postgres

| Key              | What it does                                                               | Default             |
| ---------------- | -------------------------------------------------------------------------- | ------------------- |
| `connection_dsn` | the address of the database, with the login                                | required            |
| `table_name`     | the table to read, with the columns `id`, `path`, `value` and `is_applied` | `simulation_params` |
| `poll_interval`  | seconds between two looks at the table                                     | `2.0`               |
| other keys       | go to the connection pool of asyncpg                                       |                     |

Redis

| Key             | What it does                                                                                                         | Default  |
| --------------- | -------------------------------------------------------------------------------------------------------------------- | -------- |
| `url`           | the address of the server, with the login                                                                            | required |
| `channel_name`  | the Pub/Sub channel with the changes or messages                                                                     | `params` |
| `poll_interval` | seconds to wait when there is no message                                                                             | `0.5`    |
| `arrival`       | the arrival with a `stream` that starts an entity for each message. In YAML it stands beside `config`, not inside it | none     |
| other keys      | go to `redis.from_url`                                                                                               |          |

## egress

Where the records go.

Type: list of [EgressConnector](#egress). Optional.

| Key              | What it does                                                  | Type                                                                                                                | Default  |
| ---------------- | ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- | -------- |
| `type`           | the sink, such as `Console` or `Kafka`                        | short name or !python reference                                                                                     | required |
| `config`         | its settings, as the blocks below list them                   | mapping                                                                                                             |          |
| `when`           | which records it gets. Without it, events and telemetry       | `history` or `live` or `events` or `telemetry` or `labels` or `trace` or [WhenExpr](#whenexpr) or !python reference | none     |
| `envelope`       | `false` writes only the payload, without the time and the key | boolean                                                                                                             | `true`   |
| `name`           | its name in the paths of its faults                           | text                                                                                                                | none     |
| `faults`         | records to lose, repeat or damage on purpose                  | [DeliveryFaults](#deliveryfaults)                                                                                   | none     |
| `batch_size`     | how many records are sent at once                             | integer                                                                                                             | none     |
| `flush_interval` | the most simulated seconds before a batch is sent             | number                                                                                                              | none     |

Exact rules

An `egress` entry, with the per-provider options of `add_egress`.

`when` is `history`, `live`, `events`, `telemetry`, `labels`, `trace`, a mapping `{expr: ...}` or a `!python` function taking one record. `history` sends the records stamped before `simulation.go_live_at`, and `live` sends the records stamped at or after it. `events` sends the event records and `telemetry` the telemetry records. `labels` sends the ground-truth records of scenario steps with a `record`, and nothing else. `trace` sends the records of `stats.trace`, one for each event the environment processes, and nothing else; no other entry receives them.

`envelope: false` makes the entry plain output: the sink writes each event's value without the record around it (`stream_type`, `sim_ts`, `timestamp`, `key`, `task` and `instance`), and it receives no telemetry record and no `queued` or `started` record of a task. A Kafka sink sends a null value as a tombstone, a message with the record's key and a null value, and sends any other value that is not a mapping as JSON. A Redis sink sends a value that is not a mapping as JSON, null included. A storage, Iceberg or PostgreSQL sink skips it, with one warning. The message key of Kafka stays the record's key, and a `topic_router` still receives the whole record. Ground-truth records of a `when: labels` entry are not affected.

`faults` makes the entry receive some records late, more than once, damaged or not at all. `name` is the entry's name in the paths of its faults.

### WhenExpr

An egress `when` written as an expression: `when: {expr: <expression>}`.

| Key    | What it does                                                   | Type | Default  |
| ------ | -------------------------------------------------------------- | ---- | -------- |
| `expr` | a condition on the record, such as `record.value.amount > 100` | text | required |

Exact rules

The expression reads the record the sink is offered: `record.stream_type` (`event` or `telemetry`), `record.key`, `record.task` and `record.value.<field>`. A name the record lacks reads as None, so `record.value.event_type == 'order_packed'` is false for a telemetry record and for an event without that field. The sink receives the record when the expression is true. An expression that fails on a record, such as `record.value.amount > 100` on a record whose value has no `amount`, fails the run.

### DeliveryFaults

The `faults` of an `egress` entry: records its sink receives late, more than once, damaged or not at all, while the other sinks receive every record once.

| Key               | What it does                                        | Type                           | Default     |
| ----------------- | --------------------------------------------------- | ------------------------------ | ----------- |
| `drop`            | records that never arrive                           | [DropFault](#dropfault)        | none        |
| `repeat`          | records that arrive more than once                  | [RepeatFault](#repeatfault)    | none        |
| `delay`           | records that arrive late                            | [TimedFault](#timedfault)      | none        |
| `null_field`      | records with an empty field                         | [NullFault](#nullfault)        | none        |
| `shift_time`      | records with a wrong time                           | [TimedFault](#timedfault)      | none        |
| `change_value`    | records followed by one with other values           | [ChangeFault](#changefault)    | none        |
| `where`           | a condition: only these records can be hit          | text                           | none        |
| `streams`         | which kinds of record can be hit                    | list of `event` or `telemetry` | `["event"]` |
| `report_interval` | simulated seconds between two reports of the counts | integer or number or Duration  | `60`        |

Exact rules

Each record gets one outcome at most, so the rates add up to 1 or less. Each rate is also the registry path `<sim_id>.faults.<name>.<fault>.rate`, where `<name>` is the entry's `name`, or its position from 0, so a scenario step can switch a fault on and off. Each change of a rate is a ground-truth record. `where` is an expression that reads the record, as `when: {expr: ...}` does, and limits the faults to the records it is true for. `streams` names the kinds of record that can be faulted, `event` when it is not given. The counters `system.faults.<name>.<counter>` are published every `report_interval`.

### DropFault

Records that never arrive: `rate` is their share, from 0 to 1.

| Key    | What it does                          | Type   | Default  |
| ------ | ------------------------------------- | ------ | -------- |
| `rate` | the share of the records, from 0 to 1 | number | required |

### RepeatFault

Records that arrive more than once: `rate` is their share, from 0 to 1, and `times` how many extra copies of each arrive.

| Key     | What it does                          | Type    | Default  |
| ------- | ------------------------------------- | ------- | -------- |
| `rate`  | the share of the records, from 0 to 1 | number  | required |
| `times` | how many extra copies arrive          | integer | `1`      |

### TimedFault

Records that arrive late, under `delay`, or with a wrong `timestamp`, under `shift_time`: `rate` is their share, from 0 to 1, and `seconds` a number, a duration or a generator.

| Key       | What it does                          | Type   | Default  |
| --------- | ------------------------------------- | ------ | -------- |
| `rate`    | the share of the records, from 0 to 1 | number | required |
| `seconds` | by how much                           | Value  | required |

### NullFault

Records that arrive with `fields` of their value set to null: `rate` is their share, from 0 to 1.

| Key      | What it does                          | Type         | Default  |
| -------- | ------------------------------------- | ------------ | -------- |
| `rate`   | the share of the records, from 0 to 1 | number       | required |
| `fields` | the fields that become empty          | list of text | required |

### ChangeFault

Records followed by a second one with the same key and other `fields`, each a constant or a generator: `rate` is their share, from 0 to 1.

| Key      | What it does                                    | Type                      | Default  |
| -------- | ----------------------------------------------- | ------------------------- | -------- |
| `rate`   | the share of the records, from 0 to 1           | number                    | required |
| `fields` | the fields that change, each with its new value | mapping of names to Value | required |

`config` depends on `type`. Each block below has the keys of one type:

Console

| Key      | What it does                                                                                                 | Default |
| -------- | ------------------------------------------------------------------------------------------------------------ | ------- |
| `format` | `log` writes each record to the log at the level INFO, and `json` prints each as a line of JSON at any level | `log`   |

Kafka

| Key                         | What it does                                                                                                                                                                                                                                           | Default         |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------- |
| `bootstrap_servers`         | the brokers, separated by commas                                                                                                                                                                                                                       | required        |
| `telemetry_topic`           | the topic of the telemetry                                                                                                                                                                                                                             | `sim-telemetry` |
| `event_topic`               | the topic of the events                                                                                                                                                                                                                                | `sim-events`    |
| `topic_router`              | a function, named with `!python`, that returns the topic of a record                                                                                                                                                                                   | none            |
| `topic_serializers`         | a serializer object for each topic, from Python code. In a file, give `serializer` or `topics`                                                                                                                                                         | none            |
| `default_serializer`        | a serializer object for the other topics, from Python code. In a file, give `serializer`                                                                                                                                                               | none            |
| `include_stream_type`       | whether a message keeps the field `stream_type`                                                                                                                                                                                                        | `false`         |
| `topic_policy`              | `create`, the default, makes a missing topic, `drop_and_create` empties each at the start, `manual` makes none. A mapping of `mode`, `partitions`, `replication_factor` and `topic_configs` sets more                                                  | none            |
| `topics`                    | for each topic by name, the keys of `topic_policy` and a `serializer`                                                                                                                                                                                  | none            |
| `serializer`                | a mapping of `type` and its settings: `confluent_avro`, `confluent_json_schema`, `confluent_protobuf`, `glue_avro`, `glue_json_schema` or `glue_protobuf`                                                                                              | none            |
| `ssl`                       | `cafile`, `certfile`, `keyfile` and `password`. Set `security_protocol` too                                                                                                                                                                            | none            |
| `sasl_oauth_token_provider` | `{type: aws_msk_iam, region: <region>}` for Amazon MSK with IAM                                                                                                                                                                                        | none            |
| `own_process`               | whether the sink moves to a process of its own when records come fast: 20,000 within 2 seconds, or as many that wait. It stays in the process of the run on Windows, and when a setting is a function or an object of Python, such as a `topic_router` | `true`          |
| other keys                  | go to the producer of aiokafka, such as `security_protocol`, `linger_ms` or `acks`                                                                                                                                                                     |                 |

Parquet

| Key            | What it does                                                                                                           | Default |
| -------------- | ---------------------------------------------------------------------------------------------------------------------- | ------- |
| `default_path` | the start of the path of the files, such as `data/events.parquet`                                                      | none    |
| `filesystem`   | a mapping for other storage, such as `{type: s3, endpoint_override: ...}`. Without it, the files are on the local disk | none    |
| `path_router`  | a function, named with `!python`, that returns the path of a record, or nothing to leave it out                        | none    |

Jsonl

| Key            | What it does                                                                                                           | Default |
| -------------- | ---------------------------------------------------------------------------------------------------------------------- | ------- |
| `default_path` | the start of the path of the files, such as `data/events.jsonl`                                                        | none    |
| `filesystem`   | a mapping for other storage, such as `{type: s3, endpoint_override: ...}`. Without it, the files are on the local disk | none    |
| `path_router`  | a function, named with `!python`, that returns the path of a record, or nothing to leave it out                        | none    |

Iceberg

| Key             | What it does                                                                                        | Default  |
| --------------- | --------------------------------------------------------------------------------------------------- | -------- |
| `catalog`       | the settings of the PyIceberg catalog, such as `uri` and `warehouse`, with an optional `name`       | required |
| `default_table` | the table of the events, as `namespace.table`                                                       | none     |
| `table_router`  | a function, named with `!python`, that returns the table of a record, or nothing to leave it out    | none     |
| `schemas`       | for each table, its columns with their Iceberg types. Without it, the first batch gives the columns | none     |
| `locations`     | for each table, the place of its files in the storage                                               | none     |
| `upsert_keys`   | for each table, the key columns. A record with a key that exists replaces its row                   | none     |
| `table_policy`  | `create` makes a missing table, `drop_and_create` makes it again in each run, `manual` makes none   | `create` |

Postgres

| Key              | What it does                                                                                          | Default  |
| ---------------- | ----------------------------------------------------------------------------------------------------- | -------- |
| `connection_dsn` | the address of the database, with the login                                                           | required |
| `table_name`     | the table of the records. Without it, the one table of `tables`, or `simulation_data`                 | none     |
| `upsert_keys`    | the key columns. A record with a key that exists updates its row                                      | none     |
| `tables`         | for each table to make at the start, its `columns` with their SQL types and an optional `primary_key` | none     |
| `table_policy`   | `create` makes a missing table, `drop_and_create` makes it again in each run, `manual` makes none     | `create` |
| other keys       | go to the connection pool of asyncpg                                                                  |          |

Redis

| Key           | What it does                              | Default           |
| ------------- | ----------------------------------------- | ----------------- |
| `url`         | the address of the server, with the login | required          |
| `stream_name` | the stream that gets the records          | `simulation_data` |
| other keys    | go to `redis.from_url`                    |                   |

Http

| Key             | What it does                                                                                       | Default  |
| --------------- | -------------------------------------------------------------------------------------------------- | -------- |
| `url`           | the address that gets the records                                                                  | required |
| `method`        | `POST`, `PUT` or `PATCH`                                                                           | `POST`   |
| `headers`       | headers of every request, such as `Authorization`                                                  | none     |
| `params`        | query parameters of every request                                                                  | none     |
| `batch`         | whether a request holds a batch as a JSON array. With `false`, each record is a request of its own | `true`   |
| `max_in_flight` | with `batch: false`, the largest number of requests at the same time                               | `8`      |
| `timeout`       | seconds to wait for a connection and for each part of the answer                                   | `10.0`   |

Otlp

| Key            | What it does                                                                                              | Default                 |
| -------------- | --------------------------------------------------------------------------------------------------------- | ----------------------- |
| `endpoint`     | the address of the receiver, without `/v1/traces`                                                         | `http://127.0.0.1:4318` |
| `headers`      | headers of every request, such as `Authorization`                                                         | none                    |
| `service_name` | the name of the service in the traces and metrics                                                         | `desflow`               |
| `run_id`       | what tells this run from others. Two runs with one id write the same traces. Without it, the id is random | none                    |
| `timeout`      | seconds a batch may take, with the tries after a failure                                                  | `10.0`                  |

## batching

How many records a sink gets at once. An `egress` entry can set its own.

Type: [Batching](#batching). Optional.

| Key                   | What it does                                                        | Type    | Default  |
| --------------------- | ------------------------------------------------------------------- | ------- | -------- |
| `batch_size`          | how many records are sent at once                                   | integer | required |
| `flush_interval`      | the most simulated seconds before a batch is sent                   | number  | required |
| `max_queued_batches`  | how many batches may wait. Then the model waits for the sink        | integer | none     |
| `drain_stall_seconds` | how long the end of the run waits for a sink that makes no progress | number  | none     |

Exact rules

The `batching` section: the arguments of `with_batching`.

## stats

How much of the built-in statistics is published.

Type: [Stats](#stats) or level name. Optional.

| Key         | What it does                                                          | Type                                                 | Default |
| ----------- | --------------------------------------------------------------------- | ---------------------------------------------------- | ------- |
| `level`     | how much: `none`, `minimal`, `basic`, `typical` or `all`              | `none` or `minimal` or `basic` or `typical` or `all` |         |
| `interval`  | seconds between two readings                                          | integer or number or Duration                        | `10.0`  |
| `on_change` | `true` also publishes at each change of a resource                    | boolean                                              | `false` |
| `trace`     | `true` publishes each event of the engine, to find a fault in a model | boolean                                              | `false` |

Exact rules

The `stats` section: the built-in statistics level and how often to publish.

Written as a level alone (`stats: basic`) or as a mapping (`stats: {level: all, interval: 60}`). The interval is in seconds or a duration such as `5 min`. A mapping needs a `level`, unless it sets only `trace`, when the level is `none`. `on_change: true` also publishes a resource's readings at each `request` and `release` call on it, so it needs a level above `none`. `trace: true` publishes one record for each event the environment processes, of the kind `trace`, to the egress entries with `when: trace`.

## run

How long the model runs, and what ends it.

Type: mapping. Optional.

| Key                    | What it does                                                     | Type                                                               | Default  |
| ---------------------- | ---------------------------------------------------------------- | ------------------------------------------------------------------ | -------- |
| `until`                | when the run ends                                                | integer or number or Duration                                      | none     |
| `before`               | Python functions to call first, such as one that creates a table | list of !python reference                                          |          |
| `stop`                 | a signal or a condition that ends the run earlier                | mapping                                                            | none     |
| `drain`                | `true` stops the arrivals at `until` and finishes the open work  | boolean or [Drain](#drain)                                         | `false`  |
| `on_unhandled_failure` | what to do when a failure reaches nobody                         | `stop` or `continue`                                               | `"stop"` |
| `segments`             | parts of the run, with a reading after each                      | list of [RunSegment](#runsegment) or [SegmentEvery](#segmentevery) | none     |
| `steps`                | `true` publishes a record after each event of the engine         | boolean                                                            | `false`  |
| `sync`                 | `true` starts the pacing clock when the run starts               | boolean                                                            | `false`  |

Exact rules

The `run` section.

`before` lists `!python` functions called with no arguments before the run starts, for setup such as creating topics or tables. `stop` ends the run before `until` at the next firing of a signal, `{signal: name}`, or when a condition first holds, `{condition: ...}`. `drain`, `true` or `{limit: 1 h}`, stops the arrivals at `until` and runs on until no entity is left in the model.

`segments` runs the model in parts and publishes a reading after each, as a SimPy program that calls `env.run(until=...)` in a loop does: a list of `RunSegment`, or `{every: <time>}` for equal parts up to `until`. `steps: true` publishes `system.simulation.step`, `{step, now, peek}`, after each model event, as a loop of `env.step()` and `env.peek()` reads them. `sync: true` calls `env.sync()` as the run starts. A run with no `until` ends when no model event is left, except that a list of segments with no `until` whose last entry has an `until` or a `stop` ends there, as a SimPy program that stops calling `env.run` does; a last entry `{}` runs to the end.

### Drain

A `run.drain` mapping: the longest a drain may run after `until`.

| Key     | What it does                      | Type               | Default |
| ------- | --------------------------------- | ------------------ | ------- |
| `limit` | the longest time that it may take | number or Duration | none    |

### RunSegment

A `run.segments` entry: the run goes on to `until` or to `stop`, then waits for the next entry.

| Key     | What it does                               | Type                                  | Default |
| ------- | ------------------------------------------ | ------------------------------------- | ------- |
| `until` | when this part ends                        | integer or number or text or Duration | none    |
| `stop`  | a signal or a condition that ends it       | mapping                               | none    |
| `look`  | a task that reads the model at that moment | text                                  | none    |
| `sync`  | `true` starts the pacing clock again here  | boolean                               | `false` |

Exact rules

An entry has at most one of `until` and `stop`; `{}` runs to the end. After the segment stops, `look` names a task whose new entity reads the model before any event at the stop time runs, and `sync` re-anchors the wall clock at the start of the segment. A record at `system.simulation.segment` reports `index`, `now` and `peek` (null when no model event is left) as the segment ends.

### SegmentEvery

`run.segments: {every: 10 s}`: a segment every `every` seconds up to `run.until`.

| Key     | What it does            | Type                                  | Default  |
| ------- | ----------------------- | ------------------------------------- | -------- |
| `every` | the length of each part | integer or number or text or Duration | required |

## tests

What the model must give, checked by `desflow test`.

Type: list of [BlueprintTest](#tests). Optional.

| Key      | What it does                     | Type                                                                       | Default  |
| -------- | -------------------------------- | -------------------------------------------------------------------------- | -------- |
| `name`   | its name in the output           | text                                                                       | required |
| `seed`   | the seed to run with             | integer                                                                    | none     |
| `until`  | when the run ends                | integer or number or text or Duration                                      | none     |
| `expect` | the statistics that it must give | mapping of names to [ExpectedWithin](#expectedwithin) or integer or number |          |

Exact rules

A `tests` entry: the statistics a model must give at one seed, checked by `desflow test`.

`expect` maps a statistic name, as `measures` in an experiment file names it (`tasks.pack_order.finished`), to the number it must have, or to `{value, within}` for a tolerance. A number is compared exactly. `seed` defaults to the file's `simulation.random_seed` and `until` to `run.until`. The entry runs the model once, unpaced, with no ingress and no egress, so a test contacts no service.

A test states the measures at one seed in one version of desflow. A new release may draw its random numbers differently, so a test does not promise that exact seeded records or values stay the same across versions; run `desflow test --fix` to write the new values and read them before you keep them.

### ExpectedWithin

An `expect` value with a tolerance: the measured statistic passes when it is within `within` of `value`, in absolute terms.

| Key      | What it does                      | Type              | Default  |
| -------- | --------------------------------- | ----------------- | -------- |
| `value`  | the expected number               | integer or number | required |
| `within` | how far the result may be from it | integer or number | required |

Exact rules

Use it for a value whose last digits change with the platform's floating point.

## pattern

What an AI agent reads about the model on the server, and what it may change.

Type: [Pattern](#pattern). Optional.

| Key           | What it does                                               | Type                                          | Default  |
| ------------- | ---------------------------------------------------------- | --------------------------------------------- | -------- |
| `description` | what the model shows, in a few sentences                   | text                                          | required |
| `tags`        | words to find it by                                        | list of text                                  |          |
| `adjustable`  | the parameters that an agent may change, with their limits | mapping of names to [Adjustable](#adjustable) |          |

Exact rules

The `pattern` block: what a program or an AI agent reads to find a simulation on the server, and the parameters that it may change.

`adjustable` maps a registry path to its limits. A path that is not listed cannot be changed through the server's MCP tools. The pages and the REST API still change every parameter.

### Adjustable

What an agent may do with one parameter.

| Key        | What it does                                        | Type               | Default |
| ---------- | --------------------------------------------------- | ------------------ | ------- |
| `min`      | the lowest value                                    | integer or number  | none    |
| `max`      | the highest value                                   | integer or number  | none    |
| `max_step` | the most that one change may move it                | integer or number  | none    |
| `pace`     | the real time that must pass before the next change | number or Duration | `1.0`   |
| `unit`     | the unit, to show beside the value                  | text               | none    |

Exact rules

`min` and `max` hold for a value that a run starts with and for a live change, `max_step` and `pace` for a live change.

`max_step` is the most that one change moves a number. `pace` is the real time, in seconds or as a duration, before the same parameter can be changed again.

## evaluation

An evaluation of an AI agent, with a hidden fault.

Type: [Evaluation](#evaluation). Optional.

| Key         | What it does                                              | Type                                | Default  |
| ----------- | --------------------------------------------------------- | ----------------------------------- | -------- |
| `task`      | what the agent is asked to do                             | text                                | required |
| `until`     | when the run ends                                         | number or Duration                  | none     |
| `faults`    | the faults to choose from, by name                        | mapping of names to [Fault](#fault) | required |
| `no_fault`  | the share of the evaluations without a fault, from 0 to 1 | number                              | `0.0`    |
| `goal`      | what the model must reach after the answer                | [Goal](#goal)                       | none     |
| `max_calls` | how many calls the agent may make                         | integer                             | `200`    |
| `idle`      | the real time without a call that ends the evaluation     | number or Duration                  | `3600.0` |

Exact rules

The `evaluation` block: a task for an AI agent, with faults that the server plants without saying so, and how the answer is scored.

`faults` maps a name to a fault. The seed decides which one is planted and when, and `no_fault` is the share of the evaluations with none. The agent may make `max_calls` calls, and an evaluation without a call for `idle` of real time ends.

### Fault

A fault: the `steps` that are all applied at the time `at`, counted from the start of the run.

| Key     | What it does                    | Type                                          | Default  |
| ------- | ------------------------------- | --------------------------------------------- | -------- |
| `steps` | the changes that make the fault | list of [FaultStep](#faultstep)               | required |
| `at`    | when it begins                  | [FaultTime](#faulttime) or number or Duration | required |

Exact rules

`at` is a time, or `{gen: uniform, low: ..., high: ...}`.

### FaultStep

One change that a fault makes: the registry `path`, its new `value`, and a `key` for one entry of a mapping, as in a `scenario` step.

| Key     | What it does                  | Type      | Default  |
| ------- | ----------------------------- | --------- | -------- |
| `path`  | the registry path to set      | text      | required |
| `value` | the new value                 | any value | required |
| `key`   | one key of a mapping variable | text      | none     |

### FaultTime

A time drawn evenly between `low` and `high`, with the seed of the evaluation.

| Key    | What it does                                       | Type               | Default  |
| ------ | -------------------------------------------------- | ------------------ | -------- |
| `gen`  | `uniform`: every time between the two is as likely | text               | required |
| `low`  | the earliest time                                  | number or Duration | required |
| `high` | the latest time                                    | number or Duration | required |

### Goal

What the model must reach after the answer: a `measure`, such as `tasks.pack_order.wait_mean`, that is at most `max`, at least `min`, or both.

| Key       | What it does                                        | Type              | Default  |
| --------- | --------------------------------------------------- | ----------------- | -------- |
| `measure` | the statistic, such as `tasks.pack_order.wait_mean` | text              | required |
| `min`     | the least it must be                                | integer or number | none     |
| `max`     | the most it may be                                  | integer or number | none     |

Exact rules

The statistics start again when the agent has answered.

## Generators

A value place takes a constant or a generator: a mapping with a `gen` key that names its kind. `null_rate`, `unique`, `omit_rate` and `omit_when` go on any kind.

The [Generators](https://jaehyeon.me/desflow/latest/generators/index.md) section has a page for each kind, with its keys and an example.
