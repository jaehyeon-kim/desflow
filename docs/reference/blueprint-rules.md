# Blueprint Rules

This page holds the exact rules for how desflow reads a blueprint. To learn blueprints, start with [YAML Blueprints](../build-a-model/ways-to-write-it/yaml-blueprints.md).

---

## Order of Processing

A file goes through five steps, and any of them can stop it with a `BlueprintError` before the run starts:

![from_yaml and desflow run read the file, check every field, check the names, build the context and check the paths, in that order, and return a SimulationContext; any step that fails raises BlueprintError with the file and line](../assets/diagrams/blueprint-loading.png)

1. **Read the file.** `${VAR}` is replaced while each scalar is read, `!python module.attribute` imports the module and returns the attribute, `!include path` reads a mapping from another YAML file relative to this one, and every key's line is kept in a source map. The rest is plain YAML, except that the key `on` of a task, a signal, an experiment check and a `switch` is read as text, and so are the keys `yes`, `no`, `on` and `off` of a `switch`'s `cases` and a `weighted`'s `options`. A key written twice in one mapping is refused at its second line, and the error names both lines. Elsewhere, two keys that YAML reads as one value, such as `yes` and `true`, are refused the same way.
2. **Check every field.** Unknown keys are refused, so a misspelt key is reported rather than ignored. A distribution parameter out of range, `true`, NaN, or one the family does not take, is refused here. Every expression place is checked at its line, a capacity below 0 is refused, and a refusal under a field that takes a name or a mapping reports only the member that matches, with no type or class name. Every relative time is read against one `now`. A `spawn` `after` and a `fire` `after` must be above 0. `simulation.environment` must be a subclass of `DynamicRealtimeEnvironment`. All validation errors are reported at once.
3. **Check the names.** Each name in the file must exist and fit where it is used:
    - Every service, resource, store, container and next task that a task names exists.
    - Every task's `spawn` and `on:` spawn names a task that does not share an arrival's name.
    - A `subscribe` names a task or a signal.
    - An `on:` fire names a signal, and an `on:` interrupt names a task.
    - An `on:` `fire ... from` names a signal or a task. The task must run on the same entity as the `on:` list. For a task's list, that is the entity of the task that holds the list. For a signal's list, it is the entity of a task that fires the signal.
    - Every `level.<name>` in an expression names a store or a container, and every `users.<name>` and `queue.<name>` names a resource.
    - A name is used in one of resources, stores, containers and signals, and holds no dot or space.
    - A task's `priority` needs a resource with `queue: priority`.
    - Resources and stores have whole-number capacities.
    - An `on:` fire with `urgent`, `after` or `priority` names a signal with `once: true`. A `priority` is a whole number and is refused with `urgent`.
    - A `fail` is refused with `from`, and `defused` needs `fail`. A `fail_reason` needs a `fail` condition.
    - A `listen` names one of `signal` and `handle`, an `index` needs a `handle`, and the signal or handle is declared.
    - A `when` or a generator `value` in a signal's `on:` that reads `wait.<branch>` is refused, because a signal's entries run with no wait in scope. So is an `each.index` or `each.value` read outside the branch of an `each`.
    - A scenario step's interrupt `where` reads `wait.<branch>` only for a branch of the wait of the task it interrupts.
4. **Build the context.** The builder calls are made in the order a script would make them: the simulation, ingress, egress, batching, stats, resources, stores, containers, variables, services, arrivals, tasks, arrival loops, processes, telemetry, the scenario and the incidents.
5. **Check the paths.** Every scenario `path`, and every `registry["..."]` that an expression reads, is checked against the paths the run will have. Every scenario `value` must convert to the type its path holds.

## Python References

`!python module.attribute` imports `module` and returns its `attribute`: a function, a class, a dictionary or a constant. The longest prefix that is a module is imported, and the rest is read as attributes. The folder of the YAML file is added to the front of `sys.path`, so a module beside the blueprint is found from any working directory, and two blueprints in different folders that each have a `logic.py` use their own, also when one command loads both. The exception is a module that the process imported before it loaded its first blueprint, such as `random` or another standard library module: every blueprint uses that module, not a file of the same name beside it. Give a module beside a blueprint a name that no standard library module or installed package has. `${VAR}` is replaced inside a reference too. Every reference is resolved when the file is loaded, so a wrong one fails before the run starts, with the file and line:

![A !python value such as call_python_ranking.top_products imports the longest prefix that is a module and returns the rest, which the blueprint uses as a gen: call function or a class built from type; a missing module or attribute raises BlueprintError](../assets/diagrams/python-reference.png)

---

## Environment Variables and Includes

| You write | What happens |
|---|---|
| `${VAR}` | the variable's value. When it is not set, the load stops and names the line |
| `${VAR:-default}` | the default when the variable is not set or is empty. The default cannot hold another `${` |
| `$${` | the text `${` |
| `!include path` | the mapping of another YAML file. The path starts from the file that names it |
| `!include {file: path, spawn: pack}` | the same, with keys added. A key that the file already has is refused |

`${VAR}`, `!python` and `!include` work in an included file too. A file that includes itself, also through another file, is refused. A file with no `!python` is read by `yaml.SafeLoader`, and loading it imports only the connectors that its `type` entries name.

---

## Times

A time in a blueprint is a number of seconds or a duration such as `90 s`, `10 min`, `2 hours` or `1 week`: `run.until`, a scenario step's `at`, `simulation.warmup`, a stats `interval`, and every time-valued distribution parameter. `rate` is the exception: it is a number per second. A text that is a plain number, such as `"5"` or `"1e-3"`, is that many seconds. A time place refuses NaN, `true` and a negative number, with the place named in the error. Infinity is refused where a time must end, such as `factor`, `initial_time`, a scenario `at` and a segment `every`, and elsewhere it means no limit. `factor` is a number, not a time, so `"2 min"` is refused.

`logical_start_time` and `go_live_at` are instants: `now`, a signed duration from now such as `-1d` or `-10m`, or an ISO datetime such as `2026-01-01T00:00:00`. Both are read against one moment, when the file is loaded, so `-10m` and `now` are exactly ten minutes apart. `now`, the relative forms and an ISO datetime without an offset are read in `simulation.timezone`, whose default [Time and Run Control](../build-a-model/time-and-run-control/index.md#time-zone) gives.

---

## Previews

`desflow run FILE --sample N` prints the first `N` events. `--stdout` prints every record of a normal run.

| | `--sample N` | `--stdout` |
|---|---|---|
| Speed | as fast as it can (`factor` 0) | as the file says |
| `logical_start_time`, `random_seed` | kept | kept |
| `go_live_at` and ingress | left out | kept |
| `run.before` | left out, with a warning | left out, with a warning |
| Telemetry | printed, and not counted in `N` | printed |
| `system.simulation.lag_seconds` | not printed | not printed |

Both replace every sink with one JSON console, and a second one for labels when the file has a `when: labels` entry. Only the `type` of the sinks they replace is checked. Their `config` is checked by a run that uses them.

| Combination | Result |
|---|---|
| `--sample` with `--stdout` | Allowed. `--stdout` adds nothing. |
| `--sample` with `--until`, or a file with `run.until` | The run ends at whichever comes first. When `until` comes first, stderr says `sample ended at until with k of N events`. A model that runs out of events first ends the sample too, with exit code 0 and `sample ended with no events left, with k of N events`. |
| `--sample` on a file with `go_live_at` | A backfill-then-live file prints its first history events. `when: history` and `when: live` have no effect, because their entries are replaced. |
| `--sample` on a file that publishes no events | It runs until `until` or Ctrl+C, printing telemetry. |
| `--stdout` on a file with several egress entries | One console prints each record once. Per-entry `batch_size` and `flush_interval` are dropped with the entries, and the `batching` section applies. |
| `--sample` or `--stdout` with `--replications` | Usage error, exit code 2: both print one run. |
| `--sample 0` | Usage error, exit code 2. |

---

## Generator Places

A generator works in a `payload`, `attributes`, `set`, a store's `items`, the `value` of an `on:` entry, a `fire`, a timeout and a scenario step, an interrupt's `cause`, and a scenario `record`.

- **Depth.** In a `payload`, `set`, `attributes` or scenario `record`, a mapping with a `gen` key is a generator at any depth. A `gen` key directly under `set`, `attributes` or a `record` is a field name. A nested mapping keeps any key other than `gen`, such as a number or a date.
- **Data.** `{gen: literal, value: ...}` keeps a mapping as data. A mapping with no `gen` key in an `on:` or `fire` value is data, and a generator nested in it, or a nested `gen` inside an `on:` value, is stored as written. A mapping or list in a `put.item` is read as a payload is, so a generator nested at any depth is evaluated as the put is made.
- **Text.** Text in a value place stays text. `"attr.k * 3"` is that string, and `{gen: expr, expr: "attr.k * 3"}` evaluates it.
- **Files.** A `row` reads its file from the blueprint's folder when the file loads. A cell of digits is a number, so leading zeros are lost: write them with `{gen: format, template: "{n:05d}"}`.
- **Seeds.** Each generator draws from a random stream of its own, made from the run's seed and the generator's place in the file. Adding a field to a mapping moves no other generator's draws. Inserting an item into a list, a scenario step or an `on:` entry moves the draws of the items after it. Each `fake` has its own Faker, and a `sample` of a service draws from the generator's own stream, so the service's draws stay as they were.
- **Templates.** A `format` fills a `template` from `names` and the task's vars. It reads an attribute of the entity as `{attr.<name>}`, and an item or field of one as `{attr.pair[0]}` or `{attr.delivery[slot]}`. A missing attribute fails the run with an error that names it. An arrival's `vars`, `key` and `count` run before the entity has attributes, so a template there that reads `attr` is refused when the blueprint loads. A name that starts with `_`, such as `{attr.__class__}`, is refused too.

---

## Unique Values

`unique: true` on a generator gives each value once. It also works on a value built only from vars, such as a `format`. When such a value repeats, the task's `vars` and `finish_vars` are drawn again and the whole payload is made again, so every field of the record belongs together:

```yaml title="docs/snippets/yaml/unique_reviews.yaml"
# A unique value built from vars: each review text is new, and when a text repeats,
# the task's vars are drawn again and the whole record is made again.
#
# Run it with: desflow run unique_reviews.yaml

simulation: {sim_id: Shop, factor: 0, random_seed: 7}

egress:
  - {type: Console}

arrivals:
  reviews: {initial: 6, spawn: review}

tasks:
  review:
    vars:
      opener: {gen: one_of, choices: [The, My]}
      product: {gen: one_of, choices: [kettle, lamp, radio]}
    payload:
      number: {gen: sequence, start: 1}
      product: {gen: var, name: product}
      text: {gen: format, template: "{opener} {product} works.", unique: true}
```

Each text is new, and each record's `product` is the product of its text:

<!-- records: unique-reviews -->
```text
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'reviews-1', 'task': 'review', 'instance': 0, 'value': {'number': 1, 'product': 'kettle', 'text': 'My kettle works.'}}
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'reviews-2', 'task': 'review', 'instance': 1, 'value': {'number': 2, 'product': 'lamp', 'text': 'My lamp works.'}}
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'reviews-3', 'task': 'review', 'instance': 2, 'value': {'number': 3, 'product': 'radio', 'text': 'The radio works.'}}
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'reviews-4', 'task': 'review', 'instance': 3, 'value': {'number': 4, 'product': 'lamp', 'text': 'The lamp works.'}}
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'reviews-5', 'task': 'review', 'instance': 4, 'value': {'number': 5, 'product': 'kettle', 'text': 'The kettle works.'}}
[EVT] {'sim_ts': 0.0, 'timestamp': '...', 'key': 'reviews-6', 'task': 'review', 'instance': 5, 'value': {'number': 6, 'product': 'radio', 'text': 'My radio works.'}}
```

- A failed try gives back its `unique` values and its `sequence` numbers. Every other generator draws again.
- After 1000 tries the task fails with the message a `unique` generator gives when its values run out.
- A `unique` value that draws by itself, such as a `format` whose `names` hold an `integer`, draws again on its own and keeps the vars.
- A task with `on_start`, or with a `service_time` that reads a var, draws its `vars` before it finishes, and those are not drawn again. A `unique` value that reads only them fails at its first repeat.

---

## Full Files

??? example "Full files"

    ```yaml title="docs/snippets/yaml/unique_reviews.yaml"
    # A unique value built from vars: each review text is new, and when a text repeats,
    # the task's vars are drawn again and the whole record is made again.
    #
    # Run it with: desflow run unique_reviews.yaml

    simulation: {sim_id: Shop, factor: 0, random_seed: 7}

    egress:
      - {type: Console}

    arrivals:
      reviews: {initial: 6, spawn: review}

    tasks:
      review:
        vars:
          opener: {gen: one_of, choices: [The, My]}
          product: {gen: one_of, choices: [kettle, lamp, radio]}
        payload:
          number: {gen: sequence, start: 1}
          product: {gen: var, name: product}
          text: {gen: format, template: "{opener} {product} works.", unique: true}
    ```
