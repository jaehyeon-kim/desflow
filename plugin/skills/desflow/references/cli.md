# Commands

The help of every `desflow` command, generated from the command's code.

- [`desflow`](#desflow)
- [`desflow run`](#desflow-run)
- [`desflow check`](#desflow-check)
- [`desflow test`](#desflow-test)
- [`desflow explain`](#desflow-explain)
- [`desflow profile`](#desflow-profile)
- [`desflow experiment`](#desflow-experiment)
- [`desflow report`](#desflow-report)
- [`desflow warmup`](#desflow-warmup)
- [`desflow fit`](#desflow-fit)
- [`desflow dist`](#desflow-dist)
- [`desflow discover`](#desflow-discover)
- [`desflow payload`](#desflow-payload)
- [`desflow compare`](#desflow-compare)
- [`desflow schema`](#desflow-schema)
- [`desflow serve`](#desflow-serve)
- [`desflow worker`](#desflow-worker)
- [`desflow clean`](#desflow-clean)
- [`desflow mcp`](#desflow-mcp)
- [`desflow examples`](#desflow-examples)
- [`desflow examples list`](#desflow-examples-list)
- [`desflow examples get`](#desflow-examples-get)
- [`desflow remote`](#desflow-remote)
- [`desflow remote status`](#desflow-remote-status)
- [`desflow remote sim`](#desflow-remote-sim)
- [`desflow remote sim list`](#desflow-remote-sim-list)
- [`desflow remote sim show`](#desflow-remote-sim-show)
- [`desflow remote sim push`](#desflow-remote-sim-push)
- [`desflow remote sim delete`](#desflow-remote-sim-delete)
- [`desflow remote run`](#desflow-remote-run)
- [`desflow remote run start`](#desflow-remote-run-start)
- [`desflow remote run list`](#desflow-remote-run-list)
- [`desflow remote run show`](#desflow-remote-run-show)
- [`desflow remote run set`](#desflow-remote-run-set)
- [`desflow remote run stop`](#desflow-remote-run-stop)
- [`desflow remote run log`](#desflow-remote-run-log)
- [`desflow remote run records`](#desflow-remote-run-records)
- [`desflow remote run telemetry`](#desflow-remote-run-telemetry)
- [`desflow remote schedule`](#desflow-remote-schedule)
- [`desflow remote schedule list`](#desflow-remote-schedule-list)
- [`desflow remote schedule show`](#desflow-remote-schedule-show)
- [`desflow remote schedule create`](#desflow-remote-schedule-create)
- [`desflow remote schedule change`](#desflow-remote-schedule-change)
- [`desflow remote schedule delete`](#desflow-remote-schedule-delete)
- [`desflow remote secret`](#desflow-remote-secret)
- [`desflow remote secret list`](#desflow-remote-secret-list)
- [`desflow remote secret set`](#desflow-remote-secret-set)
- [`desflow remote secret delete`](#desflow-remote-secret-delete)
- [`desflow remote evaluation`](#desflow-remote-evaluation)
- [`desflow remote evaluation list`](#desflow-remote-evaluation-list)
- [`desflow remote evaluation show`](#desflow-remote-evaluation-show)
- [`desflow remote evaluation start`](#desflow-remote-evaluation-start)

## `desflow`

```text
Usage: desflow [OPTIONS] COMMAND [ARGS]...

  Run, explain and analyse desflow simulations, fit their inputs, and download
  the examples.

Options:
  --version  Print the installed version and exit.
  --help     Show this message and exit.

Commands:
  run         Build the simulation in FILE and run it, or run replications...
  check       Check that each simulation in FILE...
  test        Run the tests of each file in FILE...
  explain     Show the model in SOURCE as a graph, with its utilisation,...
  profile     Show where the time of a run of FILE goes.
  experiment  Run the experiment in FILE and write its artifacts and report.
  report      Build the report of an experiment again from the artifacts in...
  warmup      Suggest a warm-up: the time from which each measure has settled.
  fit         Write a blueprint of one step of LOG: the distribution of its...
  dist        List the distribution families, or convert parameters to a...
  discover    Write a blueprint from LOG: its tasks, routes, service times,...
  payload     Write a blueprint that makes records like those of FILE, with...
  compare     Compare LOG with SIMULATED: the order of activities,...
  schema      Print the blueprint JSON Schema.
  serve       Run the simulation server, with its pages and its REST API.
  worker      Run simulations for a desflow server, on this machine or...
  clean       Delete old runs of the server, with their logs, telemetry and...
  mcp         Serve the desflow commands as MCP tools to an AI assistant on...
  examples    List the examples, or download one at the version you have...
  remote      Use a running desflow server: upload simulations, run them,...

  Examples:

    # Run a blueprint, sending its records to its sinks

    $ desflow run shop.yaml

    # Print the first five events, with no services

    $ desflow run shop.yaml --sample 5

    # Find the bottleneck before running

    $ desflow explain shop.yaml

    # List the examples, then download one

    $ desflow examples list

    $ desflow examples get local
```

## `desflow run`

```text
Usage: desflow run [OPTIONS] {FILE}

  Build the simulation in FILE and run it, or run replications of it.

  FILE is a YAML blueprint, or a Python file with a module-level
  `SimulationContext` or `LowLevelModel`. A Python file is imported, so its `if
  __name__ == "__main__":` block does not run; give the end with --until.

Arguments:
  FILE <file>  The simulation: a YAML blueprint, or a builder or low-level
               Python file.  [required]

Options:
  --until TIME          Simulation time to stop at, in seconds or as a duration
                        such as '10 min'. Overrides run.until in the file.
  --seed N              The random seed. Overrides simulation.random_seed in the
                        file. A run without one logs the seed it drew, with the
                        command that repeats it.
  --drain               At the end time, stop the arrivals and keep running
                        until every entity in the model has left. Sets run.drain
                        in the file to true.
  --replications N      Run N replications unpaced, with seeds spawned from the
                        seed, and print the mean and confidence interval of each
                        statistic.  [x>=2]
  --level <float>       The confidence level of the replications' intervals,
                        between 0 and 1.  [default: 0.95]
  --measure NAME        A statistic to summarise, such as tasks.pack.wait_mean;
                        repeat it for more. Defaults to every statistic the run
                        publishes, at least up to typical.
  --workers N           Replications run at once, each in its own process.
                        [default: 1; x>=1]
  --precision SHARE     Add replications to the first N, which are then 10 or
                        more, until the half-width of every --measure is at most
                        this share of its mean, such as 0.05 for 5%.
  --max-replications N  The most replications --precision runs.  [default: 100]
  --split N             Run the model as N runs that go on in step, each in its
                        own process with its share of the arrivals. Overrides
                        run.split.runs in the file; 1 runs the model as one.
                        [x>=1]
  --window TIME         With a split, the simulated time after which each run
                        sees the changes of the others, in seconds or as a
                        duration such as '1 hour'. Overrides run.split.window in
                        the file.
  --part I              Do only run I of the split, from 1, in this process,
                        while other computers do the others with the same
                        command. Needs --store and --job.  [x>=1]
  --store URL           With --part, the Redis server through which the runs
                        swap their changes, such as redis://host:6379. Set
                        DESFLOW_SPLIT_STORE instead when it holds a password,
                        because others can see a command line.
  --job NAME            With --part, the name of the job, which is the same for
                        all its parts and for no other job in the store.
  --sample N            Print the first N events as JSON lines, unpaced, with no
                        ingress and no real sinks.  [x>=1]
  --stdout              Print every record except the
                        system.simulation.lag_seconds readings as a JSON line,
                        instead of writing to the file's sinks. The lag readings
                        describe the wall clock, not the model.
  --summary PATH        When the run ends, write its statistics to PATH as one
                        JSON file, or with --replications the summary and every
                        replication's values. A single run then keeps its
                        statistics at the typical level or above, so a model
                        with sinks also sends them its statistics telemetry. A
                        file already at PATH is removed when the run starts, and
                        a run that fails or is stopped writes none. A run whose
                        sinks lost records writes it and exits with 1.
  --var NAME=VALUE      Fill ${NAME} in the file and in the files it includes,
                        before the environment does. A Python file reads it with
                        os.environ. Repeat it for more.
  --watch               Run in a child process, and run again whenever the file
                        or a .py file beside it changes. Needs the watch extra.
  --log-level LEVEL     How much desflow logs: debug, info, warning or error.
                        Overrides simulation.log_level in the file. Defaults to
                        info.
  --help                Show this message and exit.

  Examples:

    # Run a blueprint, sending its records to its sinks

    $ desflow run shop.yaml

    # Print the first five events, with no services

    $ desflow run shop.yaml --sample 5

    # Print every record as a JSON line instead of sending it

    $ desflow run shop.yaml --stdout

    # Run 20 replications and print the mean and interval of each statistic

    $ desflow run shop.yaml --replications 20 --seed 7

    # Write the statistics of the run to a JSON file

    $ desflow run shop.yaml --summary result.json

    # Print the first five events again whenever the file changes

    $ desflow run shop.yaml --sample 5 --watch
```

## `desflow check`

```text
Usage: desflow check [OPTIONS] {FILE...}...

  Check that each simulation in FILE... builds, without running it.

  It reports what `desflow run` reports before the clock starts: YAML errors,
  unknown keys, missing names, unset variables, `!python` references that cannot
  be imported, and connectors whose extra is missing or whose settings are
  refused. A Parquet, Jsonl or Iceberg connector, in a blueprint or a Python
  file, is refused when its extra is not installed. It also reports a `tests`
  entry with no seed in a file with none, as `desflow test` does, and an
  expression with a part that always fails, such as text added to a number,
  which a run finds only when it reaches it. It warns about an expression with
  more than 5 operations, which is easier to read as several vars. It warns
  about a run with no end: an arrival with a `dist` or a `gap` and no
  `max_events`, in a file with no `run.until`, `run.stop` or `run.segments`. It
  does not call `run.before`, contact a broker, a database or a catalog, or run
  a `!python` function. Importing a `!python` module runs its top-level code, as
  `desflow run` does. A Python file has a module-level `SimulationContext` or
  `LowLevelModel`. It is imported as `desflow run` imports it, so an import
  whose extra is missing is reported; its `if __name__ == "__main__":` block
  does not run. The function of a low-level model is called, and none of its
  processes runs. An error or a `sys.exit` of the file's code is one line, with
  the file, its line and the error's type. Prints `ok FILE (sim_id ID)` for each
  valid file and every error of an invalid one, and exits 1 if any file is
  invalid.

Arguments:
  FILE... <list[Path]>  The simulations: YAML blueprints, or builder or low-
                        level Python files.  [required]

Options:
  --var NAME=VALUE  Fill ${NAME} in the files and in the files they include,
                    before the environment does. A Python file reads it with
                    os.environ. Repeat it for more.
  --help            Show this message and exit.

  Examples:

    # Check one blueprint without running it

    $ desflow check shop.yaml

    # Check every blueprint in a folder, as a pre-commit hook does

    $ desflow check examples/*.yaml

    # Check a Python file, in the builder or the low-level form

    $ desflow check shop.py
```

## `desflow test`

```text
Usage: desflow test [OPTIONS] {FILE...}...

  Run the tests of each file in FILE... and report the statistics that differ.

  A test names a seed, an end time and the statistics its run must give, such as
  tasks.pack_order.finished. It runs the model once, unpaced, with no ingress
  and no egress, so a test contacts no service. A test states its measures at
  one seed in one version of desflow: a new release may draw its random numbers
  differently, so exact seeded values are not promised across versions. Run it
  with --fix after an upgrade or a deliberate change and read the changes. A
  Python file reads its tests from a tests.yaml in its folder.

  Prints ok for each passing test, and each difference of a failing one. Exits 1
  if any test fails.

Arguments:
  FILE... <list[Path]>  The simulations: YAML blueprints, or builder or low-
                        level Python files with a tests.yaml beside them.
                        [required]

Options:
  --fix             Write the statistics the runs gave into the expect values
                    that differ, and into a test with none, instead of reporting
                    differences. Read the changes before you keep them.
  --var NAME=VALUE  Fill ${NAME} in a blueprint and in the files it includes,
                    before the environment does. A Python file reads it with
                    os.environ. Repeat it for more.
  --help            Show this message and exit.

  Examples:

    # Check the tests in a blueprint

    $ desflow test shop.yaml

    # Write the statistics the runs gave into the expect values, then read them

    $ desflow test shop.yaml --fix
```

## `desflow explain`

```text
Usage: desflow explain [OPTIONS] {SOURCE}

  Show the model in SOURCE as a graph, with its utilisation, status, waits and
  tuning hints where the queueing formulas apply, and why where they do not.

Arguments:
  SOURCE <str>  A YAML blueprint, or a builder Python file with a module-level
                SimulationContext, local or a URI such as
                s3://bucket/sims/shop.yaml.  [required]

Options:
  --json            Print the explanation as JSON (schema_version 0,
                    experimental).
  --verify          Also run the model unpaced and compare its statistics with
                    the analysis.
  --until TIME      With --verify: the end of the run, in seconds or as a
                    duration such as '10 min'. Overrides run.until in the file.
  --seed N          With --verify: the run's seed. Overrides the model's own.
  --replications N  With --verify: run N times and compare with each measure's
                    95% interval, instead of one run within 10 percent.  [x>=2]
  --target T        The utilisation the hints aim for, above 0 and at most 10;
                    at 1 or above the hints are for deliberate overload.
                    [default: 0.85]
  --help            Show this message and exit.

  Examples:

    # Show the graph, the utilisation and the bottleneck

    $ desflow explain shop.yaml

    # Size each resource for a utilisation of 0.7

    $ desflow explain shop.yaml --target 0.7

    # Compare the formulas with 10 replications of the model

    $ desflow explain shop.yaml --verify --replications 10

    # Print the result as JSON

    $ desflow explain shop.yaml --json
```

## `desflow profile`

```text
Usage: desflow profile [OPTIONS] {FILE}

  Show where the time of a run of FILE goes.

  It runs the model several times, each time as fast as the computer can, so
  nothing else should use the computer meanwhile. Without --split it shows the
  share of each part of desflow in the time of one run. With --split it shows in
  seconds what comes on top of an Nth of the work.

Arguments:
  FILE <file>  The simulation: a YAML blueprint, or a builder or low-level
               Python file.  [required]

Options:
  --split N         Show what keeps a split into N runs from taking an Nth of
                    the time of one run. FILE says what the runs share, as for
                    desflow run --split.  [x>=2]
  --window TIME     With --split, the simulated time after which each run sees
                    the changes of the others, in seconds or as a duration such
                    as '1 hour'. Overrides run.split.window in the file.
  --store URL       With --split, let the runs swap their changes through this
                    Redis, as runs on several computers do.
  --until TIME      Simulation time to stop at, in seconds or as a duration such
                    as '10 days'. Overrides run.until in the file.
  --drain           At the end time, stop the arrivals and keep running until
                    every entity in the model has left. Sets run.drain in the
                    file to true.
  --seed N          The random seed. Overrides simulation.random_seed in the
                    file.
  --var NAME=VALUE  Fill ${NAME} in the file, before the environment does. A
                    Python file reads it with os.environ. Repeat it for more.
  --sinks           Measure the sinks of the model too, which then get the
                    records. Without it the records are made and dropped.
  --json            Print the result as JSON (schema_version 0, experimental).
  --help            Show this message and exit.

  Examples:

    # Which part of desflow takes the time of a run?

    $ desflow profile shop.yaml --until '10 days'

    # Why is a split into 8 runs not 8 times as fast?

    $ desflow profile shop.yaml --split 8

    # Try a longer window

    $ desflow profile shop.yaml --split 8 --window '1 day'

    # Print the result as JSON

    $ desflow profile shop.yaml --json
```

## `desflow experiment`

```text
Usage: desflow experiment [OPTIONS] {FILE}

  Run the experiment in FILE and write its artifacts and report.

  Exits 1 if a check fails, or no setting of a search keeps its limits.

Arguments:
  FILE <file>  The experiment file.  [required]

Options:
  --output FOLDER  Where to write the artifacts. Overrides output in the file.
  --help           Show this message and exit.

  Examples:

    # Run an experiment and write its results to a folder

    $ desflow experiment experiment.yaml --output results
```

## `desflow report`

```text
Usage: desflow report [OPTIONS] {FOLDER}

  Build the report of an experiment again from the artifacts in FOLDER.

Arguments:
  FOLDER <dir>  An experiment's output folder, with its experiment.json.
                [required]

Options:
  --help  Show this message and exit.

  Examples:

    # Build the report again from an experiment's results

    $ desflow report results
```

## `desflow warmup`

```text
Usage: desflow warmup [OPTIONS] {FILE}

  Suggest a warm-up: the time from which each measure has settled.

  Runs FILE from empty with several seeds and averages each measure over equal
  windows. Exits 1 when a measure has not settled by half of the run.

Arguments:
  FILE <file>  The simulation: a YAML blueprint, or a builder or low-level
               Python file.  [required]

Options:
  --measure NAME    A statistic the study reports, such as tasks.pack.wait_mean;
                    repeat it for more.  [required]
  --until TIME      The end of each run, in seconds or as a duration such as '40
                    h'. Take many times the warm-up you expect. Overrides
                    run.until in the file.
  --replications N  How many runs to average.  [default: 10; x>=5]
  --windows N       How many windows to cut a run into.  [default: 100; x>=20]
  --seed N          The random seed. Overrides simulation.random_seed in the
                    file.  [x>=0]
  --workers N       Runs at once, each in its own process.  [default: 1; x>=1]
  --var NAME=VALUE  Fill ${NAME} in the file, before the environment does. A
                    Python file reads it with os.environ. Repeat it for more.
  --plot FILE       Draw the curve of each measure, as a PNG. Needs the fit
                    extra.
  --help            Show this message and exit.

  Examples:

    # When does the mean wait settle?

    $ desflow warmup shop.yaml --until '40 h' --measure tasks.pack.wait_mean

    # Draw the curve as well

    $ desflow warmup shop.yaml --until '40 h' --measure tasks.pack.wait_mean
    --plot warmup.png
```

## `desflow fit`

```text
Usage: desflow fit [OPTIONS] {LOG}

  Write a blueprint of one step of LOG: the distribution of its times, how often
  a case reaches it, and who does it.

Arguments:
  LOG <str>  An event log: a .csv, .parquet, .jsonl or .xes file, an OCEL 2.0
             file (.jsonocel, .json, .xmlocel, .xml, .sqlite), or a folder of
             Parquet or JSON Lines files that a run wrote. Each can be in cloud
             storage (s3://, gs://, abfs://). A .yaml file describes a log in
             PostgreSQL, Iceberg or Kafka.  [required]

Options:
  --activity STEP                 The step of the log to fit, such as pack.
                                  Without it, the steps of LOG are listed.
  --every TIME                    The mean time between two cases, such as
                                  10min, in the place of what LOG shows.
  --capacity <int range>          How many cases the step can serve at once, in
                                  the place of what LOG shows.  [x>=1]
  --column NAME                   Deprecated: fit a column of a CSV file, and
                                  write only the settings of the best family.
  --unit <str>                    The unit of --lower and --upper: ms, s, min or
                                  h. With --column, the unit of the data.
                                  [default: s]
  --candidates NAMES              The families to try, separated by commas.
                                  Defaults to every family.
  --lower <float>                 The lowest plausible time.
  --upper <float>                 The highest plausible time.
  --bins <int range>              How many bins the histogram of the times has,
                                  20 by default.  [x>=1]
  --min-count <int range>         The fewest values a family is fitted to.
                                  [default: 20; x>=1]
  --tolerance <float>             How far a fitted mean and standard deviation
                                  may be from the data's, as a share of the
                                  data's.  [default: 0.25]
  --drop-invalid / --no-drop-invalid
                                  Leave out the times that are not between
                                  --lower and --upper, rather than stopping.
                                  [default: no-drop-invalid]
  --no-run                        Do not run the blueprint to compare its
                                  records with LOG.
  --out FILE                      Write the blueprint here, fitted.yaml by
                                  default. With --column, write the settings of
                                  the best family.
  --plot FILE                     Draw the times against the best family, as a
                                  PNG.
  --force                         Write over a blueprint that exists.
  --case NAME                     The column of the case, case_id by default.
  --activity-column NAME          The column of the activity, activity by
                                  default.
  --start NAME                    The column of the start time, start_time by
                                  default. A log can have none.
  --end NAME                      The column of the end time, end_time by
                                  default.
  --enabled NAME                  The column of the time at which the activity
                                  could have started, enabled_time by default. A
                                  log can have none.
  --resource NAME                 The column of the resource, resource by
                                  default. A log can have none. In an OCEL file,
                                  an attribute of the events or a kind of
                                  object.
  --object TYPE                   In an OCEL file, the kind of object that is a
                                  case, such as order. The parts of a case, such
                                  as its items, get a flow of their own.
  --timezone NAME                 The time zone of times that have none, and of
                                  the hours of the day, such as
                                  Australia/Sydney.  [default: UTC]
  --help                          Show this message and exit.

  Examples:

    # Write fitted.yaml, a blueprint of the packing in a log, and print the
    report

    $ desflow fit shop_log.csv --activity pack

    # Name the columns and the file

    $ desflow fit orders.csv --activity pack --case order_id --out pack.yaml

    # Say how often a case comes and how many are served at once

    $ desflow fit shop_log.csv --activity pack --every 10min --capacity 2

    # Read a log in cloud storage, or the one that a YAML file describes

    $ desflow fit s3://shop/orders.parquet --activity pack

    $ desflow fit orders-table.yaml --activity pack
```

## `desflow dist`

```text
Usage: desflow dist [OPTIONS] [FAMILY]

  List the distribution families, or convert parameters to a mean and std and
  back.

  Exits 1 for a family with no formula from a mean and std.

Arguments:
  FAMILY <str>  A family, such as gamma. Leave it out to list every family.

Options:
  --rate X   Events per second.
  --mean X   The mean, a parameter or, with --std, the mean to convert from.
  --std X    The std, a parameter or, with --mean, the std to convert from.
  --low X    The lowest value.
  --value X  A constant's time.
  --high X   The highest value.
  --mode X   The most likely value.
  --shape X  The shape.
  --scale X  The scale.
  --p X      The chance of success on each try.
  --help     Show this message and exit.

  Examples:

    # List the distribution families

    $ desflow dist

    # Show the parameters and rules of one family

    $ desflow dist gamma

    # Convert a mean and standard deviation to gamma parameters

    $ desflow dist gamma --mean 1.5 --std 0.4832
```

## `desflow discover`

```text
Usage: desflow discover [OPTIONS] {LOG}

  Write a blueprint from LOG: its tasks, routes, service times, arrivals,
  resources, opening hours and the fields of its records.

Arguments:
  LOG <str>  An event log: a .csv, .parquet, .jsonl or .xes file, an OCEL 2.0
             file (.jsonocel, .json, .xmlocel, .xml, .sqlite), or a folder of
             Parquet or JSON Lines files that a run wrote. Each can be in cloud
             storage (s3://, gs://, abfs://). A .yaml file describes a log in
             PostgreSQL, Iceberg or Kafka.  [required]

Options:
  --out FILE               Write the blueprint here, discovered.yaml by default.
  --report FILE            Write the report here, as Markdown, rather than
                           printing it.
  --blueprint FILE         Keep the tasks and routes of this blueprint, and
                           measure its numbers on LOG. The file itself is not
                           changed.
  --task ACTIVITY=TASK     With --blueprint, the task of an activity that has
                           another name. Repeat it for several.
  --noise <float range>    Leave out a step that follows another less often than
                           this share of the most frequent one, where no order
                           is found with it. 0.2 by default.  [0<=x<=1]
  --overlap <float range>  Two activities are parallel when their times overlap
                           in more than this share of the cases of the rarer
                           one. 0.1 by default.  [0<=x<=1]
  --no-run                 Do not run the blueprint to compare its records with
                           LOG.
  --no-payloads            Leave out the other columns of LOG, apart from the
                           attributes that decide a route or who is served
                           first.
  --workers-differ         Give each worker of a pool a speed, hours and skills
                           of its own, where they differ. LOG has to name who
                           did each activity.
  --open-at TIME           Start the blueprint at this time with the cases that
                           are open then, such as 2026-03-02T09:00. The report
                           gives the expected end of each.
  --tune                   Try other settings, keep those whose runs are closer
                           to LOG, and score the model on the last 20% of the
                           cases. It needs 200 cases.
  --runs <int range>       With --tune, the most runs that choose the settings.
                           100 by default.  [x>=1]
  --workers <int range>    With --tune, how many runs go on at once. 1 by
                           default.  [x>=1]
  --force                  Write over files that exist.
  --case NAME              The column of the case, case_id by default.
  --activity NAME          The column of the activity, activity by default.
  --start NAME             The column of the start time, start_time by default.
                           A log can have none.
  --end NAME               The column of the end time, end_time by default.
  --enabled NAME           The column of the time at which the activity could
                           have started, enabled_time by default. A log can have
                           none.
  --resource NAME          The column of the resource, resource by default. A
                           log can have none. In an OCEL file, an attribute of
                           the events or a kind of object.
  --object TYPE            In an OCEL file, the kind of object that is a case,
                           such as order. The parts of a case, such as its
                           items, get a flow of their own.
  --timezone NAME          The time zone of times that have none, and of the
                           hours of the day, such as Australia/Sydney.
                           [default: UTC]
  --help                   Show this message and exit.

  Examples:

    # Write discovered.yaml from a log, and print the report

    $ desflow discover orders.csv

    # Name the columns and the files

    $ desflow discover orders.csv --case order_id --out shop.yaml --report
    shop.md

    # Read an OCEL log, whose orders have items with activities of their own

    $ desflow discover orders.jsonocel --object order

    # Read a log in cloud storage, or the one that a YAML file describes

    $ desflow discover s3://shop/orders.parquet

    $ desflow discover orders-table.yaml

    # Measure the numbers of a blueprint you wrote

    $ desflow discover orders.csv --blueprint draft.yaml --out shop.yaml

    # Choose the settings, and score the model on cases it has not seen

    $ desflow discover orders.csv --tune --workers 4
```

## `desflow payload`

```text
Usage: desflow payload [OPTIONS] {FILE}

  Write a blueprint that makes records like those of FILE, with no event log. It
  prints how each field was found.

Arguments:
  FILE <str>  Sample records in a .json, .jsonl, .csv or .parquet file, a JSON
              Schema in a .json file, or an Avro schema in an .avsc file. Each
              can be in cloud storage (s3://, gs://, abfs://). A .yaml file
              describes records in PostgreSQL, Iceberg or Kafka.  [required]

Options:
  --out FILE  Write the blueprint here.  [default: payload.yaml]
  --by FIELD  The field that tells the kinds of record apart. Each kind gets a
              task.
  --force     Write over a file that exists.
  --help      Show this message and exit.

  Examples:

    # Write payload.yaml from sample records

    $ desflow payload orders.jsonl

    # Give each kind of record a task of its own

    $ desflow payload events.jsonl --by event_type --out events.yaml

    # Write it from an Avro schema or a JSON Schema

    $ desflow payload order.avsc
```

## `desflow compare`

```text
Usage: desflow compare [OPTIONS] {LOG} {SIMULATED}

  Compare LOG with SIMULATED: the order of activities, arrivals, cycle times,
  resource use and the fields of the payloads. A distance of 0 means equal.

Arguments:
  LOG <str>        An event log: a .csv, .parquet, .jsonl or .xes file, an OCEL
                   2.0 file (.jsonocel, .json, .xmlocel, .xml, .sqlite), or a
                   folder of Parquet or JSON Lines files that a run wrote. Each
                   can be in cloud storage (s3://, gs://, abfs://). A .yaml file
                   describes a log in PostgreSQL, Iceberg or Kafka.  [required]
  SIMULATED <str>  The log to compare it with, often the records of a run, in
                   any of the same forms.  [required]

Options:
  --case NAME          The column of the case, case_id by default.
  --activity NAME      The column of the activity, activity by default.
  --start NAME         The column of the start time, start_time by default. A
                       log can have none.
  --end NAME           The column of the end time, end_time by default.
  --enabled NAME       The column of the time at which the activity could have
                       started, enabled_time by default. A log can have none.
  --resource NAME      The column of the resource, resource by default. A log
                       can have none. In an OCEL file, an attribute of the
                       events or a kind of object.
  --object TYPE        In an OCEL file, the kind of object that is a case, such
                       as order. The parts of a case, such as its items, get a
                       flow of their own.
  --timezone NAME      The time zone of times that have none, and of the hours
                       of the day, such as Australia/Sydney.  [default: UTC]
  --pools FILE         A YAML file with the resources of each pool, such as
                       'packers: [Ann, Bob]', when LOG names workers and
                       SIMULATED names pools.
  --ignore ACTIVITY    Leave this activity out of both logs. Repeat it for
                       several.
  --fields <all|none>  Show a row for every field of the payloads, or for none.
                       By default the 10 that are farthest above their noise are
                       shown.
  --json               Print the result as JSON (experimental).
  --help               Show this message and exit.

  Examples:

    # Compare a real log with the records of a run

    $ desflow compare orders.csv data/events.parquet

    # Name the columns of the real log

    $ desflow compare orders.csv data/ --case order_id --end finished_at

    # Say which workers belong to which pool of the model

    $ desflow compare orders.csv data/ --pools pools.yaml

    # Show the distance of every field

    $ desflow compare orders.csv data/ --fields all
```

## `desflow schema`

```text
Usage: desflow schema [OPTIONS]

  Print the blueprint JSON Schema.

Options:
  --help  Show this message and exit.

  Examples:

    # Save the blueprint schema for an editor

    $ desflow schema > blueprint.schema.json
```

## `desflow serve`

```text
Usage: desflow serve [OPTIONS]

  Run the simulation server, with its pages and its REST API.

  Upload a simulation, then start, change, follow and stop its runs, or put it
  on a schedule. The server keeps its data in ~/.desflow, or in
  DESFLOW_WORK_DIR, and reads its other settings from DESFLOW_* environment
  variables. Needs the server extra.

Options:
  --host <str>      The address to listen on.  [default: 127.0.0.1]
  --port <int>      The port to listen on.  [default: 8090]
  --new-secret-key  Print a new key for DESFLOW_SECRET_KEYS, and stop.
  --help            Show this message and exit.

  Examples:

    # Serve on this machine only, with the login user and password

    $ desflow serve

    # Serve other machines, once DESFLOW_PASSWORD holds a password of your own

    $ desflow serve --host 0.0.0.0
```

## `desflow worker`

```text
Usage: desflow worker [OPTIONS]

  Run simulations for a desflow server, on this machine or another.

  The server only queues the runs when it is started with
  DESFLOW_EXECUTOR=postgres, and each worker takes as many of them as
  DESFLOW_MAX_RUNS allows. A worker needs the same DESFLOW_DATABASE_URL and
  DESFLOW_STORAGE_URI as the server, and the variables that the simulations
  read. Ctrl+C stops its runs and then the worker. Needs the server and postgres
  extras.

Options:
  --help  Show this message and exit.

  Examples:

    # Run simulations for the server whose settings the variables hold

    $ desflow worker
```

## `desflow clean`

```text
Usage: desflow clean [OPTIONS]

  Delete old runs of the server, with their logs, telemetry and files.

  It shows how many runs of each simulation it would delete, then asks. Active
  runs stay, and so does everything a simulation wrote to its own sinks. It
  reads the settings desflow serve reads, and works while the server runs. Needs
  the server extra.

Options:
  --before <str>      Delete runs that ended longer ago than this, such as 30d.
                      [required]
  --simulation <str>  Delete runs of this simulation only.
  --dry-run           Show what would be deleted, and stop.
  --yes               Delete without asking first.
  --help              Show this message and exit.

  Examples:

    # Show what would be deleted

    $ desflow clean --before 30d --dry-run

    # Delete the runs of one simulation without a question

    $ desflow clean --before 30d --simulation shop --yes
```

## `desflow mcp`

```text
Usage: desflow mcp [OPTIONS]

  Serve the desflow commands as MCP tools to an AI assistant on this machine.

  An MCP client starts the server as a process and exchanges messages with it
  over its standard input and output. Each tool runs the command of the same
  name. The tools that write are served only with --allow-changes, an option
  that shows in the client's configuration. Needs the mcp extra.

Options:
  --allow-changes  Also serve the tools that write: run, experiment, report and
                   get_example, test with fix, and fit with out and plot. A run
                   sends records to the blueprint's sinks, and the others write
                   files.
  --help           Show this message and exit.

  Examples:

    # Serve the tools that write nothing, as an MCP client starts the server

    $ desflow mcp

    # Also serve the tools that run models and write files

    $ desflow mcp --allow-changes
```

## `desflow examples`

```text
Usage: desflow examples [OPTIONS] COMMAND [ARGS]...

  List the examples, or download one at the version you have installed.

Options:
  --help  Show this message and exit.

Commands:
  list  List the examples, with what each shows and what it needs.
  get   Download an example into <dest>/<name>/<api>/, at the installed...

  Examples:

    # List the examples

    $ desflow examples list

    # Download the YAML version of one

    $ desflow examples get local --api yaml
```

## `desflow examples list`

```text
Usage: desflow examples list [OPTIONS]

  List the examples, with what each shows and what it needs.

Options:
  --help  Show this message and exit.

  Examples:

    # List the examples, with what each shows and the service it needs

    $ desflow examples list
```

## `desflow examples get`

```text
Usage: desflow examples get [OPTIONS] {name}

  Download an example into <dest>/<name>/<api>/, at the installed release.

Arguments:
  name <str>  The example, as `desflow examples` lists it.  [required]

Options:
  --api <str>           Only this version: yaml, builder or low-level.
  --dest <path>         The folder to download into.  [default: .]
  --ref <str>           A git tag or branch. Defaults to the installed release's
                        tag.
  --force / --no-force  Replace files that are already there.  [default: no-
                        force]
  --help                Show this message and exit.

  Examples:

    # Download the three versions of an example into ./local/

    $ desflow examples get local

    # Download only the YAML version into another folder

    $ desflow examples get local --api yaml --dest work

    # Download it from the main branch

    $ desflow examples get local --ref main
```

## `desflow remote`

```text
Usage: desflow remote [OPTIONS] COMMAND [ARGS]...

  Use a running desflow server: upload simulations, run them, change them.

Options:
  --help  Show this message and exit.

Commands:
  status      Show whether the server works, and how many runs it has.
  sim         List, show, upload or delete simulations.
  run         Start, list, follow, change or stop runs.
  schedule    List, show, add, change or delete schedules.
  secret      List, save or delete secrets.
  evaluation  List, show or start evaluations of an AI agent.

  Examples:

    # Upload the folder shop as a simulation

    $ desflow remote sim push shop

    # Run it, and wait for the end

    $ desflow remote run start shop --until 8h --wait

    # Use another server

    $ desflow remote sim list --url https://desflow.example.com
```

## `desflow remote status`

```text
Usage: desflow remote status [OPTIONS]

  Show whether the server works, and how many runs it has.

Options:
  --url <str>  The address of the server. By default DESFLOW_URL, or
               http://127.0.0.1:8090.
  --json       Print the answer of the API unchanged.
  --help       Show this message and exit.

  Examples:

    # Is the server well?

    $ desflow remote status
```

## `desflow remote sim`

```text
Usage: desflow remote sim [OPTIONS] COMMAND [ARGS]...

  List, show, upload or delete simulations.

Options:
  --help  Show this message and exit.

Commands:
  list    List the simulations, and the folders of the storage that are none.
  show    Show a simulation: its files, how it runs and its parameters.
  push    Upload a simulation, and wait until the server has read it.
  delete  Delete a simulation and turn its schedules off.

  Examples:

    # Upload the folder shop

    $ desflow remote sim push shop
```

## `desflow remote sim list`

```text
Usage: desflow remote sim list [OPTIONS]

  List the simulations, and the folders of the storage that are none.

Options:
  --deleted    Also those that were deleted.
  --url <str>  The address of the server. By default DESFLOW_URL, or
               http://127.0.0.1:8090.
  --json       Print the answer of the API unchanged.
  --help       Show this message and exit.

  Examples:

    # What is on the server?

    $ desflow remote sim list
```

## `desflow remote sim show`

```text
Usage: desflow remote sim show [OPTIONS] {name}

  Show a simulation: its files, how it runs and its parameters.

Arguments:
  name <str>  The simulation.  [required]

Options:
  --graph          Its graph with the estimates instead.
  --file <str>     The text of this file instead.
  --version <str>  A version, in place of the current one.
  --url <str>      The address of the server. By default DESFLOW_URL, or
                   http://127.0.0.1:8090.
  --json           Print the answer of the API unchanged.
  --help           Show this message and exit.

  Examples:

    # Its parameters with their values

    $ desflow remote sim show shop

    # What the queueing formulas say about it

    $ desflow remote sim show shop --graph

    # Its blueprint

    $ desflow remote sim show shop --file main.yaml
```

## `desflow remote sim push`

```text
Usage: desflow remote sim push [OPTIONS] {folder}

  Upload a simulation, and wait until the server has read it.

  It replaces every file of a simulation that is there already. Files whose
  names start with a dot are left out.

Arguments:
  folder <path>  The folder with main.yaml or main.py, or a single YAML or
                 Python file.  [required]

Options:
  --name <str>  The simulation. By default the name of the folder or file.
  --url <str>   The address of the server. By default DESFLOW_URL, or
                http://127.0.0.1:8090.
  --json        Print the answer of the API unchanged.
  --help        Show this message and exit.

  Examples:

    # Upload the folder shop as the simulation shop

    $ desflow remote sim push shop

    # Upload one file under another name

    $ desflow remote sim push model.yaml --name shop
```

## `desflow remote sim delete`

```text
Usage: desflow remote sim delete [OPTIONS] {name}

  Delete a simulation and turn its schedules off. Its runs stay.

Arguments:
  name <str>  The simulation.  [required]

Options:
  --yes        Delete without asking first.
  --url <str>  The address of the server. By default DESFLOW_URL, or
               http://127.0.0.1:8090.
  --help       Show this message and exit.

  Examples:

    # Delete a simulation

    $ desflow remote sim delete shop
```

## `desflow remote run`

```text
Usage: desflow remote run [OPTIONS] COMMAND [ARGS]...

  Start, list, follow, change or stop runs.

Options:
  --help  Show this message and exit.

Commands:
  start      Start a run of a simulation, and print its id.
  list       List runs, newest first.
  show       Show a run: how it was started, how it goes and the values it...
  set        Change parameters of a run while it runs.
  stop       Stop a run once its sinks have written their records, or...
  log        Print the last lines of what a run printed and logged.
  records    Print the newest records of a run, one JSON object for each line.
  telemetry  Show the readings of a run, during it and after it.

  Examples:

    # Run it, and wait for the end

    $ desflow remote run start shop --wait
```

## `desflow remote run start`

```text
Usage: desflow remote run start [OPTIONS] {name}

  Start a run of a simulation, and print its id.

Arguments:
  name <str>  The simulation.  [required]

Options:
  --set PATH=VALUE            A start value by its registry path. Repeat it for
                              more.
  --until <str>               When arrivals stop: seconds, or a time such as 8h.
  --factor <float>            The real seconds of one simulated second; 0 is as
                              fast as it can.
  --seed <int>                The random seed.
  --logical-start-time <str>  The date and time at which the simulated clock
                              starts.
  --go-live-at <str>          When a run that catches up goes on in real time.
  --version <str>             A version, in place of the current one.
  --reason <str>              Why, for the history of the run.
  --request-key <str>         A key of your own. A second command with it starts
                              no second run.
  --wait                      Wait for the end of the run. The exit code is 1
                              unless it finished.
  --url <str>                 The address of the server. By default DESFLOW_URL,
                              or http://127.0.0.1:8090.
  --json                      Print the answer of the API unchanged.
  --help                      Show this message and exit.

  Examples:

    # Start a run of 8 hours, and wait for its end

    $ desflow remote run start shop --until 8h --wait

    # Start it with another value

    $ desflow remote run start shop --set Shop.resources.packers.current_cap=3
```

## `desflow remote run list`

```text
Usage: desflow remote run list [OPTIONS]

  List runs, newest first.

Options:
  --sim <str>          Only those of this simulation.
  --status <str>       Only those with this status, or one of several with
                       commas. active is every one that has not ended.
  --limit <int range>  How many at most.  [default: 20; x>=1]
  --url <str>          The address of the server. By default DESFLOW_URL, or
                       http://127.0.0.1:8090.
  --json               Print the answer of the API unchanged.
  --help               Show this message and exit.

  Examples:

    # The runs that have not ended

    $ desflow remote run list --status active

    # The last runs of one simulation

    $ desflow remote run list --sim shop --limit 5
```

## `desflow remote run show`

```text
Usage: desflow remote run show [OPTIONS] {run}

  Show a run: how it was started, how it goes and the values it has now.

Arguments:
  run <str>  The id of the run.  [required]

Options:
  --changes    The changes of its parameters instead.
  --graph      Each part with its readings instead.
  --movements  The way of each entity, after the end.
  --url <str>  The address of the server. By default DESFLOW_URL, or
               http://127.0.0.1:8090.
  --json       Print the answer of the API unchanged.
  --help       Show this message and exit.

  Examples:

    # How a run goes

    $ desflow remote run show <run>

    # Every change of its parameters

    $ desflow remote run show <run> --changes

    # When each entity came and left

    $ desflow remote run show <run> --movements
```

## `desflow remote run set`

```text
Usage: desflow remote run set [OPTIONS] {run} {PATH=VALUE...}...

  Change parameters of a run while it runs.

Arguments:
  run <str>                  The id of the run.  [required]
  PATH=VALUE... <list[str]>  The new values, read as YAML.  [required]

Options:
  --reason <str>  Why, for the history of the run.
  --url <str>     The address of the server. By default DESFLOW_URL, or
                  http://127.0.0.1:8090.
  --json          Print the answer of the API unchanged.
  --help          Show this message and exit.

  Examples:

    # Open a third station while the run goes

    $ desflow remote run set <run> Shop.resources.packers.current_cap=3 --reason
    'Busy hour'
```

## `desflow remote run stop`

```text
Usage: desflow remote run stop [OPTIONS] {run}

  Stop a run once its sinks have written their records, or cancel a queued one.

Arguments:
  run <str>  The id of the run.  [required]

Options:
  --url <str>  The address of the server. By default DESFLOW_URL, or
               http://127.0.0.1:8090.
  --json       Print the answer of the API unchanged.
  --help       Show this message and exit.

  Examples:

    # Stop a run

    $ desflow remote run stop <run>
```

## `desflow remote run log`

```text
Usage: desflow remote run log [OPTIONS] {run}

  Print the last lines of what a run printed and logged.

Arguments:
  run <str>  The id of the run.  [required]

Options:
  --tail <int range>  How many lines at most.  [default: 200; x>=1]
  --url <str>         The address of the server. By default DESFLOW_URL, or
                      http://127.0.0.1:8090.
  --help              Show this message and exit.

  Examples:

    # The last lines it printed

    $ desflow remote run log <run> --tail 50
```

## `desflow remote run records`

```text
Usage: desflow remote run records [OPTIONS] {run}

  Print the newest records of a run, one JSON object for each line.

  The server keeps a sample of them. The sinks of the simulation have them all.

Arguments:
  run <str>  The id of the run.  [required]

Options:
  --types <str>        Which records, with commas: event, telemetry, label. With
                       --follow also change and status.
  --limit <int range>  How many at most.  [default: 100; x>=1]
  --csv                Print them as CSV.
  --follow             Print each record as it comes, until the end.
  --url <str>          The address of the server. By default DESFLOW_URL, or
                       http://127.0.0.1:8090.
  --json               Print the answer of the API unchanged.
  --help               Show this message and exit.

  Examples:

    # Follow the events of a run

    $ desflow remote run records <run> --types event --follow

    # The newest records as CSV

    $ desflow remote run records <run> --csv
```

## `desflow remote run telemetry`

```text
Usage: desflow remote run telemetry [OPTIONS] {run}

  Show the readings of a run, during it and after it.

Arguments:
  run <str>  The id of the run.  [required]

Options:
  --path <list[str]>  Only this reading. Repeat it for more.
  --csv               Print every point as CSV.
  --url <str>         The address of the server. By default DESFLOW_URL, or
                      http://127.0.0.1:8090.
  --json              Print the answer of the API unchanged.
  --help              Show this message and exit.

  Examples:

    # The last value of every reading

    $ desflow remote run telemetry <run>

    # One reading over the run as CSV

    $ desflow remote run telemetry <run> --path Shop.stats.tasks.pack.wait_mean
    --csv
```

## `desflow remote schedule`

```text
Usage: desflow remote schedule [OPTIONS] COMMAND [ARGS]...

  List, show, add, change or delete schedules.

Options:
  --help  Show this message and exit.

Commands:
  list    List the schedules.
  show    Show every field of a schedule.
  create  Add a schedule, which starts a run at each time of its cron...
  change  Change the given fields of a schedule.
  delete  Delete a schedule and cancel its queued runs.

  Examples:

    # Every schedule

    $ desflow remote schedule list
```

## `desflow remote schedule list`

```text
Usage: desflow remote schedule list [OPTIONS]

  List the schedules.

Options:
  --url <str>  The address of the server. By default DESFLOW_URL, or
               http://127.0.0.1:8090.
  --json       Print the answer of the API unchanged.
  --help       Show this message and exit.

  Examples:

    # All of them

    $ desflow remote schedule list
```

## `desflow remote schedule show`

```text
Usage: desflow remote schedule show [OPTIONS] {schedule}

  Show every field of a schedule.

Arguments:
  schedule <int>  The number of the schedule.  [required]

Options:
  --url <str>  The address of the server. By default DESFLOW_URL, or
               http://127.0.0.1:8090.
  --json       Print the answer of the API unchanged.
  --help       Show this message and exit.

  Examples:

    # Every field

    $ desflow remote schedule show 1
```

## `desflow remote schedule create`

```text
Usage: desflow remote schedule create [OPTIONS] {name} {sim} {cron}

  Add a schedule, which starts a run at each time of its cron expression.

Arguments:
  name <str>  The name of the schedule.  [required]
  sim <str>   The simulation.  [required]
  cron <str>  The times as a cron expression, such as '0 6 * * *'.  [required]

Options:
  --timezone <str>            The time zone of the cron times.
  --set PATH=VALUE            A start value by its registry path. Repeat it for
                              more.
  --until <str>               When arrivals stop: seconds, or a time such as 8h.
  --factor <float>            The real seconds of one simulated second; 0 is as
                              fast as it can.
  --seed <int>                The random seed.
  --logical-start-time <str>  The date and time at which the simulated clock
                              starts.
  --go-live-at <str>          When a run that catches up goes on in real time.
  --version <str>             A version, in place of the current one.
  --overlap <str>             When the last run is still active: skip, allow or
                              replace.
  --catchup <str>             The runs that were due while the server was off:
                              none, latest or all.
  --max-catchup <int>         How many of them at most with all.
  --disabled                  Add it without starting any run.
  --url <str>                 The address of the server. By default DESFLOW_URL,
                              or http://127.0.0.1:8090.
  --json                      Print the answer of the API unchanged.
  --help                      Show this message and exit.

  Examples:

    # Run shop every morning at 6

    $ desflow remote schedule create morning shop '0 6 * * *' --timezone
    Australia/Sydney
```

## `desflow remote schedule change`

```text
Usage: desflow remote schedule change [OPTIONS] {schedule}

  Change the given fields of a schedule. The others stay, but --set replaces
  every start value it has.

Arguments:
  schedule <int>  The number of the schedule.  [required]

Options:
  --name <str>                Another name for it.
  --sim <str>                 Another simulation to run.
  --cron <str>                The times as a cron expression, such as '0 6 * *
                              *'.
  --timezone <str>            The time zone of the cron times.
  --set PATH=VALUE            A start value by its registry path. Repeat it for
                              more.
  --until <str>               When arrivals stop: seconds, or a time such as 8h.
  --factor <float>            The real seconds of one simulated second; 0 is as
                              fast as it can.
  --seed <int>                The random seed.
  --logical-start-time <str>  The date and time at which the simulated clock
                              starts.
  --go-live-at <str>          When a run that catches up goes on in real time.
  --version <str>             A version, in place of the current one.
  --overlap <str>             When the last run is still active: skip, allow or
                              replace.
  --catchup <str>             The runs that were due while the server was off:
                              none, latest or all.
  --max-catchup <int>         How many of them at most with all.
  --on / --off                Turn it on or off.
  --url <str>                 The address of the server. By default DESFLOW_URL,
                              or http://127.0.0.1:8090.
  --json                      Print the answer of the API unchanged.
  --help                      Show this message and exit.

  Examples:

    # Turn a schedule off

    $ desflow remote schedule change 1 --off

    # Give it another time

    $ desflow remote schedule change 1 --cron '0 7 * * *'
```

## `desflow remote schedule delete`

```text
Usage: desflow remote schedule delete [OPTIONS] {schedule}

  Delete a schedule and cancel its queued runs. Its active runs go on.

Arguments:
  schedule <int>  The number of the schedule.  [required]

Options:
  --yes        Delete without asking first.
  --url <str>  The address of the server. By default DESFLOW_URL, or
               http://127.0.0.1:8090.
  --help       Show this message and exit.

  Examples:

    # Delete one

    $ desflow remote schedule delete 1
```

## `desflow remote secret`

```text
Usage: desflow remote secret [OPTIONS] COMMAND [ARGS]...

  List, save or delete secrets.

Options:
  --help  Show this message and exit.

Commands:
  list    List the secrets.
  set     Save a secret.
  delete  Delete a secret.

  Examples:

    # The names of the secrets

    $ desflow remote secret list
```

## `desflow remote secret list`

```text
Usage: desflow remote secret list [OPTIONS]

  List the secrets. The server never gives their values back.

Options:
  --url <str>  The address of the server. By default DESFLOW_URL, or
               http://127.0.0.1:8090.
  --json       Print the answer of the API unchanged.
  --help       Show this message and exit.

  Examples:

    # Their names

    $ desflow remote secret list
```

## `desflow remote secret set`

```text
Usage: desflow remote secret set [OPTIONS] {name}

  Save a secret. It asks for the value, or reads it from standard input.

  The value is no option, because other programs can read a command line.

Arguments:
  name <str>  The environment variable that a run reads it from.  [required]

Options:
  --sim <list[str]>  A simulation that gets it. Repeat it for more.  [required]
  --keep             Keep its value, and change its simulations only.
  --url <str>        The address of the server. By default DESFLOW_URL, or
                     http://127.0.0.1:8090.
  --json             Print the answer of the API unchanged.
  --help             Show this message and exit.

  Examples:

    # Type the value, which is not shown

    $ desflow remote secret set DB_PASSWORD --sim shop

    # Read it from a file

    $ desflow remote secret set DB_PASSWORD --sim shop < password.txt
```

## `desflow remote secret delete`

```text
Usage: desflow remote secret delete [OPTIONS] {name}

  Delete a secret. A run that is active keeps the value it started with.

Arguments:
  name <str>  The secret.  [required]

Options:
  --yes        Delete without asking first.
  --url <str>  The address of the server. By default DESFLOW_URL, or
               http://127.0.0.1:8090.
  --help       Show this message and exit.

  Examples:

    # Delete one

    $ desflow remote secret delete DB_PASSWORD
```

## `desflow remote evaluation`

```text
Usage: desflow remote evaluation [OPTIONS] COMMAND [ARGS]...

  List, show or start evaluations of an AI agent.

Options:
  --help  Show this message and exit.

Commands:
  list   List the evaluations, newest first.
  show   Show an evaluation: the fault, the answer, the score and every call.
  start  Start an evaluation, and print the address and the token for the...

  Examples:

    # Every evaluation

    $ desflow remote evaluation list
```

## `desflow remote evaluation list`

```text
Usage: desflow remote evaluation list [OPTIONS]

  List the evaluations, newest first.

Options:
  --sim <str>          Only those of this simulation.
  --limit <int range>  How many at most.  [default: 20; x>=1]
  --url <str>          The address of the server. By default DESFLOW_URL, or
                       http://127.0.0.1:8090.
  --json               Print the answer of the API unchanged.
  --help               Show this message and exit.

  Examples:

    # With their scores

    $ desflow remote evaluation list --sim shop
```

## `desflow remote evaluation show`

```text
Usage: desflow remote evaluation show [OPTIONS] {evaluation}

  Show an evaluation: the fault, the answer, the score and every call.

Arguments:
  evaluation <str>  The id of the evaluation.  [required]

Options:
  --url <str>  The address of the server. By default DESFLOW_URL, or
               http://127.0.0.1:8090.
  --json       Print the answer of the API unchanged.
  --help       Show this message and exit.

  Examples:

    # Its parts and calls

    $ desflow remote evaluation show <evaluation>
```

## `desflow remote evaluation start`

```text
Usage: desflow remote evaluation start [OPTIONS] {sim}

  Start an evaluation, and print the address and the token for the agent. The
  token is not shown again.

Arguments:
  sim <str>  The simulation.  [required]

Options:
  --seed <int>     The random seed.
  --version <str>  A version, in place of the current one.
  --reason <str>   Why, for the history of the run.
  --url <str>      The address of the server. By default DESFLOW_URL, or
                   http://127.0.0.1:8090.
  --json           Print the answer of the API unchanged.
  --help           Show this message and exit.

  Examples:

    # Plant a fault for an agent

    $ desflow remote evaluation start shop
```
