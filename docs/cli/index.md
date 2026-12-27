# Command Line

The `desflow` command runs a model without a line of Python. It also checks a model, compares designs, fits measured times and builds a model from an event log. It comes with the package: `uv tool install desflow`, or `pip install desflow`.

## Commands

Each command has a page with an example, its output and every option:

| Command | What it does |
|---|---|
| **Run and Check** | |
| [`desflow run`](run.md) | Build the simulation in FILE and run it, or run replications of it. |
| [`desflow check`](check.md) | Check that each blueprint or builder file in FILE... builds, without running it. |
| [`desflow test`](test.md) | Run the tests of each file in FILE... and report the statistics that differ. |
| [`desflow explain`](explain.md) | Show the model in SOURCE as a graph, with its utilisation, status, waits and tuning hints where the queueing formulas apply, and why where they do not. |
| **Studies** | |
| [`desflow experiment`](experiment.md) | Run the experiment in FILE and write its artifacts and report. |
| [`desflow report`](report.md) | Build the report of an experiment again from the artifacts in FOLDER. |
| [`desflow warmup`](warmup.md) | Suggest a warm-up: the time from which each measure has settled. |
| **Inputs** | |
| [`desflow fit`](fit.md) | Fit a column of FILE to the distribution families, and exit 1 if none is usable. |
| [`desflow dist`](dist.md) | List the distribution families, or convert parameters to a mean and std and back. |
| **Event Logs** | |
| [`desflow discover`](discover.md) | Write a blueprint from LOG: its tasks, routes, service times, arrivals, resources, opening hours and the fields of its records. |
| [`desflow payload`](payload.md) | Write a blueprint that makes records like those of FILE, with no event log. It prints how each field was found. |
| [`desflow compare`](compare.md) | Compare LOG with SIMULATED: the order of activities, arrivals, cycle times, resource use and the fields of the payloads. A distance of 0 means equal. |
| **Files** | |
| [`desflow schema`](schema.md) | Print the blueprint JSON Schema. |
| [`desflow examples`](examples.md) | List the examples, or download one at the version you have installed. |
| [`desflow examples list`](examples-list.md) | List the examples, with what each shows and what it needs. |
| [`desflow examples get`](examples-get.md) | Download an example into &lt;dest&gt;/&lt;name&gt;/&lt;api&gt;/, at the installed release. |
| **Server** | |
| [`desflow serve`](serve.md) | Run the simulation server, with its pages and its REST API. |
| [`desflow worker`](worker.md) | Run simulations for a desflow server, on this machine or another. |
| [`desflow clean`](clean.md) | Delete old runs of the server, with their logs, telemetry and files. |
| [`desflow remote`](remote.md) | Use a running desflow server: upload simulations, run them, change them. |
| **Assistants** | |
| [`desflow mcp`](mcp.md) | Serve the desflow commands as MCP tools to an AI assistant on this machine. |

??? example "The help of `desflow`"

    ```text
    Usage: desflow [OPTIONS] COMMAND [ARGS]...

      Run, explain and analyse desflow simulations, fit their inputs, and download
      the examples.

    Options:
      --version  Print the installed version and exit.
      --help     Show this message and exit.

    Commands:
      run         Build the simulation in FILE and run it, or run replications...
      check       Check that each blueprint or builder file in FILE...
      test        Run the tests of each file in FILE...
      explain     Show the model in SOURCE as a graph, with its utilisation,...
      experiment  Run the experiment in FILE and write its artifacts and report.
      report      Build the report of an experiment again from the artifacts in...
      warmup      Suggest a warm-up: the time from which each measure has settled.
      fit         Fit a column of FILE to the distribution families, and exit 1...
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

## From a File to an Answer

A study uses the commands in this order. The shop of the `experiment` example goes through all of them, with no service to start:

1. [`desflow examples get`](examples-get.md) downloads a model to start from, or you write your own.
2. [`desflow check`](check.md) finds the mistakes in the file.
3. [`desflow explain`](explain.md) finds the bottleneck before any run: the shop's packers are busy 80% of the time.
4. [`desflow run --sample`](run.md#look-at-the-first-events) prints the first events, so you can see that orders move as you expect.
5. [`desflow run --replications`](run.md#repeat-a-run) measures the wait, with its margin of error: 4.354 seconds, give or take 0.51.
6. [`desflow experiment`](experiment.md) compares two packers with three.

## Files and Exit Codes

Most commands take a blueprint. `check`, `test`, `explain` and `run --sample` also take a builder file, which is a Python file with a `SimulationContext` at module level. Run any other Python model with `python`, and study it with [`replicate`](../user-guide/results/replications.md) and [`run_experiment`](../user-guide/results/experiments.md), which give the same results as the commands.

| Exit code | When |
|---|---|
| 0 | the command did its work. A `run` that you stop with Ctrl+C also ends with 0, after its sinks have written their records |
| 1 | the file cannot be loaded, a `run` fails on the way, a test or a check of an experiment fails, a search finds no setting that keeps the limits, `warmup` finds no warm-up because the measure does not settle, no distribution fits, `dist` has no formula for the family, `remote status` finds a part of the server that does not work, or a sink of a `run` [lost records](../user-guide/live-runs-and-connectors/egress.md#when-a-sink-is-slow-or-breaks) |
| 2 | an option or a file name is wrong, or a file that exists would be written over |

`desflow remote` has [exit codes of its own](../server/from-a-terminal.md#use-the-output-in-a-script).
