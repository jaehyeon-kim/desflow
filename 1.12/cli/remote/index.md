# desflow remote

Uses a server that runs, on this machine or another: it uploads a model, starts a run, waits for its end and changes it. Each group below works on one kind of thing. [From a Terminal](https://jaehyeon.me/desflow/latest/server/from-a-terminal/index.md) uses every command in turn.

| Group                                      | What it works on                          |
| ------------------------------------------ | ----------------------------------------- |
| [`status`](#desflow-remote-status)         | the server itself                         |
| [`sim`](#desflow-remote-sim)               | simulations and their versions            |
| [`run`](#desflow-remote-run)               | runs: start, follow, change and stop them |
| [`schedule`](#desflow-remote-schedule)     | runs that start at set times              |
| [`secret`](#desflow-remote-secret)         | passwords that a run reads                |
| [`evaluation`](#desflow-remote-evaluation) | tests of an AI agent                      |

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

## desflow remote status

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

## desflow remote sim

Uploads a simulation, and keeps its versions. A simulation is a folder or a single file, in any of the three forms.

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

### desflow remote sim list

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

### desflow remote sim show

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

### desflow remote sim push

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

### desflow remote sim delete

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

## desflow remote run

Starts a run and follows it to its end. A command that takes a run takes the id that `run start` prints.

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

### desflow remote run start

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

### desflow remote run list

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

### desflow remote run show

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

### desflow remote run set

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

### desflow remote run stop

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

### desflow remote run log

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

### desflow remote run records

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

### desflow remote run telemetry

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

## desflow remote schedule

Starts runs of a simulation at set times. [Schedules](https://jaehyeon.me/desflow/latest/server/schedules/index.md) has examples to copy.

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

### desflow remote schedule list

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

### desflow remote schedule show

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

### desflow remote schedule create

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

### desflow remote schedule change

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

### desflow remote schedule delete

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

## desflow remote secret

Gives a run a password or a key without writing it in the model. No command prints a value back. [Secrets and Passwords](https://jaehyeon.me/desflow/latest/server/secrets/index.md) shows how a model reads one.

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

### desflow remote secret list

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

### desflow remote secret set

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

### desflow remote secret delete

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

## desflow remote evaluation

Tests an AI agent on a hidden fault. [AI Agent Tests](https://jaehyeon.me/desflow/latest/test-your-systems/test-an-ai-agent/index.md) goes through one test.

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

### desflow remote evaluation list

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

### desflow remote evaluation show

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

### desflow remote evaluation start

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
