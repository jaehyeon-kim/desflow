# desflow compare

The help of `desflow compare`, generated from the command's code. [Command Line](https://jaehyeon.me/desflow/latest/cli/#model-an-event-log) uses this one on the shop, and its [What It Is](https://jaehyeon.me/desflow/latest/cli/#what-it-is) lists every command.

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
                       'clerks: [Ann, Bob]', when LOG names workers and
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

    $ desflow compare orders.csv data/ --case order_id --end
    finished_at

    # Say which workers belong to which pool of the model

    $ desflow compare orders.csv data/ --pools pools.yaml

    # Show the distance of every field

    $ desflow compare orders.csv data/ --fields all
```
