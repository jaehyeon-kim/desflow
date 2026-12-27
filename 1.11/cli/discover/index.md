# desflow discover

The help of `desflow discover`, generated from the command's code. [Command Line](https://jaehyeon.me/desflow/latest/cli/#model-an-event-log) uses this one on the shop, and its [What It Is](https://jaehyeon.me/desflow/latest/cli/#what-it-is) lists every command.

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
  --workers-differ         Give each worker of a pool a speed and hours of its
                           own, where they differ. LOG has to name who did each
                           activity.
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

    $ desflow discover orders.csv --case order_id --out shop.yaml
    --report shop.md

    # Read an OCEL log, whose orders have items with activities of their
    own

    $ desflow discover orders.jsonocel --object order

    # Read a log in cloud storage, or the one that a YAML file
    describes

    $ desflow discover s3://shop/orders.parquet

    $ desflow discover orders-table.yaml

    # Measure the numbers of a blueprint you wrote

    $ desflow discover orders.csv --blueprint draft.yaml --out
    shop.yaml

    # Choose the settings, and score the model on cases it has not
    seen

    $ desflow discover orders.csv --tune --workers 4
```
