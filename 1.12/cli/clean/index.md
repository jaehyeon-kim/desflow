# desflow clean

Deletes the old runs of a server, with their logs and files. `--dry-run` shows what it would delete. `--simulation` limits it to one simulation, and `--yes` deletes without asking:

```bash
desflow clean --before 30d --dry-run
desflow clean --before 30d --simulation shop --yes
```

[Delete Old Runs](https://jaehyeon.me/desflow/latest/server/runs/#delete-old-runs) says what it never deletes.

## Help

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
