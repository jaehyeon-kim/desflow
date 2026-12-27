# desflow clean

Deletes the old runs of a server, with their logs and files. `--dry-run` shows what it would delete. `--simulation` limits it to one simulation, and `--yes` deletes without asking:

```bash
desflow clean --before 30d --dry-run
desflow clean --before 30d --simulation shop --yes
```

[Delete Old Runs](../server/runs.md#delete-old-runs) says what it never deletes.

## Help

<!-- help: desflow clean -->
