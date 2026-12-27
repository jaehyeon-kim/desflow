# desflow worker

Runs simulations for a server that keeps its runs in PostgreSQL, on the same machine or another. It takes no option, because it reads the same variables as the server. [Team Access and Workers](../server/team-access-and-workers.md) sets it up:

```bash
# Runs until Ctrl+C, which also stops its simulations
desflow worker
```

## Help

<!-- help: desflow worker -->
