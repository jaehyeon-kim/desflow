# desflow experiment

Runs an [experiment](../user-guide/results/experiments.md): several designs of a model, each many times on the same random numbers, with a report. The file of `desflow examples get experiment --api yaml` compares two packers with three, and checks that three keep the mean wait under 2 seconds:

```bash
desflow experiment experiment/yaml/experiment.yaml --output results/packers
```

<!-- records: cli-experiment -->
```text
Wrote the artifacts and report.md to results/packers
passed: three: tasks.pack.wait_mean max 2, checked 0.5816
```

The check passed: the wait with three packers is at most 0.5816 seconds. The command exits with 1 when a check fails, so a CI job fails too.

`--output` names the folder of the results. `report.md` in it compares the designs, and [Experiment Results](../user-guide/results/experiment-results.md) describes each file.

## Help

<!-- help: desflow experiment -->
