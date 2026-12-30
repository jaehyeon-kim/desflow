# desflow report

Builds the report of an experiment again from its files, without a run. The folder is the same for a model of any form. Use the command after you edit `experiment.json` in the folder that [desflow experiment](https://jaehyeon.me/desflow/latest/cli/experiment/index.md) wrote:

```bash
desflow report results/packers
```

```text
Wrote results/packers/report.md
```

## Help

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
