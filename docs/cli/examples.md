# desflow examples

Lists the examples and downloads one, to start a model from.

<!-- help: desflow examples -->

## desflow examples list

Lists every example with the service it needs, such as `(no service)` or `(odctl up kafka-lite)`. `desflow examples` alone does the same, and `desflow --version` prints the release you have:

```bash
desflow --version
desflow examples list
desflow examples
```

<!-- help: desflow examples list -->

## desflow examples get

Downloads one example, at the release you installed, into a folder named after it. It needs the network:

```bash
desflow examples get experiment --api yaml
```

<!-- records: cli-get -->
```text
wrote experiment/yaml/experiment.yaml
wrote experiment/yaml/experiment_shop.yaml
wrote experiment/observed_waits.csv

Find the bottleneck, with no run: cd experiment/yaml && desflow explain experiment_shop.yaml
Run the yaml version: cd experiment/yaml && desflow experiment experiment.yaml
```

The last line is the command that runs the example. `--api builder` or `--api low-level` downloads the same example in Python:

```bash
desflow examples get experiment --api builder
desflow examples get experiment --api low-level
```

`--dest` chooses another folder, and `--ref` another tag or branch, such as `main` for an example that is newer than your release:

```bash
desflow examples get experiment --api builder --dest shop --ref main
```

<!-- records: cli-get-dest -->
```text
wrote shop/experiment/builder/experiment_example.py
wrote shop/experiment/observed_waits.csv

Run the builder version: cd shop/experiment/builder && python experiment_example.py
```

It never writes over your files unless you add `--force`:

```bash
desflow examples get experiment --api yaml --force
```

<!-- help: desflow examples get -->
