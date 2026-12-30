# desflow examples

Lists the examples and downloads one, to start a model from.

```text
Usage: desflow examples [OPTIONS] COMMAND [ARGS]...

  List the examples, or download one at the version you have installed.

Options:
  --help  Show this message and exit.

Commands:
  list  List the examples, with what each shows and what it needs.
  get   Download an example into <dest>/<name>/<api>/, at the installed...

  Examples:

    # List the examples

    $ desflow examples list

    # Download the YAML version of one

    $ desflow examples get local --api yaml
```

## desflow examples list

Lists every example with the service it needs, such as `(no service)` or `(odctl up kafka-lite)`. `desflow examples` alone does the same, and `desflow --version` prints the release you have:

```bash
desflow --version
desflow examples list
desflow examples
```

```text
Usage: desflow examples list [OPTIONS]

  List the examples, with what each shows and what it needs.

Options:
  --help  Show this message and exit.

  Examples:

    # List the examples, with what each shows and the service it needs

    $ desflow examples list
```

## desflow examples get

Downloads one example, at the release you installed, into a folder named after it. It needs the network:

```bash
desflow examples get experiment --api yaml
```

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

```text
wrote shop/experiment/builder/experiment_example.py
wrote shop/experiment/observed_waits.csv

Run the builder version: cd shop/experiment/builder && python experiment_example.py
```

It never writes over your files unless you add `--force`:

```bash
desflow examples get experiment --api yaml --force
```

```text
Usage: desflow examples get [OPTIONS] {name}

  Download an example into <dest>/<name>/<api>/, at the installed release.

Arguments:
  name <str>  The example, as `desflow examples` lists it.  [required]

Options:
  --api <str>           Only this version: yaml, builder or low-level.
  --dest <path>         The folder to download into.  [default: .]
  --ref <str>           A git tag or branch. Defaults to the installed release's
                        tag.
  --force / --no-force  Replace files that are already there.  [default: no-
                        force]
  --help                Show this message and exit.

  Examples:

    # Download the three versions of an example into ./local/

    $ desflow examples get local

    # Download only the YAML version into another folder

    $ desflow examples get local --api yaml --dest work

    # Download it from the main branch

    $ desflow examples get local --ref main
```
