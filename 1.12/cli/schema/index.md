# desflow schema

Prints the JSON Schema of a blueprint, for the release you installed. An editor that reads it offers the keys as you type and marks a misspelt one, as [Set Up Your Editor](https://jaehyeon.me/desflow/latest/build-a-model/ways-to-write-it/set-up-your-editor/index.md) shows:

```bash
desflow schema > blueprint.schema.json
```

The builder and the low-level API need no schema, because an editor reads their arguments from the installed package.

## Help

```text
Usage: desflow schema [OPTIONS]

  Print the blueprint JSON Schema.

Options:
  --help  Show this message and exit.

  Examples:

    # Save the blueprint schema for an editor

    $ desflow schema > blueprint.schema.json
```
