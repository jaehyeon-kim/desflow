# Set Up Your Editor

With the JSON Schema of a blueprint, an editor offers the keys as you type, explains each, and marks a mistake before a run. A model in Python needs no set-up, because desflow has type hints.

---

## Before You Start

- [YAML Blueprints](../../user-guide/writing-a-model/blueprints.md) describes what a blueprint file is.
- You need Visual Studio Code. Other editors that use the same YAML language server work in a similar way.

---

## Steps

1. Install the extension **YAML** by Red Hat (`redhat.vscode-yaml`), version 1.24.0 or later.
2. Put this line at the top of your blueprint. It tells the editor where the list of all keys is:

    ```yaml title="docs/snippets/yaml/editor_setup.yaml:modeline"
    # yaml-language-server: $schema=https://jaehyeon.me/desflow/latest/schema/blueprint.schema.json
    ```

3. Put these settings into `.vscode/settings.json`. The first does the same as the line above, for all files in the folder `blueprints/`. The second stops the editor from marking `!python` and `!include`, which are desflow's own:

    ```json title="docs/snippets/editor/settings.json"
    {
      "yaml.schemas": {
        "https://jaehyeon.me/desflow/latest/schema/blueprint.schema.json": "blueprints/*.yaml"
      },
      "yaml.customTags": [
        "!python scalar:string",
        "!include scalar:object",
        "!include mapping:object"
      ]
    }
    ```

4. Open a blueprint and type a key. The editor offers the ones that fit, and explains a key when you point at it.

**For an older release, or offline,** use a local schema. The address above belongs to the newest release and may offer keys that you do not have. Write the list of your own version to a file:

```bash
desflow schema > blueprint.schema.json
```

Then name that file instead of the address: `# yaml-language-server: $schema=./blueprint.schema.json`. The path starts at the folder of the blueprint, and in the settings at the folder of the workspace.

---

## Check the Result

Open the blueprint from [Full Files](#full-files) and change `current_cap` to `capacity`. The editor underlines it, because there is no such key. Change it back, and `desflow run editor_setup.yaml` runs the shop.

### Limits of the Editor

Now change `packers` to `packer` under `tasks`. **The editor marks nothing**, although there is no such resource. It checks the keys, and not the names. `desflow check` finds these, with the file and the line:

- a name that does not exist, such as a `spawn` of a task that is not there
- a mistake in an expression, such as a `when`
- a `!python` reference or an `!include` to a file or a function that does not exist
- numbers that do not go together, such as a `low` above the `high`

One mark is wrong: in `!include {file: fitted/orders.yaml, spawn: pack_order}` the editor underlines `file`. desflow reads it correctly.

---

## Full Files

??? example "Full files"

    ```yaml title="docs/snippets/yaml/editor_setup.yaml" hl_lines="5"
    # A small blueprint with the line that tells the Red Hat YAML extension which schema to
    # use. Run it with: desflow run editor_setup.yaml
    # yamllint disable rule:line-length
    # yaml-language-server: $schema=https://jaehyeon.me/desflow/latest/schema/blueprint.schema.json
    # yamllint enable rule:line-length
    simulation: {sim_id: Shop, factor: 0, random_seed: 42}

    resources:
      packers: {current_cap: 1, max_cap: 1}

    services:
      packing: {dist: constant, value: 1.5}

    arrivals:
      orders: {dist: exponential, rate: 0.5, spawn: pack_order}

    tasks:
      pack_order:
        service: packing
        resource: packers
        payload: {event_type: order_packed}

    egress:
      - {type: Console}

    run: {until: 20}
    ```

    ```json title="docs/snippets/editor/settings.json"
    {
      "yaml.schemas": {
        "https://jaehyeon.me/desflow/latest/schema/blueprint.schema.json": "blueprints/*.yaml"
      },
      "yaml.customTags": [
        "!python scalar:string",
        "!include scalar:object",
        "!include mapping:object"
      ]
    }
    ```
