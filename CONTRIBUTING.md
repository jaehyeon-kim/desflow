# Contributing to desflow

This file is for people who change desflow itself: the library, the simulation server, their tests and the documentation. To use desflow, start with the [documentation](https://jaehyeon.me/desflow/). For a change larger than a fix, open an issue first, so the design is agreed before the code is written. [ARCHITECTURE.md](ARCHITECTURE.md) shows how the parts fit together.

## Set Up

desflow uses [uv](https://docs.astral.sh/uv/). Clone the repository and install the package with every extra and the development tools:

```bash
git clone https://github.com/jaehyeon-kim/desflow.git
cd desflow
uv sync --all-extras
```

A plain `uv sync` removes the extras, and the connector tests then fail to import, so pass `--all-extras` to every `uv sync` and `uv run`.

The integration tests and the examples that need a service get it from [odctl](https://github.com/jaehyeon-kim/odctl), which manages Docker Compose stacks. odctl is in the development group (`odctl>=1.0,<2`), so `uv sync` installs it. It needs Docker. The tests use the profiles `kafka-lite`, `postgres`, `valkey`, `storage` and `catalog`. The `telemetry` profile, which is Grafana with Prometheus and Tempo, is for looking at the metrics and traces by hand. The `floci`, `azure` and `gcp` test groups need no odctl profile: they start an emulator with `docker run`, which is Floci for AWS, Azurite for Azure Blob Storage and fake-gcs-server for Google Cloud Storage.

## Code Map

[ARCHITECTURE.md](ARCHITECTURE.md) maps the source: how a model becomes a run, how the server hosts runs, which package may import which, what is inside the larger packages, and what each folder of the repository holds.

## Tests

```bash
uv run --all-extras pytest tests/unit tests/conformance tests/benchtop tests/known_cases -m "not paced" -q -n auto  # unit, SimPy conformance and known case tests; CI splits them into the jobs of scripts/ci_plan.py
uv run --all-extras pytest tests/unit tests/known_cases --every-model -m "every_model and not paced" -q -n auto  # the tests repeated over the models, on every model instead of those in tests/small_set.yaml
uv run --all-extras python -m tests.small_set  # write tests/small_set.yaml again, when tests/unit/test_small_set.py asks for it
TEST_SHARD=2/6 uv run --all-extras pytest tests/unit tests/known_cases --every-model -m "every_model and not originals and not paced" -q -n auto  # one share of the tests on every model, as a CI job runs it, dealt by the times in tests/durations.json
uv run --all-extras pytest tests/known_cases --every-original -m "originals and not paced" -q -n auto  # every known case against its original program
gh run download <run id> -p 'junit-Linux-*' -D /tmp/junit && python scripts/test_durations.py /tmp/junit  # record those times again from a pull request's run, when tests are added or become much slower
uv run --all-extras pytest tests/known_cases --every-model -m paced -q  # the known cases that run against the wall clock, without -n auto, because other tests slow them down
uv run --all-extras pytest tests/docs -q -n auto  # docs, snippet, example and script tests, run in the docs-build CI job of a pull request in 5 groups
DOCS_STORE_DURATIONS=1 uv run --all-extras pytest tests/docs -q -n auto  # record the test times that balance the groups, in tests/docs/durations.json
uv run --all-extras pytest tests/integration -ra  # needs Docker; starts odctl profiles and emulators on demand, and also runs the service examples against the profiles the other tests started; -m <group> runs one group: services, storage, floci, azure, gcp or examples
uv run odctl up <profile> && uv run --all-extras pytest tests/integration/test_service_examples.py -m examples -k <example> -ra  # one service example in its three versions; start the profile first, and stop it with uv run odctl down <profile> --volumes
uvx pre-commit run --all-files                    # ruff, ruff format, mypy, whitespace, YAML
uv run --all-extras lint-imports                  # the import contracts in pyproject.toml, [tool.importlinter]
DISABLE_MKDOCS_2_WARNING=true NO_MKDOCS_2_WARNING=1 uv run --all-extras mkdocs build --strict
uv run --all-extras mkdocs serve -a 127.0.0.1:8001             # docs at http://127.0.0.1:8001/desflow/
```

`-n auto` runs the tests in one worker process per physical CPU core (pytest-xdist). The CI jobs pass `-n logical`, which uses all 4 CPUs of a GitHub runner instead of 2. The integration tests share odctl containers, so they run in one process.

Each layer checks one thing:

- `tests/unit` checks each module of the library, and `tests/unit/server` the server ([Work on the Server](#work-on-the-server)).
- `tests/conformance` checks that each SimPy operation gives the same result in desflow as in plain SimPy, in all three APIs.
- `tests/docs` checks that every code block on a page is a copy of a file, that every file runs and does what its page says, and that every feature has an example, a reference entry and a place in the skill.
- `tests/integration` checks each connector against a real service.
- The regression CI jobs run every example and scenario with this branch and with the last release, and fail on a difference that `tests/regression/expected.yaml` does not list.

Run the unit suite in full once before you push or open a pull request, not before each commit. While fixing, run only the failed tests (`pytest --lf`) and the tests of the files you changed. `tests/docs` is slow. While working, run the docs tests for the pages, snippets and examples you changed (`pytest tests/docs -k <name>`), plus `test_docs_record_blocks.py` and `test_example_twins.py` when a change alters behaviour. Run the strict build when `docs/`, `mkdocs.yml`, a docstring or an input of `scripts/gen_pages.py` changed: `tests/conformance/register.yaml`, `uv.lock`, the distribution list or the statistic names. A test marked `every_model` runs one case for each model of the repository, or for each known case. Without `--every-model` it runs only on the models that `tests/small_set.yaml` lists, which together use every blueprint key that any model uses, so a new example or snippet adds no case to the suite. A pull request runs every test, on every model, and a push to `main` runs none (see Pull Requests).

## Rules

- **Three APIs.** A feature works in the low-level API, the builder and YAML wherever it can.
- **Examples.** A feature's example is a shop model in each of `examples/yaml/`, `examples/builder/` and `examples/low-level/`, and the three give the same records (`tests/docs/test_example_twins.py`). It is registered in `src/desflow/examples.py`, so `desflow examples get <name>` downloads it. An example with a page of its own, in `docs/examples/complete-models/`, is also listed on `docs/examples/index.md`. The page that teaches it shows a short excerpt and its Quick Start (`tests/docs/test_docs_quick_starts.py`), not the full files in three tabs. An example that needs a service names its odctl profile in `examples.py`. Its builder and low-level scripts that run until Ctrl + C read `EXAMPLE_UNTIL`, a number of simulation seconds, and stop at that time when it is set. The `services` job runs its three versions against the profile and reads the records back. `tests/integration/test_service_examples.py` holds each example's run length and read-back. The matrix of the `services` job in `.github/workflows/services.yml`, which `pull-request.yml` calls, lists the examples with a profile, and `tests/unit/test_service_examples_matrix.py` fails when it differs from `EXAMPLES`. The examples of a `gen` kind are the exception: each is a small order model in `examples/generators/`, in three files with the same records. A new `gen` kind needs its three files, its `<kind>_output.txt` (written by `python scripts/gen_pages.py`) and an entry in `GROUPS` and `KINDS` of `scripts/reference_pages/generators.py`, and `test_every_kind_a_group_lists_is_in_the_schema_once` fails without them. An existing example changes only when a behaviour change requires it.
- **Docs with every feature.** A feature pull request carries its docs pages, examples and nav entries, and a feature without docs does not merge. `tests/docs/feature_lists.py` reads every command and option, every name in `desflow.__all__`, every blueprint key with the model that declares it (`tests/docs/blueprint_keys.py`), every connector, extra and distribution family from the code. The tests in `tests/docs/test_feature_coverage*.py` fail on one without a tested example, a reference entry and a place in the skill, or, for a connector, a README line. A new command gets a page `docs/cli/<command>.md`, with the comment `<!-- help: desflow <command> -->` where the build puts its help, and a new option gets a line on the page of its command. `tests/docs/test_docs_command_line.py` runs these lines. A new blueprint key or field of the REST API also needs a few words in `yaml_key_meanings.yaml` or `server_field_meanings.yaml` in `scripts/reference_pages/`, or the docs build stops.
- **Generated files follow the code.** Rewrite the record blocks on the pages only when `tests/docs/test_docs_record_blocks.py` fails, and only the blocks it names: `uv run --all-extras python scripts/record_blocks.py`. A rename or a docstring change needs no run. Run `scripts/charts.py` when a tutorial snippet or a distribution changes, and `scripts/diagrams.py <name>` after editing a `.drawio` file. Run `scripts/gen_schema.py` after a change to the blueprint models or the `Explanation` shape, `scripts/gen_skill.py` after a change to the skill template, the blueprint keys, the distributions or the connectors, and `scripts/public_api.py` after a change to the public API. Each runs with `uv run --all-extras python`. Every docs build runs `scripts/gen_pages.py`.
- **Record contract.** `publish_event`, `publish_telemetry` and `publish_label` build plain dicts with the same keys and order as `EventPayload`, `TelemetryPayload` and `LabelPayload`. Changing a field, its type or the `timestamp` format breaks downstream consumers and needs an upgrade note in the Changelog.
- **Promises of 1.x.** The [Compatibility Policy](https://jaehyeon.me/desflow/latest/about/compatibility/) says what a 1.x release keeps, and a test guards each promise: the blueprint format, `tests/unit/test_yaml_format_frozen.py`; the command line, `tests/unit/test_cli_surface.py`; the Python API, `tests/unit/test_public_api.py` and `tests/unit/public_api.txt`; the records, `tests/unit/test_record_contract.py`; the extras, `tests/unit/test_extras.py`; the tools of `desflow mcp`, `tests/unit/test_mcp_server.py`; the REST API, `tests/unit/server/test_server_api_kept.py`; the metrics, `tests/unit/server/test_server_metrics.py`; the registry paths, `tests/unit/test_registry_paths.py`; the reserved payload keys, `tests/unit/test_record_contract.py` and the routing test of each sink. The `regression` job compares the records of every example, conformance blueprint and regression scenario with those of the last release, and the files of `v1.0.0` with those of 1.0.0.
- **Extras.** Each connector's dependencies are in an extra (`kafka`, `confluent`, `glue`, `redis`, `postgres`, `parquet`, `iceberg`, `http`, `otel`), fitting's in `fit` (scipy and matplotlib), the server's in `server`, those of `desflow mcp` in `mcp`, `desflow run --watch`'s in `watch` (watchfiles), the `fake` generator's in `fake` (Faker), and `all` installs every one of them. The `install-checks` CI job installs the core and each extra alone, so import optional packages lazily. The core install and the extras list only packages desflow's own code imports (`tests/unit/test_dependencies.py`); a package used only by docs, examples or tests goes in the `dev` group, and the page that uses it says how to install it. An extra may name a feature extra of a package desflow imports when a connector's tested behaviour needs it, as `iceberg` names pyiceberg's `sql-postgres` and `glue` for the SQL and Glue catalogs; `FEATURE_EXTRAS` in `tests/unit/test_dependencies.py` lists each one with what needs it.
- **Python modules.** Shared settings go in `config.py`, models in `models.py`, and names used only inside a module start with `_`, apart from `logger`.

## Add a Connector

[Custom Connectors](https://jaehyeon.me/desflow/latest/generate-and-send-data/write-records-out/custom-connectors/) shows a connector outside the package. A connector inside the package takes these steps:

1. Write the class in `src/desflow/connectors/egress/` or `ingress/`, on `BaseEgress` or `BaseIngress`, with one `async run(queue)`.
2. Add its short name to `EGRESS_TYPES` or `INGRESS_TYPES` in `src/desflow/blueprint/build.py`, with its module, its class and the extra that installs what it imports. A sink that only a Python program can use, such as `InMemoryEgress`, goes in `PYTHON_ONLY_EGRESS` instead, and a blueprint that names it is refused.
3. Put its dependencies in an extra in `pyproject.toml`, add the extra to `all`, and add `scripts/install_checks/check_<extra>.py`, which imports and constructs the connector with that extra alone; the `install-checks` CI job runs it, and `tests/unit/test_ci_plan.py` fails until it exists. Export the class from `src/desflow/__init__.py` inside a `try` block, as the other optional connectors are, then run `scripts/public_api.py`.
4. Add an integration test in `tests/integration/` with a module-level `pytestmark = [pytest.mark.integration, pytest.mark.<group>]` (a module whose tests need different groups marks `integration` on the module and one group on each test), against an odctl profile (`services` for `kafka-lite`, `postgres` and `valkey`; `storage` for `storage` and `catalog`, and for a test that also uses PostgreSQL beside them, such as the SQL catalog test, because the `catalog` profile starts PostgreSQL itself) or an emulator fixture (`floci`, `azure`, `gcp`). `services.yml` runs the `services`, `floci`, `azure` and `gcp` tests in one job and the `storage` tests in another, so keep the two odctl groups at about the same run time.
5. Document it: a section with a labelled `type: <Name>` YAML block (for a sink in `PYTHON_ONLY_EGRESS`, a labelled Python block that constructs it), a row in the `type` table of `docs/run-live/receive-messages.md` or `docs/generate-and-send-data/write-records-out/choose-a-sink.md`, the extra on Installation (`docs/get-started/installation.md`), and a README line naming the connector. Then run `scripts/gen_skill.py`.

## Add a Distribution

Every distribution family is one `Distribution` in `DISTRIBUTIONS`, in `src/desflow/models/distributions.py`. It declares the parameters, their rules and check, the draw, the mean and variance, the value with no random generator, and, where it has one, the formula from a mean and a standard deviation. The sampler, the registry, the builder, the YAML models and `desflow dist` all read that table, so nothing else needs registering. Add unit tests for the draw and the check, a labelled docs block that draws from it, then run `scripts/gen_skill.py` and `scripts/charts.py`. The Distributions reference page is generated from the table.

## Work on Process Mining

`desflow discover`, `desflow compare` and `desflow payload` are in `src/desflow/mining/`, and [ARCHITECTURE.md](ARCHITECTURE.md) says what each module does. Their tests start from the answer: a blueprint with known numbers makes the log, and the discovered model must have these numbers again, within three standard errors.

- **Logs with a known answer:** `tests/unit/mining/mining_shop.py` has pools, opening hours and parallel work, and `mining_clinic.py` has a field of almost every kind. `mining_objects.py` writes orders with items in the three forms of OCEL 2.0, and `mining_orders.py` writes one log for each place that a log can be read from. Add to these logs before you write a new one.
- **Privacy:** no value that fewer than 5 cases share is written into a blueprint or a report, except the names of activities, the name of a pool's only member, whole numbers of one digit, and the open cases of `--open-at`. The name of a field in a JSON Lines log follows the rule too. For `desflow payload` the limit is 2 records, and every field name is written. A new way to write a value needs a branch in `_written` of `payloads.py`, which `check_copied` reads, and a test in `test_mining_payload_limits.py` with a value of one case.
- **A new kind of field** takes these steps: a member of `Kind` in `fields.py`; a function that recognises it, in the order that `_scalar` tries them; its generator in `generators.py`; its distance in `field_distances.py`; what of the log it holds, in `held` of `generators.py`; a column in `mining_clinic.py`; and a row in the table of [Fields](docs/cli/discover.md#fields).
- **Without payloads:** `--no-payloads` gives the blueprint that 1.9.0 gave, which `tests/unit/mining/shop_1_9_0.txt` holds.

## Work on the Server

The server is `src/desflow/server/`, behind `desflow serve` and `desflow worker`. Read [Inside Server](ARCHITECTURE.md#inside-server) first: it follows a run from the browser to its process and back.

Start it from your clone, with its data in a folder of its own and no login:

```bash
DESFLOW_WORK_DIR=/tmp/desflow DESFLOW_AUTH=none uv run --all-extras desflow serve
```

It answers at `http://127.0.0.1:8090`, and an empty server offers an example model. It does not load changed code by itself, so start it again after a change.

Its tests start the whole server inside the test's process, call the REST API and use the pages through NiceGUI's simulated user, so they need no browser. Run them on both databases, because SQLite and PostgreSQL differ in locks, types and what a trigger can refuse:

```bash
uv run --all-extras pytest tests/unit/server -q -n auto                            # on SQLite
uv run odctl up postgres
TEST_POSTGRES_URL=postgresql://user:password@localhost:5432/postgres uv run --all-extras pytest tests/unit/server -q -n auto  # on PostgreSQL, with the tests of the workers
scripts/build_image.sh desflow-server:test                                         # the image of docker/server/
python3 scripts/smoke_image.py desflow-server:test                                 # runs it alone, then with two workers
```

What a change needs, by its kind:

- **A new action or view.** Write the change in `services.py` or the read in `views.py`, with its request and answer in `schemas.py`. Then add the route in `api/`, and only then the page: a page may use only what a route also uses, and `test_server_pages.py` fails otherwise. Put a rule in `domain.py`, where it is tested without a server.
- **A route or a field.** The REST API is kept through 1.x: a line may be added to `tests/unit/server/api_v1.txt`, and none may go. After an addition, run `uv run --all-extras python tests/unit/server/test_server_api_kept.py`, which writes the file again.
- **A page.** Add a module in `ui/pages/` with an `add(pages)` function, list it in `add_ui` of `ui/__init__.py`, and give it a link in the menu of `ui/layout.py` when it is not reached from another page. Use the parts of `ui/components.py` and the colours of `ui/static/desflow.css`, which has a set for the light and one for the dark theme. Look at the page in both themes and in a narrow window.
- **A table or a column.** Change the tables in `db.py` and add a numbered migration in `migrations/versions/`. Never change a released migration, because databases that have run it do not run it again. `test_server_db.py` compares the migrated schema with the tables, on the database it runs on.
- **What a run reports.** Add the message to `child/protocol.py`, send it in `child/hosted.py` and take it in `live.py`. The process of a run gets no setting of the server, and text from the model passes through `hiding.py`, which removes the values of its secrets.
- **A tool for AI agents.** Add it to `mcp/tools.py`, or to `mcp/evaluation_tools.py` when it belongs to a test, and to the table of its page. It calls `services`, `views` or `evaluations`, as a route does, and checks the limits in `limits.py` before a change. A tool of a test never gives what the agent must find out: the planted fault, the seed, the model, or a parameter's value that shows the fault. It also goes into `examples/openenv/environment.py`.
- **A setting.** Add it to `config.py` and to the table of [Settings](https://jaehyeon.me/desflow/latest/server/settings/), which `tests/docs/test_docs_server.py` compares.
- **A metric.** Add it in `metrics.py` and in Server Metrics of `docs/server/backup-upgrade-monitoring.md`. A metric's name and labels are kept through 1.x, because dashboards and alerts name them. To see it, run `uv run odctl up telemetry` and start the server with `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318`.

## Write the Docs

- **Code blocks are copies of files.** A Python or YAML block labelled `title="examples/..."` or `title="docs/snippets/..."` must match that file exactly (`tests/docs/test_docs_match_examples.py`). A block that shows one part of a file is labelled `path:section`, and the file marks that part with `# --8<-- [start:section]` and `# --8<-- [end:section]` lines. Every YAML block is labelled with a file. Change the file, then copy it into the page again. Pages use copies, not includes, so the Markdown reads correctly on GitHub.
- **Code runs.** Every Python block is a copy of a file that a test runs. `tests/docs/test_docs_code_is_run.py` fails on a block with no file label, on a script in `docs/snippets/guides/` without a test in a `tests/docs/test_docs_guides*.py` file, and on a snippet folder that no test runs. A new page with a script puts it in `docs/snippets/guides/` and adds a test to one of those files that checks what the page says the script does.
- **Full Files.** The last section of a page, Full Files, holds each file that a reader needs to go through the page, complete: the models that the page shows in part or in full, the files that its commands run, and the Python modules, included YAML, data, schemas and tests that they read. A link or a download does not take the place of a file. The files are in `docs/snippets/full/<page>/` or in `examples/`. One fold holds one model with its YAML, Builder and Low-level tabs, and has the name of the section of the page that it belongs to; a page with one fold calls it Full files. `tests/docs/test_docs_full_files.py` fails when a file is missing, and runs every file of `docs/snippets/full/`. Speed Figures (`docs/reference/performance/speed-figures.md`) is the exception: it links to its model and to `benchmarks/`, which run in a clone of the repository.
- **Three forms.** A model, and a command that reads one, is shown in YAML, Builder and Low-level tabs, in that order. Only `desflow explain` cannot read a low-level model.
- **Technical subjects.** A heading names the subject of its section, such as Unhandled Failures, not a question or a scene. A page says what it configures, runs or describes, without a story about people at work.
- **One example.** A page that teaches uses the online shop, its orders and its packers. Another field stands only where that field is the subject, such as a page about fraud, or in the Examples section.
- **One place for each subject.** Look for the page that has the subject before you write a new one, and link to it from the others. A page that moves keeps a redirect from its old address in `mkdocs.yml`, and a heading that moves to another page gets a line in `docs/js/moved-anchors.js`.
- **Search.** Type the words a reader would use into the search of the built site. When another page comes first, give the page a word, or the other one a lower weight, in `hooks/search_ranking.py`.
- **Page shape.** Each page follows the shape of its kind: tutorial, concept, page with steps, complete model, SimPy example or reference. `tests/docs/test_docs_page_shapes.py` checks the sections each kind requires. A page has at most 10 `##` headings and 15 headings in all (`tests/docs/test_docs_page_size.py`). Each diagram is a `.drawio` file in `docs/assets/diagrams/` with the image `scripts/diagrams.py` exports from it, and each image is used on a page (`tests/docs/test_docs_diagrams.py`).
- **Writing.** Plain English for readers whose first language is not English. Headings are in title case and do not start with "The". No em or en dashes. Each Markdown paragraph is one line, never hard-wrapped.
- **Names.** Commercial data generators, such as ShadowTraffic or Mockaroo, may be named as inspiration in a sentence. Nothing is copied from their docs or examples, and their names never appear in a package, command, module or page title.

## Blueprint Layout

Every YAML blueprint file (`model.yaml` under `tests/known_cases/`, and the YAML files under `examples/` and `docs/snippets/`) is written in one layout, so the catalogue, the gallery and the docs show readable YAML. A mapping of plain values that fits in 88 characters stays on one line:

```yaml
w: {initial: 1, spawn: wait_x}
```

A mapping that holds another mapping opens into one key per line, and its inner mapping of plain values stays on one line:

```yaml
arrivals:
  a:
    initial: 1
    spawn: deposit
    attributes: {balance: 0}
```

A mapping of plain values that would pass 88 characters opens into one key per line:

```yaml
simulation:
  sim_id: HotRolling
  factor: "${FACTOR:-1.0}"
  random_seed: "${SEED:-42}"
  logical_start_time: "2026-01-01T00:00:00+00:00"
  timezone: UTC
```

A blank line separates top-level sections. No line passes 88 characters, comments included. Quotes stay as written, because desflow reads a quoted `${VAR}` value as a string and a plain one as a number if it looks like one. A command in a comment is shortened by hand, with a `\` at the end of each line but the last.

`uv run --all-extras python scripts/blueprint_layout.py <files>` rewrites a file into the layout. Two pre-commit hooks check it: `blueprint-layout` (the script's `--check` mode) and `yamllint` (the rules in `.yamllint.yaml`: line length, blank lines, spacing and indentation). `desflow fit` writes its settings files in the layout, so the files it wrote (`examples/yaml/packing_fit.yaml` and `docs/snippets/yaml/fitted/`) are checked like the others.

## Pull Requests

Work on a branch from `main` and open a pull request against `main`. Before you push, run `uvx pre-commit run --all-files`, `uv run --all-extras lint-imports`, the unit suite, and the docs tests for what you changed. `pull-request.yml` then runs every test in one run: the suite on Python 3.11 to 3.15 (3.11 at the lowest Pydantic that `pyproject.toml` allows) and on Windows, the known cases against their original programs on four systems, every model once, shared out over the versions, the paced tests, the conformance tests at the lowest and newest SimPy, the integration tests and service examples, the regression, the install checks, the server's image, the lint and the strict docs build, the docs tests and the plugin's validation. A change that touches only files no code job reads skips the code jobs. A pull request must be up to date with `main` before it merges, so a push to `main` (`pipeline.yml`, the README badge) runs no test: it builds the docs in strict mode and deploys them. A docs change pushed straight to `main` is deployed after the strict build alone, so run the full docs tests before you push it: `uv run --all-extras pytest tests/docs -q -n auto`. A run starts more jobs than the 20 that run at once, and the rest wait for a free runner. A pull request merges when its jobs all pass. Describe each change to behaviour in the pull request, so that the release can add it to the Changelog (`docs/about/changelog.md`).

## Releases

The maintainer releases. These steps are written down so that each release is the same:

1. Read SimPy's changelog (`CHANGES.rst` in its sdist) for every release since the version in `uv.lock` at the last desflow release. For each behaviour change, add a conformance check that compares desflow with the new SimPy, and move `uv.lock` to it. The tests must pass at both ends of the `simpy` requirement.
2. Bump `version` in `pyproject.toml` and the tag of the image in `docs/snippets/server/` and in `docker.md`, `team-access-and-workers.md`, `backup-upgrade-monitoring.md` and `secrets.md` of `docs/server/` (`tests/docs/test_docs_server.py` names each place that is behind), and add the release to `docs/about/changelog.md`, with its date on a line of its own under the heading (`Released on 26 December 2026.`) and an Upgrading line for any rename or behaviour change. Run `uv run --all-extras python scripts/gen_schema.py`, because the blueprint schema's description names the version, then `uv run --all-extras python scripts/gen_skill.py`, which copies that schema and writes the new version into `skills/desflow/SKILL.md`, the plugin's copy of the skill and the `version` of each plugin manifest (`plugin/.claude-plugin/plugin.json`, `plugin/.codex-plugin/plugin.json` and `plugin/.antigravity-plugin/plugin.json`); `tests/docs/test_skill.py` and `tests/docs/test_plugin.py` fail when one still holds the old version. `tests/unit/test_schema.py` fails when the schema does. A commit that changes a record on purpose adds an entry to `tests/regression/expected.yaml` with the version that ships it, or the `regression` job fails. When the commit reaches `main`, the pipeline deploys the docs as the release's minor version, such as `1.0` for 1.0.1, aliased with `latest` and with no patch version listed, and copies its `404.html` to the site root. A patch release so replaces its minor's docs instead of adding a copy of the site. The deploy keeps the docs of the newest 6 minor versions and removes older ones.
3. Merge the release branch only when its pull request's CI has passed, because the merge deploys the new version's docs (step 2) and a failure found after it would leave them on the site with no release on PyPI. After the merge, `git diff origin/release-X.Y.Z origin/main` must show no difference, so the tree tagged is the tree tested. Once the `main` pipeline for the merge commit is green, tag `vX.Y.Z` on it and publish a GitHub release whose text is that version's Changelog section: `python scripts/release_notes.py X.Y.Z > /tmp/notes.md`, then `gh release create vX.Y.Z --title vX.Y.Z --notes-file /tmp/notes.md`. `publish.yml` runs on the published release. It builds the wheel, builds the server's image from it for both platforms, tests and pushes the image, and then uploads the same wheel to PyPI through the `pypi` environment. The first push of the image makes a private package on `ghcr.io`, which the maintainer sets to public once. The regression capture jobs install the newest `v*` tag from PyPI, so a tag pushed before the upload has finished fails them until the upload is done. Re-run them then.
