# desflow

Real-time SimPy simulations, written by hand or discovered from an event log, whose parameters change while they run, writing events and telemetry to Kafka, Redis, PostgreSQL, HTTP, OpenTelemetry, Parquet and JSONL files, and Iceberg tables. A sink can receive faulty records on purpose, to test a pipeline. `desflow serve` is a server that runs simulations from a browser, a REST API, a schedule or the MCP tools of an AI agent, and tests an agent on a hidden fault. The public roadmap is `docs/about/roadmap.md`.

`CONTRIBUTING.md` holds the set-up, the test commands, the rules for code and docs, how to add a connector or a distribution, and the release steps. `ARCHITECTURE.md` holds the code map and which package may import which. Read both before a change. This file holds only what applies to an agent.

## Running the Tests

- Always pass `--all-extras` to `uv sync` and `uv run`. A plain `uv sync` removes the extras from the venv.
- Run the unit suite, `tests/unit tests/conformance tests/known_cases` with `-m "not paced"`, in full once before a push or a pull request, not before each commit or after each step, and not `tests/conformance` again on its own.
- Run `test_docs_record_blocks.py` and `test_example_twins.py` when a commit changes behaviour, not for a rename or a docstring. Run the full `tests/docs` only before a merge or a release.
- Run the strict build at most once per commit.

## Git

- Commit or push only when asked. Do not create branches unless asked.
- Never merge a bot pull request on GitHub, because a merge adds the bot to the contributors list and `--author-email` did not set the author on #134. Copy its changed files from its branch into a commit by the owner, and close the pull request with a comment that names that commit.
