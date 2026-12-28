# desflow remote

Uses a server that runs, on this machine or another: it uploads a model, starts a run, waits for its end and changes it. Each group below works on one kind of thing. [From a Terminal](../server/from-a-terminal.md) uses every command in turn.

| Group | What it works on |
|---|---|
| [`status`](#desflow-remote-status) | the server itself |
| [`sim`](#desflow-remote-sim) | simulations and their versions |
| [`run`](#desflow-remote-run) | runs: start, follow, change and stop them |
| [`schedule`](#desflow-remote-schedule) | runs that start at set times |
| [`secret`](#desflow-remote-secret) | passwords that a run reads |
| [`evaluation`](#desflow-remote-evaluation) | tests of an AI agent |

<!-- help: desflow remote -->

## desflow remote status

<!-- help: desflow remote status -->

## desflow remote sim

Uploads a simulation, and keeps its versions. A simulation is a folder or a single file, in any of the three forms.

<!-- help: desflow remote sim -->

## desflow remote run

Starts a run and follows it to its end. A command that takes a run takes the id that `run start` prints.

<!-- help: desflow remote run -->

## desflow remote schedule

Starts runs of a simulation at set times. [Schedules](../server/schedules.md) has examples to copy.

<!-- help: desflow remote schedule -->

## desflow remote secret

Gives a run a password or a key without writing it in the model. No command prints a value back. [Secrets and Passwords](../server/secrets.md) shows how a model reads one.

<!-- help: desflow remote secret -->

## desflow remote evaluation

Tests an AI agent on a hidden fault. [Test an AI Agent](../test-your-systems/test-an-ai-agent.md) goes through one test.

<!-- help: desflow remote evaluation -->
