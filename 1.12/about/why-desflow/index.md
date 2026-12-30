# Why desflow

desflow is a Python package that simulates a real process, such as orders in a shop, and sends what happens to your files, databases and streams.

## How It Started

I like building demo apps, and every demo app needs data. I could not find enough public APIs that suited my projects, and the fake data scripts I wrote did not work well: each app needed its own, and none of them behaved like a real system.

Then I came across discrete-event simulation (DES). A DES models the process itself: what arrives, which resources serve it and how long each step takes. The data follows from that model, so it has cause and effect, as a real system does. For example, a queue grows because orders arrive faster than packers can handle them. A few numbers, such as an arrival rate, a capacity and a service time, are enough for queues, waits and backlogs that change over time. A simulation also runs much faster than real time, and the same seed gives the same data every time.

[SimPy](https://simpy.readthedocs.io/) is the standard DES library for Python, but it has no built-in way to do two things I needed: change the parameters of a simulation while it runs, and write the events to external systems. So I started this project, under the name dynamic-des, to add both.

Later I found that a SimPy model needs a lot of code around it: the environment, the resources, the generators and the record of what happened, all written by hand. I had used the builder pattern in PySpark, so I applied it here and added a builder in Python. Not everyone is a Python programmer, though, so I also added a YAML format, an idea I took from Apache Beam YAML.

## What I Want It to Be

I want a simulation to be easy to create. Today you can write one by hand, ask an [AI assistant](https://jaehyeon.me/desflow/latest/ai/index.md) for it, or [build it from the event log](https://jaehyeon.me/desflow/latest/build-a-model/build-from-your-data/packing-line/index.md) of a real system. I also want desflow to fit into the tools people already use. Creating a simulation is only the first step: its value is in analysing and testing with it. So I looked for ways to manage and schedule simulations from a server, an idea inspired by Airflow, and changed the name to desflow. The server is where these come together, as one place to create, analyse, test, monitor and manage simulations, for people and for AI agents.

When I learned DES, what I needed was spread across textbooks, lecture notes and papers. So I added a [Learn](https://jaehyeon.me/desflow/latest/learn/what-is-des/index.md) section that brings it together in one place and teaches DES itself, not only desflow, with code you can run. It is for anyone who is new to DES, whether or not they use desflow.

If you already model with SimPy, desflow keeps what you know: a desflow model is SimPy underneath, with the additions above, and it covers almost everything a SimPy model can do, as [SimPy Compatibility](https://jaehyeon.me/desflow/latest/reference/simpy/simpy-compatibility/index.md) lists. [Coming from SimPy](https://jaehyeon.me/desflow/latest/reference/simpy/coming-from-simpy/index.md) shows where each part of a SimPy model goes.

## Where It Is Useful

I use desflow in my own projects, such as the demos in [benchtop](https://github.com/jaehyeon-kim/benchtop). It is useful in many kinds of project. A few examples:

- **Simulation studies.** A question such as how many packers a shop needs takes many runs of a model. In SimPy you write the replications, the statistics and the confidence intervals yourself. desflow collects the statistics, runs the [replications](https://jaehyeon.me/desflow/latest/run-a-study/repeat-the-run/number-of-runs-and-warm-up/index.md) and compares [designs](https://jaehyeon.me/desflow/latest/run-a-study/compare-designs/run-experiments/index.md) from one command, and `desflow explain` names the bottleneck before anything runs. See [Complete Model](https://jaehyeon.me/desflow/latest/learn/studies/complete-model/index.md) for the full worked example.
- **Data engineering.** Batch and streaming pipelines need data that moves like a real system. desflow writes it to Kafka, Redis, PostgreSQL, HTTP, OpenTelemetry, Parquet and JSONL files, and Iceberg tables, as history at full speed and then live. It can also send records late, twice, damaged or not at all, to [test whether a pipeline copes](https://jaehyeon.me/desflow/latest/test-your-systems/test-a-data-pipeline/index.md).
- **ML and MLOps.** A model that predicts delays or load needs training data in which queues build and clear for a reason. When a parameter changes during a run, the data shifts at a known time, which is what a drift monitor has to catch.
- **AI engineering.** An anomaly detector or an AI agent needs a known answer to be scored against. A seeded run can plant a fault and record what it planted as label records.
