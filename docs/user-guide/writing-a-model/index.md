# Writing a Model

You can write the same shop in three ways: as a YAML file, with the builder in Python, or with the low-level API. All three give the same simulation. This page helps you choose.

---

## Which to Choose

| | YAML Blueprint | Builder API | Low-level API |
|---|---|---|---|
| **You write** | a file that describes the shop | Python that describes the shop | every step yourself, as in SimPy |
| **You run it with** | `desflow run shop.yaml` | `app.run()` in your script | `env.run()` in your script |
| **It is best when** | you change numbers between runs, or others read the model | most of the model is logic of your own, or a loop builds it | the builder cannot do what you need |
| **You give up** | loops and functions, but the file can call Python | the short file | everything that is done for you: queueing, records, statistics |

**Start with YAML.** It is the shortest, `desflow check` finds your mistakes before a run, and [it can call Python](../../how-to/tools/yaml-advanced.md) where you need a function.

---

## Why You Can Change Your Mind

The three are layers. A YAML file makes the calls that a builder script would make, and the builder writes what you would write by hand with the low-level API:

![A YAML blueprint makes the builder calls a script would make; the builder's run() compiles a SimParameter, builds the DynamicRealtimeEnvironment and starts the SimPy processes, which is what a low-level script writes by hand](../../assets/diagrams/ways-to-write.png)

So you can mix them. A YAML file can use a Python function, and a builder model can run a process written with SimPy. [First Simulation](../../learn/first-model/first-simulation.md) shows one model in all three, side by side.

---

## Read Next

- [YAML Blueprints](blueprints.md), [Builder API](builder-api.md) or [Low-level API](low-level-api.md), for the way you chose.
- [Best Practices](best-practices.md), to keep the model easy to read, repeat and test.
- [How desflow Works](../how-desflow-works.md), for what happens during a run.
