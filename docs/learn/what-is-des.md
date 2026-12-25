# What Is Discrete-Event Simulation?

A simulation answers "what would happen if" on a computer, before you try it in real life. This page explains the kind of simulation that desflow runs. It assumes no maths and no earlier knowledge.

Think of a packing shop. Orders arrive about every 2 seconds, and a packer takes 1.5 seconds to pack one. Will orders queue? What if a second packer starts at 9:30, or twenty orders arrive at once?

An average cannot tell you. On average the packer has time to spare: 1.5 seconds of work for every 2 seconds. But orders do not arrive evenly. When three come close together, the second and third have to wait, and the average hides it.

You could answer by watching the shop with a notebook. Most of the time nothing changes, so you would write down only the moments when something happens: an order arrives, a packer starts on it, the order is packed. Those notes are enough to say who waited and for how long.

![The packing shop: orders arrive, wait in a queue, are packed by the packers and leave; the notebook lists order 1 arriving and starting at 0.0 s, packed at 1.5 s, and order 2 arriving and starting at 2.6 s, packed at 4.1 s](../assets/diagrams/packing-shop.png)

A **discrete-event simulation** (DES) is that notebook, written by a computer. You describe the shop: how often orders come, how long packing takes, how many packers there are. The computer plays it out and writes down what happens. To see what a second packer would do, change the description and run it again.

The same idea fits any place where work arrives and capacity is limited, such as a factory, a warehouse, a support desk or a network.

---

## Time Jumps from Event to Event

Each moment in the notebook is an **event**: something that happens at one instant and changes the shop. Between two events nothing changes, so the simulation does not play the time in between. It keeps a list of the events still to come, takes the earliest, moves its clock straight to it and carries it out.

![The simulation clock jumps from event to event: order 1 arrives and starts at 0.0 s and finishes at 1.5 s, order 2 arrives and starts at 2.6 s and finishes at 4.1 s. Just after 0.0 s the event list holds order 1 finishing at 1.5 s and order 2 arriving at 2.6 s, so the clock jumps to 1.5 s](../assets/diagrams/event-clock.png)

Carrying out one event usually adds another to the list. When the packer starts on an order at 0.0 seconds, the simulation adds "order 1 is packed" at 1.5 seconds. That is how the shop keeps going by itself.

Because the clock jumps, a week in the shop takes only as long as the computer needs for its events. desflow can also slow the clock to real time, so that another system can read the events as if the shop were live.

---

## Orders Wait for What They Need

Three words describe almost every model:

- An **entity** is a thing that moves through the model. Here it is an order.
- A **resource** is something limited that an entity holds while it is served. Here it is a packer.
- A **queue** is where entities wait when every unit of the resource is busy.

You decide how long packing takes. You do not decide how long an order waits. The wait comes out of the run, from when the orders happened to arrive and how many packers were free. This is what a simulation is for: you put in what you know, such as arrivals and packing times, and it gives you what you do not know, such as waits.

An entity can also carry facts about itself, called **attributes**, such as whether an order is express. A rule in the model can read them, for example to pack express orders first.

---

## Each Run Leaves Records

Each event becomes a **record** that says when it happened, to which order and what it was. In the shop, every order leaves three: `queued`, `started` and `order_packed`. The time between the first two is its wait.

desflow sends these records to a file, Kafka or a database while the simulation runs. So one model has two uses:

- **To answer a question:** how many packers does the shop need?
- **To make data:** a stream of orders in which queues grow and clear for a reason, as they do in a real shop.

For both uses, check that the work can be done at all. If orders arrive faster than the packers can ever pack them, the queue grows without end. [Queues and Capacity](first-model/queues-and-capacity.md) shows how to check this before a run.

---

## Some Questions Have a Natural End

"How many orders are left when the shop closes?" is about one day. The run is one day too, from the empty shop in the morning to closing time. This is a **terminating** study.

"How long does an order wait when the shop is busy?" has no such end. It is about the shop once it is running normally. A run starts with an empty shop, where nobody waits yet, so its first minutes are left out. This is a **steady-state** study, and the part left out is the **warm-up**.

Decide which kind yours is before you run anything, because it sets how long to run and what to leave out. [Output Analysis](concepts/output-analysis.md) goes further, once you have run a model.

---

## Build One Yourself

desflow keeps the list of events and the clock for you, on top of [SimPy](https://simpy.readthedocs.io/), a Python library for simulation. You describe the arrivals, the work and the resources. [First Simulation](first-model/first-simulation.md) builds this packing shop in one short file and runs it, and the pages after it add one idea at a time.

---

## Sources

- Banks et al., *Discrete-Event System Simulation*, chapter 3, General Principles, read through [lecture notes on that chapter](https://eg.bucknell.edu/~xmeng/Course/CS6337/Note/master/node15.html).
- Ingalls, "Introduction to Simulation" (Winter Simulation Conference, 2001), read through [its published text](https://www.informs-sim.org/wsc01papers/002.PDF).
- [Banks et al.'s lecture notes on output analysis](https://courses.grainger.illinois.edu/ece541/fa2016/OutputAnalysis.pdf), for the two kinds of study.
- The explanations are our own.
