# Readiness and Reporting

Your model works and you believe its answer. Why should anybody else? This page is about that: how much checking a decision deserves, what a report must say, and what to share. It uses three published checklists, and shows which parts desflow does for you.

---

## Ready for What

A model is never simply "ready". It is ready for one question. The shop model can tell you how many packers the busy hour needs. It knows nothing about a holiday week, however good its code is.

So write two things next to the answer: the question that the model was checked for, and what it does not cover. In [Complete Model](../studies/complete-model.md) one of the limits is "One busy hour only; the rest of the day is not modelled". You put this in the experiment file, and `report.md` prints it.

---

## Model Readiness Checklist

How much checking is enough? It depends on what a wrong answer costs. The open book [HSMA: the little book of DES](https://des.hsma.co.uk/) has a [checklist](https://des.hsma.co.uk/model_checklist.html) with three levels:

- **Bronze**, for a small or medium decision in one organisation: the logic is checked, there are enough runs with a warm-up and a fixed seed, the result was compared with the real system, and the people who do the work have looked at it.
- **Silver**, for a costly decision or several departments: also automated tests, a review of the code, version control, an open licence, a sensitivity analysis and a formal report.
- **Gold**, for a model that others will use again: also a documentation site, an archive with a permanent address, a way to run it online, and tests against past data.

Choose the level first, then do all of it. What you leave out belongs in the report as a limit.

A good part comes with desflow:

| What the checklist asks | Who does it |
|---|---|
| A fixed seed, and results that repeat | desflow |
| Many runs, with an interval | desflow. You decide [how many](output-analysis.md#how-many-replications) |
| A warm-up, chosen from evidence | [`desflow warmup`](../../user-guide/results/replications.md#find-the-warm-up) suggests one |
| A record of every design and input | an [experiment](../../user-guide/results/experiments.md) keeps it |
| A comparison with the real system | the experiment does it. You bring the numbers |
| Checks of the logic | you, with [Checking and Validating](checking-and-validating.md) |
| Assumptions, sources and limits | you |

---

## Reporting a Study

Start with the answer and its ±. After that, a reader wants to know six things. They come from a published checklist called [STRESS-DES](https://des.hsma.co.uk/stress_des.html):

1. **Objectives.** What was the question, and which number answers it?
2. **Logic.** How does the model work, and what does it leave out?
3. **Data.** Where did each number come from?
4. **Experimentation.** How long were the runs, how many, and which designs?
5. **Implementation.** Which software, and which version?
6. **Code access.** Where can I get it?

One short paragraph for each is enough. The `report.md` of an experiment answers 1, 3 and 4 and gives the versions for 5. You add how the model works, how you checked it and where the files are.

### Tell It to a Manager

A manager needs the answer, how sure you are, and what it rests on. Write it in minutes and in the words of the workplace. A shop asked how many packers it needs on Monday mornings:

> **We need 3 packers.** With 3, an order waits 5.5 minutes on average, and we are quite sure that this average is between 3.8 and 7.2. On the worst of 40 simulated mornings it was 22.8 minutes. With 2 packers the queue grows all morning. A fourth packer would save about 4.2 minutes for each order.
>
> This assumes an order every 5 minutes, and packing times of 6 to 20 minutes, 12 on average. We have not measured the packing yet.

The numbers come from the study in [Choose the Number of Workers](../../how-to/analysis/how-many-people.md): the tables of its `report.md`, divided by 60. The worst morning comes from `results.csv`.

---

## Sharing the Model

The best evidence is that somebody else can run it and get the same numbers. With desflow they will, if you give them four things:

- the model file;
- the experiment file, which holds the seed;
- the data that it reads;
- the version of desflow.

Put them in one repository with a licence. The full list is the [STARS framework](https://des.hsma.co.uk/stars.html). For a model that others should build on, it also asks for an identifier for each author, a citation file and an archive with a permanent address.

---

## Key Takeaways

- A model is ready for one question. Say which, and say what it does not cover.
- Let the cost of a wrong answer decide how much you check.
- Give the answer first, then the six points.
- Share the files, the seed and the version, so that others get the same numbers.

[Common Mistakes](common-mistakes.md) is a good last look before you send the report.

---

## Sources

- The open book [HSMA: the little book of DES](https://des.hsma.co.uk/), its chapters [Model Readiness Checklist](https://des.hsma.co.uk/model_checklist.html), [STRESS-DES Reporting](https://des.hsma.co.uk/stress_des.html) and [The STARS Framework](https://des.hsma.co.uk/stars.html). The chapters are under the CC BY-NC-SA licence, so none of their text is copied here. We read the three and link them, and the lists above are our own summaries.
- Monks, Currie, Onggo, Robinson, Kunc and Taylor, "Strengthening the reporting of empirical simulation studies: Introducing the STRESS guidelines" ([Journal of Simulation, 2019](https://doi.org/10.1080/17477778.2018.1442155)).
- Monks, Harper and Mustafee, "Towards sharing tools and artefacts for reusable simulations in healthcare" ([Journal of Simulation, 2024](https://doi.org/10.1080/17477778.2024.2347882)).
