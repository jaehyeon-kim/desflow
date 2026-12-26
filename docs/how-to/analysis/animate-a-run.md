# Animate a Run

A table of waits convinces few people. A film of the orders does: they arrive, line up, are packed and leave. This page makes one from the event log of a run.

---

## Before You Start

- [Analyse the Event Log](analyse-the-event-log.md) makes the event log that this page draws.
- Install [vidigi](https://hsma-tools.github.io/vidigi/vidigi_docs/), a package that animates event logs: `pip install "vidigi==2.0.0" "desflow[parquet]"`.

---

## Steps

### Build the Log

vidigi takes our log almost as it is, as a pandas table. Only one thing is missing. It draws each packer as a place with a number, so each packing step must say which packer did it. There is one packer, number 1:

```python title="docs/snippets/guides/animate_a_run.py:log"
def vidigi_log(out: Path) -> pd.DataFrame:
    """The run's event log as a pandas table, with the packer's slot on its use rows."""
    log = event_log(read_events(out)).to_pandas()
    # vidigi draws the packers in numbered slots; there is one packer, so slot 1
    log["resource_id"] = log["event_type"].eq("resource_use").map({True: 1})
    return log
```

It draws one run at a time, and refuses a log with more.

### Place the Events

Say where on the screen each step happens, and what it is called:

```python title="docs/snippets/guides/animate_a_run.py:positions"
# Where each event is drawn: the arrival, the queue, the packer and the exit
POSITIONS = pd.DataFrame(
    [
        {"event": "arrival", "x": 250, "y": 220, "label": "Arrival"},
        {"event": "waiting_for_packer", "x": 250, "y": 160, "label": "Waiting"},
        {
            "event": "packing_start",
            "x": 250,
            "y": 100,
            "label": "Packing",
            "resource": "packers",
        },
        {"event": "depart", "x": 250, "y": 40, "label": "Shipped"},
    ]
)
```

### Animate

This makes the film, with one picture for every 2 seconds:

```python title="docs/snippets/guides/animate_a_run.py:animate"
def animation(log: pd.DataFrame) -> Figure:
    """The Plotly animation of the run, one frame for every 2 simulated seconds."""
    figure = animate_activity_log(
        log,
        POSITIONS,
        scenario={"packers": 1},  # the number of packers drawn at the packing event
        simulation_time_unit="seconds",
        every_x_time_units=FRAME_SECONDS,
        limit_duration=RUN_SECONDS,
        plotly_height=480,
        override_x_max=400,
        stage_label_offset=30,  # room for the order icon before each label
        override_y_max=260,
        text_size=14,
        entity_icon_size=16,
        gap_between_entities=32,  # clear of the icon size at a phone width
    )
    # Narrow side margins leave the plot wide enough for the labels on a phone
    figure.update_layout(margin={"l": 10, "r": 10})
    return figure
```

---

## Check the Result

`make` runs the shop and draws it. Give it the run of any form, because all write the same events:

```python title="docs/snippets/guides/animate_a_run.py:make"
def make(out: Path, run_shop=run) -> Figure:
    """Runs the shop into out and animates it.

    run_shop is the run of any form: run, run_yaml or the low-level script's run.
    """
    run_shop(out)
    return animation(vidigi_log(out))
```

Two minutes give **61** pictures with all **45** orders.

Save it as a web page with `figure.write_html("animate_a_run.html", include_plotlyjs="cdn", config={"responsive": True})`. This is the result. Press play, or drag the slider:

<iframe src="../../../assets/charts/animate-a-run.html" title="The shop's orders arriving, waiting, being packed and leaving over two minutes" width="100%" height="500" loading="lazy"></iframe>

---

## Full Files

The script imports the functions of Analyse the Event Log, so keep it in one folder with the [files of that page](analyse-the-event-log.md#full-files).

??? example "Full files"

    ```python title="docs/snippets/guides/animate_a_run.py"
    """Animate a Run: the shop's event log, animated with vidigi.

    The script runs the shop of Analyse the Event Log for two minutes, reads its Parquet
    files back as an event log, adds the one column vidigi needs beyond it, and animates
    the run with vidigi 2.0.0's animate_activity_log: one frame for every 2 simulated
    seconds. python animate_a_run.py writes the animation to animate_a_run.html. Every
    form of the shop writes the same events, so `make` animates any of them.
    """

    import tempfile
    from pathlib import Path

    import pandas as pd
    from analyse_the_event_log import RUN_SECONDS, event_log, read_events, run
    from plotly.graph_objects import Figure
    from vidigi.animation import animate_activity_log

    FRAME_SECONDS = 2


    def vidigi_log(out: Path) -> pd.DataFrame:
        """The run's event log as a pandas table, with the packer's slot on its use rows."""
        log = event_log(read_events(out)).to_pandas()
        # vidigi draws the packers in numbered slots; there is one packer, so slot 1
        log["resource_id"] = log["event_type"].eq("resource_use").map({True: 1})
        return log


    # Where each event is drawn: the arrival, the queue, the packer and the exit
    POSITIONS = pd.DataFrame(
        [
            {"event": "arrival", "x": 250, "y": 220, "label": "Arrival"},
            {"event": "waiting_for_packer", "x": 250, "y": 160, "label": "Waiting"},
            {
                "event": "packing_start",
                "x": 250,
                "y": 100,
                "label": "Packing",
                "resource": "packers",
            },
            {"event": "depart", "x": 250, "y": 40, "label": "Shipped"},
        ]
    )


    def animation(log: pd.DataFrame) -> Figure:
        """The Plotly animation of the run, one frame for every 2 simulated seconds."""
        figure = animate_activity_log(
            log,
            POSITIONS,
            scenario={"packers": 1},  # the number of packers drawn at the packing event
            simulation_time_unit="seconds",
            every_x_time_units=FRAME_SECONDS,
            limit_duration=RUN_SECONDS,
            plotly_height=480,
            override_x_max=400,
            stage_label_offset=30,  # room for the order icon before each label
            override_y_max=260,
            text_size=14,
            entity_icon_size=16,
            gap_between_entities=32,  # clear of the icon size at a phone width
        )
        # Narrow side margins leave the plot wide enough for the labels on a phone
        figure.update_layout(margin={"l": 10, "r": 10})
        return figure


    def make(out: Path, run_shop=run) -> Figure:
        """Runs the shop into out and animates it.

        run_shop is the run of any form: run, run_yaml or the low-level script's run.
        """
        run_shop(out)
        return animation(vidigi_log(out))


    if __name__ == "__main__":
        with tempfile.TemporaryDirectory() as folder:
            figure = make(Path(folder))
        figure.write_html(
            "animate_a_run.html", include_plotlyjs="cdn", config={"responsive": True}
        )
        print(f"{len(figure.frames)} frames")
    ```
