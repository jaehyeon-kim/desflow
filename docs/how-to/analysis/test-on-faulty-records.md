# Test a Data Pipeline

Your pipeline gives the right numbers on clean data. Does it still, when some records come twice, late or not at all? With real data you cannot tell, because nobody knows the right answer. With a simulation you do: one file holds what was sent, and another what arrived. This page counts orders from both and compares.

---

## Before You Start

- [Delivery Faults: Late, Lost and Repeated Records](../../user-guide/live-runs-and-connectors/delivery-faults.md) explains the faults and the shop that this page uses.
- Install the file sink: `pip install "desflow[parquet]"`.

---

## Steps

### Make the Records

The Delivery Faults example packs 1,454 orders in an hour and writes them twice. `sent_*.jsonl` holds every order once. `received_*.jsonl` is what your pipeline would get:

```bash
desflow examples get faults --api yaml
cd faults/yaml
desflow run faults.yaml
```

The files are in `data/faults/`. The example has a Builder and a Low-level form too, and they write files of the same kind.

### Write the Pipeline

The pipeline answers a simple question: how many orders were packed in each five minutes? First it reads the records, in the order in which they arrived. The sink writes a file for every 500 records, and the time of each file gives the order. **A copy, a Git checkout or a CI artifact can lose these times.** If you move the files, set `batch_size: 100000` on the sinks first, so that each writes one file:

```python title="docs/snippets/guides/faulty_records_pipeline.py:read"
def read(pattern, folder="data/faults"):
    """The packed orders of the files, in the order the sink got them."""
    for path in sorted(Path(folder).glob(pattern), key=lambda p: p.stat().st_mtime_ns):
        for line in path.read_text(encoding="utf-8").splitlines():
            record = json.loads(line)
            if record.get("event_type") == "order_packed":
                yield record["key"], datetime.fromisoformat(record["timestamp"])


def window(time):
    """The start of the window that holds a time."""
    return time - (time - datetime.min.replace(tzinfo=time.tzinfo)) % WINDOW
```

Then it counts them. This is what most people write first:

```python title="docs/snippets/guides/faulty_records_pipeline.py:first"
def count_first(records):
    """Counts every record in the window of its timestamp."""
    return Counter(window(time) for _, time in records)
```

### Compare It with the Truth

Run the count on both files. The sent records give the right answer, and `compare` says how far the other one is from it:

```python title="docs/snippets/guides/faulty_records_pipeline.py:compare"
def compare(result, truth):
    """The orders that are missing from a result, and those that it has too many of."""
    return {"missing": (truth - result).total(), "extra": (result - truth).total()}
```

```text
orders sent: 1454
count_first {'missing': 0, 'extra': 60}
```

The first version counts 60 orders too many. An order that arrives twice is counted twice, and so is an order that is corrected later. **Notice what the result hides.** 21 orders never arrived, yet nothing seems to be missing, because the copies fill the gaps.

### Make It Cope

Each fault needs its own answer:

- **A record comes twice, or is corrected.** Remember the key, and count each order once.
- **A record has the wrong time.** Some devices here are an hour behind, but a late record is at most five minutes late. So if a time is more than ten minutes behind the newest one, do not believe it.
- **A record is late.** It still has its right time, so it goes into the right window.
- **A record is lost.** No pipeline can bring it back.

```python title="docs/snippets/guides/faulty_records_pipeline.py:better"
def count_better(records):
    """Counts each order once, and does not trust a clock that is far behind."""
    seen, counts, newest = set(), Counter(), None
    for key, time in records:
        if newest and newest - time > timedelta(minutes=10):
            time = newest  # a wrong clock: a late record is never this late
        newest = max(newest or time, time)
        if key not in seen:
            seen.add(key)
            counts[window(time)] += 1
    return counts
```

```text
count_better {'missing': 22, 'extra': 1}
```

Now the count is honest. The 21 lost orders are missing. One more order had a wrong clock, and its corrected time fell into the next window: one too few there, one too many here.

### Name Each Faulty Record

No record says that it is faulty. But the sent records are the truth, so a comparison by key finds the faults:

```python title="docs/snippets/guides/name_the_faults.py:name"
def packed(pattern, folder="data/faults"):
    """The packed orders of the files, in the order the sink wrote them."""
    records = []
    for path in sorted(Path(folder).glob(pattern), key=lambda p: p.stat().st_mtime_ns):
        records += [json.loads(line) for line in path.read_text("utf-8").splitlines()]
    return [r for r in records if r.get("event_type") == "order_packed"]


def name_faults(sent, received):
    """The key of each faulty record, with its fault."""
    right = {record["key"]: record for record in sent}
    faults, seen, newest = [], set(), 0
    for record in received:
        key, truth = record["key"], right[record["key"]]
        if key in seen:
            same = record["weight"] == truth["weight"]
            faults.append((key, "repeated" if same else "corrected"))
        elif record["weight"] is None:
            faults.append((key, "null field"))
        elif record["timestamp"] != truth["timestamp"]:
            faults.append((key, "wrong time"))
        elif record["sim_ts"] < newest:
            faults.append((key, "late"))
        seen.add(key)
        newest = max(newest, record["sim_ts"])
    return faults + [(key, "lost") for key in right if key not in seen]
```

```text
corrected 31
late 74
lost 21
null field 27
repeated 50
wrong time 21
```

These are exactly the numbers that desflow counted while it made the faults, in the readings `system.faults.pipeline.*`. **A late record that nothing overtook is not found.** It still came in order, so nothing shows that it was late. In this busy shop there is none, but with an order every few minutes there are many, and only the readings count them. Use the list to see which kind your pipeline gets wrong.

---

## Check the Result

Save `faulty_records_pipeline.py` from [Full Files](#full-files) in the folder where you ran the example, and run it:

```bash
python faulty_records_pipeline.py
```

```text
orders sent: 1454
count_first {'missing': 0, 'extra': 60}
count_better {'missing': 22, 'extra': 1}
```

The seed and `logical_start_time` are fixed, so every run gives these numbers. **Run the example again only after you have removed `data/`**, because a second run adds its files to the first. In a test, pytest gives each run a new folder. A change that breaks your pipeline then shows at once:

=== "YAML"

    ```python title="docs/snippets/guides/test_faulty_records.py"
    """Test a Data Pipeline: the pipeline as a test, with an empty folder for every run.

    Save it beside faults.yaml and faulty_records_pipeline.py.
    Run it with: pytest test_faulty_records.py
    """

    from pathlib import Path

    import pytest
    from faulty_records_pipeline import compare, count_better, count_first, read

    from desflow import SimulationContext

    HERE = Path(__file__).parent


    @pytest.fixture
    def records(tmp_path, monkeypatch):
        """Makes the records in a new folder, which pytest removes later."""
        monkeypatch.chdir(tmp_path)
        SimulationContext.from_yaml(HERE / "faults.yaml").run()


    def test_the_pipeline_copes_with_the_faults(records):
        truth = count_first(read("sent_*.jsonl"))
        result = compare(count_better(read("received_*.jsonl")), truth)
        assert result["missing"] <= 22  # 21 orders are lost, and one has a wrong clock
        assert result["extra"] <= 1
    ```

=== "Builder"

    Run the script of the example in place of the `from_yaml` line: `subprocess.run([sys.executable, HERE / "faults_example.py"], check=True)`. It writes its files to the new folder too. Then put your own numbers into the test.

=== "Low-level"

    Use the line of the Builder tab with the script of the Low-level form.

To test your own pipeline, point it at `received_*.jsonl`, or give the faults to a sink that your pipeline reads already, such as Kafka. Keep the second sink without faults.

---

## Full Files

??? example "Full files"

    ```python title="docs/snippets/guides/name_the_faults.py"
    """Test a Data Pipeline: says for each received record which fault it has.

    It compares the files that the Delivery Faults example writes to data/faults/.
    Run it with: python name_the_faults.py
    """

    import json
    from collections import Counter
    from pathlib import Path


    def packed(pattern, folder="data/faults"):
        """The packed orders of the files, in the order the sink wrote them."""
        records = []
        for path in sorted(Path(folder).glob(pattern), key=lambda p: p.stat().st_mtime_ns):
            records += [json.loads(line) for line in path.read_text("utf-8").splitlines()]
        return [r for r in records if r.get("event_type") == "order_packed"]


    def name_faults(sent, received):
        """The key of each faulty record, with its fault."""
        right = {record["key"]: record for record in sent}
        faults, seen, newest = [], set(), 0
        for record in received:
            key, truth = record["key"], right[record["key"]]
            if key in seen:
                same = record["weight"] == truth["weight"]
                faults.append((key, "repeated" if same else "corrected"))
            elif record["weight"] is None:
                faults.append((key, "null field"))
            elif record["timestamp"] != truth["timestamp"]:
                faults.append((key, "wrong time"))
            elif record["sim_ts"] < newest:
                faults.append((key, "late"))
            seen.add(key)
            newest = max(newest, record["sim_ts"])
        return faults + [(key, "lost") for key in right if key not in seen]


    if __name__ == "__main__":
        faults = name_faults(packed("sent_*.jsonl"), packed("received_*.jsonl"))
        for fault, count in sorted(Counter(fault for _, fault in faults).items()):
            print(fault, count)
    ```

    ```python title="docs/snippets/guides/faulty_records_pipeline.py"
    """Test on Faulty Records: a pipeline that counts packed orders in windows of five minutes,
    in a first version and in one that copes with the faults, and the count to compare with.

    It reads the files that the Delivery Faults example writes to data/faults/.
    """

    import json
    from collections import Counter
    from datetime import datetime, timedelta
    from pathlib import Path

    WINDOW = timedelta(minutes=5)


    def read(pattern, folder="data/faults"):
        """The packed orders of the files, in the order the sink got them."""
        for path in sorted(Path(folder).glob(pattern), key=lambda p: p.stat().st_mtime_ns):
            for line in path.read_text(encoding="utf-8").splitlines():
                record = json.loads(line)
                if record.get("event_type") == "order_packed":
                    yield record["key"], datetime.fromisoformat(record["timestamp"])


    def window(time):
        """The start of the window that holds a time."""
        return time - (time - datetime.min.replace(tzinfo=time.tzinfo)) % WINDOW


    def count_first(records):
        """Counts every record in the window of its timestamp."""
        return Counter(window(time) for _, time in records)


    def count_better(records):
        """Counts each order once, and does not trust a clock that is far behind."""
        seen, counts, newest = set(), Counter(), None
        for key, time in records:
            if newest and newest - time > timedelta(minutes=10):
                time = newest  # a wrong clock: a late record is never this late
            newest = max(newest or time, time)
            if key not in seen:
                seen.add(key)
                counts[window(time)] += 1
        return counts


    def compare(result, truth):
        """The orders that are missing from a result, and those that it has too many of."""
        return {"missing": (truth - result).total(), "extra": (result - truth).total()}


    if __name__ == "__main__":
        truth = count_first(read("sent*.jsonl"))
        print("orders sent:", truth.total())
        for count in (count_first, count_better):
            print(count.__name__, compare(count(read("received*.jsonl")), truth))
    ```
