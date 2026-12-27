# Names and Places

Test data looks better with real-looking people in it. This page fills records with names, emails, cities and jobs, and with products whose title and price belong together.

---

## Before You Start

- Copy the YAML or Python file from [Full Files](#full-files), at the end of the page, into a folder of your own, and run the commands there.
- New to desflow? [First Simulation](../../learn/first-model/first-simulation.md) explains arrivals, tasks and records.
- [Choose a Sink (Egress)](../../user-guide/live-runs-and-connectors/egress.md#example-one-shop-four-sinks) shows how to write the records somewhere else than the console.
- Install the library that invents the names: `pip install "desflow[fake]"`.

---

## Steps

### Describe the Arrival

A customer signs up about every 2 seconds. `rate: 0.5` means half a customer each second.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/realistic_fields.yaml:arrivals" hl_lines="2"
    arrivals:
      signups: {dist: exponential, rate: 0.5, spawn: signup}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/realistic_fields_builder.py:arrival"
    app.add_arrival("signups", "exponential", rate=0.5, spawn="signup")
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/realistic_fields_low_level.py:arrival"
    signups_gap = DistributionConfig(dist="exponential", rate=0.5)
    # The random sequence the blueprint's draw uses
    signups_gap.stream = "arrival.signups"
    ```

### Draw Names and Places

[`fake`](../../generators/text-and-ids/fake.md) uses the library [Faker](https://faker.readthedocs.io/en/master/providers.html). `method` is the name of a method of one of its providers, such as `name`, `city` or `phone_number`. `locale: de_DE` gives German values.

=== "YAML"

    ```yaml title="docs/snippets/generate-data/realistic_fields.yaml:tasks" hl_lines="5 6 7 8 9"
    tasks:
      signup:
        payload:
          customer_id: {gen: sequence, start: 1}
          name: {gen: fake, method: name}
          email: {gen: fake, method: email}
          city: {gen: fake, method: city}
          german_city: {gen: fake, method: city, locale: de_DE}
          job: {gen: fake, method: job}
          favourite: {gen: row, file: realistic_fields_products.csv, weight: popularity}
    ```

=== "Builder"

    ```python title="docs/snippets/generate-data/realistic_fields_builder.py:payload"
    signup_payload = Template(
        {
            "customer_id": {"gen": "sequence", "start": 1},
            "name": {"gen": "fake", "method": "name"},
            "email": {"gen": "fake", "method": "email"},
            "city": {"gen": "fake", "method": "city"},
            "german_city": {"gen": "fake", "method": "city", "locale": "de_DE"},
            "job": {"gen": "fake", "method": "job"},
            "favourite": {"gen": "row", "file": CSV, "weight": "popularity"},
        },
        name="tasks.signup",
    )

    @app.task(name="signup")
    def signup(task_id):
        """Gives one signup record."""
        return signup_payload
    ```

=== "Low-level"

    ```python title="docs/snippets/generate-data/realistic_fields_low_level.py:fields"
    sampler = Sampler(seed=42)

    def faker(place, locale="en_US"):
        """A Faker seeded from the random sequence of the generator at `place`."""
        fake = Faker(locale)
        fake.seed_instance(int(sampler.generator(place + "#fake").integers(2**32)))
        return fake

    name = faker("tasks.signup.payload.name")
    email = faker("tasks.signup.payload.email")
    city = faker("tasks.signup.payload.city")
    german_city = faker("tasks.signup.payload.german_city", "de_DE")
    job = faker("tasks.signup.payload.job")
    # A cell of digits is a number, as the `row` generator reads it
    with CSV.open(encoding="utf-8") as file:
        products: list = [
            {
                "sku": row["sku"],
                "title": row["title"],
                "price": float(row["price"]),
                "popularity": int(row["popularity"]),
            }
            for row in csv.DictReader(file)
        ]
    total = sum(product["popularity"] for product in products)
    shares = [product["popularity"] / total for product in products]
    favourite = sampler.generator("tasks.signup.payload.favourite")
    ```

    ```python title="docs/snippets/generate-data/realistic_fields_low_level.py:payload"
    def signups_source():
        number = 0
        while True:
            yield env.timeout(sampler.sample(signups_gap))
            number += 1
            payload = {
                "customer_id": number,
                "name": name.name(),
                "email": email.email(),
                "city": city.city(),
                "german_city": german_city.city(),
                "job": job.job(),
                "favourite": dict(
                    products[int(favourite.choice(len(products), p=shares))]
                ),
            }
            env.publish_event(
                f"signups-{number}", payload, task="signup", instance=number - 1
            )

    env.process(signups_source())
    ```

    The script makes one Faker for each field, each with a seed of its own, so the names are the same in every run.

### Keep Related Fields Together

A notebook for the price of a pen looks wrong. [`row`](../../generators/files-and-python/row.md) takes a whole row of a CSV or Parquet file, so the sku, the title and the price always belong together. `weight: popularity` takes popular rows more often: the notebook has 12 of the 30 points, so it is the favourite of 12 customers in 30.

```csv title="docs/snippets/generate-data/realistic_fields_products.csv"
sku,title,price,popularity
P-100,Desk lamp,24.90,5
P-101,Notebook,4.50,12
P-102,Water bottle,16.00,8
P-103,Backpack,59.00,3
P-104,Headphones,89.00,2
```

Save this file beside the model. In Python, a path is read from the folder where you start the script, so the Builder file builds the path from its own place.

---

## Check the Result

Print the first 3 records:

=== "YAML"

    ```bash
    desflow run realistic_fields.yaml --sample 3
    ```

=== "Builder"

    ```bash
    python realistic_fields_builder.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

=== "Low-level"

    ```bash
    python realistic_fields_low_level.py
    ```

    This prints all records of the run, as `[EVT]` lines with the same values.

<!-- records: gd-realistic-fields -->
```text
{"stream_type":"event","sim_ts":8.590320322744143,"timestamp":"...","key":"signups-1","task":"signup","instance":0,"value":{"customer_id":1,"name":"Mr. Roy Castro","email":"candacestevens@example.net","city":"South Jeremy","german_city":"Görlitz","job":"Librarian, public","favourite":{"sku":"P-101","title":"Notebook","price":4.5,"popularity":12}}}
{"stream_type":"event","sim_ts":10.844439604632683,"timestamp":"...","key":"signups-2","task":"signup","instance":1,"value":{"customer_id":2,"name":"James Mclaughlin","email":"vlang@example.org","city":"West Heatherton","german_city":"Bremervörde","job":"Optician, dispensing","favourite":{"sku":"P-102","title":"Water bottle","price":16.0,"popularity":8}}}
{"stream_type":"event","sim_ts":16.652088685514833,"timestamp":"...","key":"signups-3","task":"signup","instance":2,"value":{"customer_id":3,"name":"Emily Simmons","email":"gnichols@example.com","city":"Jenniferfurt","german_city":"Weißwasser","job":"Cabin crew","favourite":{"sku":"P-100","title":"Desk lamp","price":24.9,"popularity":5}}}
```

Another version of Faker may give other names. `date_of_birth` and other methods that read today's date give other values every day, even with a seed.

---

## Full Files

??? example "Full files"

    === "YAML"

        ```yaml title="docs/snippets/generate-data/realistic_fields.yaml"
        # Realistic fields: Faker names, emails and places, and products from a CSV file.
        #
        # A customer signs up about every 2 seconds. Their name, email, city and job come
        # from Faker, one `fake` generator for each field, and `german_city` is a city drawn
        # in the German locale (`de_DE`). A Faker method that reads today's date would change
        # the records from day to day, so this file uses none. The product is one row of
        # realistic_fields_products.csv, chosen by the popularity column, so the sku, title and
        # price stay together.
        #
        # Needs: the fake extra.
        # Run it with: desflow run docs/snippets/generate-data/realistic_fields.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          signups: {dist: exponential, rate: 0.5, spawn: signup}

        tasks:
          signup:
            payload:
              customer_id: {gen: sequence, start: 1}
              name: {gen: fake, method: name}
              email: {gen: fake, method: email}
              city: {gen: fake, method: city}
              german_city: {gen: fake, method: city, locale: de_DE}
              job: {gen: fake, method: job}
              favourite: {gen: row, file: realistic_fields_products.csv, weight: popularity}

        run: {until: 20}
        ```

        ```csv title="docs/snippets/generate-data/realistic_fields_products.csv"
        sku,title,price,popularity
        P-100,Desk lamp,24.90,5
        P-101,Notebook,4.50,12
        P-102,Water bottle,16.00,8
        P-103,Backpack,59.00,3
        P-104,Headphones,89.00,2
        ```

    === "Builder"

        ```python title="docs/snippets/generate-data/realistic_fields_builder.py"
        """Realistic fields: Faker names, emails and places, and products from a CSV file.

        The builder version of `realistic_fields.yaml`: a customer signs up about every 2
        seconds, with fields from Faker and a product from a CSV file.

        Needs: the fake extra.
        Run it with: python docs/snippets/generate-data/realistic_fields_builder.py
        """

        import logging
        from datetime import datetime, timezone
        from pathlib import Path

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        CSV = str(Path(__file__).with_name("realistic_fields_products.csv"))
        UNTIL = 20


        def build() -> SimulationContext:
            """Builds the model."""
            app = SimulationContext(
                sim_id="Shop",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.add_arrival("signups", "exponential", rate=0.5, spawn="signup")
            signup_payload = Template(
                {
                    "customer_id": {"gen": "sequence", "start": 1},
                    "name": {"gen": "fake", "method": "name"},
                    "email": {"gen": "fake", "method": "email"},
                    "city": {"gen": "fake", "method": "city"},
                    "german_city": {"gen": "fake", "method": "city", "locale": "de_DE"},
                    "job": {"gen": "fake", "method": "job"},
                    "favourite": {"gen": "row", "file": CSV, "weight": "popularity"},
                },
                name="tasks.signup",
            )

            @app.task(name="signup")
            def signup(task_id):
                """Gives one signup record."""
                return signup_payload


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="docs/snippets/generate-data/realistic_fields_low_level.py"
        """Realistic fields: Faker names, emails and places, and products from a CSV file.

        The low-level version of `realistic_fields.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. Each
        field has a Faker of its own, seeded from the random sequence the blueprint's generator
        at that place uses (its place with `#fake` added), and the product is one row of the
        CSV file read with the `csv` module, chosen by `Sampler.generator(<place>)` with the
        popularity column as the weights.

        Needs: the fake extra.
        Run it with: python docs/snippets/generate-data/realistic_fields_low_level.py
        """

        import csv
        import logging
        from datetime import datetime, timezone
        from pathlib import Path

        from faker import Faker

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        CSV = Path(__file__).with_name("realistic_fields_products.csv")
        UNTIL = 20
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT: dict = {"logical_start_time": START, "timezone": "UTC"}


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrival on `env`."""
            sampler = Sampler(seed=42)

            def faker(place, locale="en_US"):
                """A Faker seeded from the random sequence of the generator at `place`."""
                fake = Faker(locale)
                fake.seed_instance(int(sampler.generator(place + "#fake").integers(2**32)))
                return fake

            name = faker("tasks.signup.payload.name")
            email = faker("tasks.signup.payload.email")
            city = faker("tasks.signup.payload.city")
            german_city = faker("tasks.signup.payload.german_city", "de_DE")
            job = faker("tasks.signup.payload.job")
            # A cell of digits is a number, as the `row` generator reads it
            with CSV.open(encoding="utf-8") as file:
                products: list = [
                    {
                        "sku": row["sku"],
                        "title": row["title"],
                        "price": float(row["price"]),
                        "popularity": int(row["popularity"]),
                    }
                    for row in csv.DictReader(file)
                ]
            total = sum(product["popularity"] for product in products)
            shares = [product["popularity"] / total for product in products]
            favourite = sampler.generator("tasks.signup.payload.favourite")
            signups_gap = DistributionConfig(dist="exponential", rate=0.5)
            # The random sequence the blueprint's draw uses
            signups_gap.stream = "arrival.signups"

            def signups_source():
                number = 0
                while True:
                    yield env.timeout(sampler.sample(signups_gap))
                    number += 1
                    payload = {
                        "customer_id": number,
                        "name": name.name(),
                        "email": email.email(),
                        "city": city.city(),
                        "german_city": german_city.city(),
                        "job": job.job(),
                        "favourite": dict(
                            products[int(favourite.choice(len(products), p=shares))]
                        ),
                    }
                    env.publish_event(
                        f"signups-{number}", payload, task="signup", instance=number - 1
                    )

            env.process(signups_source())


        def run() -> None:
            """Runs the model unpaced into the console."""
            env = DynamicRealtimeEnvironment(factor=0, **ENVIRONMENT)
            env.setup_egress([ConsoleEgress()])
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run()
        ```
