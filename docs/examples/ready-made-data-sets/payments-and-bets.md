# Payments and Bets

Streams of money, where the interesting pattern is put in on purpose: a stolen card, or a bet and its payout.

---

## Before You Start

[Install desflow](../../get-started/installation.md). Each entry shows the lines of its model that matter most, and the command that runs it. Copy the whole file from [Full Files](#full-files) and save it under the name in its title. `--stdout` prints the records, so the YAML form needs no service.

Each block of records shows only the ones that make the point, with their `timestamp` shortened to `...`.

---

## Entries

### A Stolen Card

Payments arrive from twenty cards, and 3 percent of them come from a card that has just been stolen. Two seconds later the same card makes three large payments. Every record is keyed by its card, so a fraud detector can follow each card on its own.

The payments of the first stolen card:

<!-- records: gallery-stolen_card_makes_three_large_payments -->
```text
{"stream_type":"event","sim_ts":16.486608534645093,"timestamp":"...","key":"card-16","task":"payment","instance":19,"value":{"card":"card-16","amount":45.13,"stolen":false}}
{"stream_type":"event","sim_ts":20.28789816339914,"timestamp":"...","key":"card-16","task":"payment","instance":21,"value":{"card":"card-16","amount":83.49,"stolen":true}}
{"stream_type":"event","sim_ts":22.28789816339914,"timestamp":"...","key":"card-16","task":"large_payment","instance":0,"value":{"card":"card-16","amount":1899.43,"fraud":true}}
{"stream_type":"event","sim_ts":22.28789816339914,"timestamp":"...","key":"card-16","task":"large_payment","instance":1,"value":{"card":"card-16","amount":734.82,"fraud":true}}
{"stream_type":"event","sim_ts":22.28789816339914,"timestamp":"...","key":"card-16","task":"large_payment","instance":2,"value":{"card":"card-16","amount":836.39,"fraud":true}}
```

`card-16` makes a normal payment, then one marked `stolen`. Two seconds later come three payments of 735 to 1,899, marked `fraud`. A detector should find those three without reading the marks.

=== "YAML"

    ```yaml title="examples/gallery/stolen_card_makes_three_large_payments.yaml:key"
    burst:
      payload: null
      spawn:
        task: large_payment
        count: 3
        after: 2
        args:
          card: {gen: upstream, path: card}
    large_payment:
      key: {gen: expr, expr: arg.card}
      payload:
        card: {gen: expr, expr: arg.card}
        amount: {gen: uniform, low: 500, high: 2000, decimals: 2}
        fraud: true
    ```

    ```bash
    desflow run stolen_card_makes_three_large_payments.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/stolen_card_makes_three_large_payments_builder.py:key"
    @app.task(
        name="payment",
        next=Next(when=[Rule(condition="payload.stolen", task="burst")]),
    )
    def payment(task_id):
        return payment_payload

    @app.task(
        name="burst",
        spawn=Spawn(
            task="large_payment",
            count=3,
            after=2,
            args={"card": generator({"gen": "upstream", "path": "card"})},
        ),
    )
    def burst(task_id):
        return NO_RECORD

    @app.task(name="large_payment", key=generator({"gen": "expr", "expr": "arg.card"}))
    def large_payment(task_id):
        return large_payment_payload
    ```

    ```bash
    python stolen_card_makes_three_large_payments_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/stolen_card_makes_three_large_payments_low_level.py:key"
    def stolen_card(card):
        """Three large payments on the card, two seconds after the normal one."""
        yield env.timeout(2)
        for _ in range(3):
            payload = {
                "card": card,
                "amount": round(500 + (2000 - 500) * large_amount.random(), 2),
                "fraud": True,
            }
            env.publish_event(
                card,
                payload,
                task="large_payment",
                instance=next(instances["large_payment"]),
            )
    ```

    ```bash
    python stolen_card_makes_three_large_payments_low_level.py
    ```

### Bets and Payouts

A bet is placed with a stake and odds, and is settled one to two minutes later, so the last bets are still open when the run ends. 45 percent win and are paid the stake times the odds. The rest are paid nothing.

A bet that loses and a bet that wins:

<!-- records: gallery-bets_are_settled_and_winners_paid -->
```text
{"stream_type":"event","sim_ts":5.905507390799418,"timestamp":"...","key":"bets-1","task":"place_bet","instance":0,"value":{"bet_id":1,"stake":10,"odds":3.83}}
{"stream_type":"event","sim_ts":12.491926619839258,"timestamp":"...","key":"bets-3","task":"place_bet","instance":2,"value":{"bet_id":3,"stake":5,"odds":1.5}}
{"stream_type":"event","sim_ts":105.63038451861948,"timestamp":"...","key":"bets-1","task":"settle_bet","instance":0,"value":{"bet_id":1,"result":"lost","payout":0}}
{"stream_type":"event","sim_ts":114.83616594289815,"timestamp":"...","key":"bets-3","task":"settle_bet","instance":2,"value":{"bet_id":3,"result":"won","payout":7.5}}
```

Bet 3 has a stake of 5 at odds of 1.5, so it pays 7.5. The settled record repeats the `bet_id`, which joins it to the bet.

=== "YAML"

    ```yaml title="examples/gallery/bets_are_settled_and_winners_paid.yaml:key"
    settle_bet:
      vars:
        won: {gen: boolean, p: 0.45}
      service_time: {gen: uniform, low: 60, high: 120}
      payload:
        bet_id: {gen: upstream, path: bet_id}
        result: {gen: when, condition: won, then: won, else: lost}
        payout:
          gen: when
          condition: won
          then:
            gen: multiply
            args:
              - {gen: upstream, path: stake}
              - {gen: upstream, path: odds}
            decimals: 2
          else: 0
    ```

    ```bash
    desflow run bets_are_settled_and_winners_paid.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/bets_are_settled_and_winners_paid_builder.py:key"
    settle_payload = Template(
        {
            "bet_id": {"gen": "upstream", "path": "bet_id"},
            "result": {
                "gen": "when",
                "condition": "won",
                "then": "won",
                "else": "lost",
            },
            "payout": {
                "gen": "when",
                "condition": "won",
                "then": {
                    "gen": "multiply",
                    "args": [
                        {"gen": "upstream", "path": "stake"},
                        {"gen": "upstream", "path": "odds"},
                    ],
                    "decimals": 2,
                },
                "else": 0,
            },
        },
        name="tasks.settle_bet",
    )
    ```

    ```bash
    python bets_are_settled_and_winners_paid_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/bets_are_settled_and_winners_paid_low_level.py:key"
    def bet(key, instance):
        placed = {
            "bet_id": next(bet_ids),
            "stake": weighted(stake, STAKES),
            "odds": round(1.5 + (4 - 1.5) * odds.random(), 2),
        }
        env.publish_event(key, placed, task="place_bet", instance=instance)
        env.publish_event(
            key, {"status": "started"}, task="settle_bet", instance=instance
        )
        yield env.timeout(60 + (120 - 60) * until_settled.random())
        # The blueprint's `won` var is first read when the settled record is made
        won = bool(wins.random() < 0.45)
        payout = round(placed["stake"] * placed["odds"], 2) if won else 0
        env.publish_event(
            key,
            {
                "bet_id": placed["bet_id"],
                "result": "won" if won else "lost",
                "payout": payout,
            },
            task="settle_bet",
            instance=instance,
        )
    ```

    ```bash
    python bets_are_settled_and_winners_paid_low_level.py
    ```

---

## Full Files

??? example "A Stolen Card"

    === "YAML"

        ```yaml title="examples/gallery/stolen_card_makes_three_large_payments.yaml"
        # A stolen card makes three large payments seconds after a normal one.
        #
        # Payments arrive from twenty cards, and 3 percent of them come from a card that has
        # just been stolen. Two seconds later the same card makes three large payments, and
        # every record is keyed by its card.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/stolen_card_makes_three_large_payments.yaml

        simulation:
          sim_id: Bank
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          payments:
            dist: exponential
            rate: 1
            vars:
              card: {gen: integer, bounds: [1, 20]}
            key: {gen: format, template: "card-{card}"}
            spawn: payment

        tasks:
          payment:
            payload:
              card: {gen: expr, expr: process.key}
              amount: {gen: uniform, low: 5, high: 120, decimals: 2}
              stolen: {gen: boolean, p: 0.03}
            next:
              when:
                - {condition: payload.stolen, task: burst}
          burst:
            payload: null
            spawn:
              task: large_payment
              count: 3
              after: 2
              args:
                card: {gen: upstream, path: card}
          large_payment:
            key: {gen: expr, expr: arg.card}
            payload:
              card: {gen: expr, expr: arg.card}
              amount: {gen: uniform, low: 500, high: 2000, decimals: 2}
              fraud: true

        run: {until: 600}
        ```

    === "Builder"

        ```python title="examples/gallery/stolen_card_makes_three_large_payments_builder.py"
        """A stolen card makes three large payments seconds after a normal one.

        The Builder form of stolen_card_makes_three_large_payments.yaml, with the same records.
        Payments arrive from twenty cards, and 3 percent of them come from a card that has just
        been stolen. Two seconds later the same card makes three large payments.

        Needs: nothing
        Run it with: python examples/gallery/stolen_card_makes_three_large_payments_builder.py
        """

        import logging
        from datetime import datetime

        from desflow import NO_RECORD, ConsoleEgress, Next, Rule, SimulationContext, Spawn
        from desflow.values import Template, generator

        UNTIL = 600


        def build() -> SimulationContext:
            """Builds the model."""
            app = (
                SimulationContext(
                    sim_id="Bank",
                    factor=0,
                    random_seed=42,
                    logical_start_time=datetime(2026, 1, 1),
                )
                .add_egress(ConsoleEgress())
                .add_arrival(
                    "payments",
                    "exponential",
                    rate=1,
                    vars={"card": generator({"gen": "integer", "bounds": [1, 20]})},
                    key=generator({"gen": "format", "template": "card-{card}"}),
                    spawn="payment",
                )
            )

            payment_payload = Template(
                {
                    "card": {"gen": "expr", "expr": "process.key"},
                    "amount": {"gen": "uniform", "low": 5, "high": 120, "decimals": 2},
                    "stolen": {"gen": "boolean", "p": 0.03},
                },
                name="tasks.payment",
            )
            large_payment_payload = Template(
                {
                    "card": {"gen": "expr", "expr": "arg.card"},
                    "amount": {"gen": "uniform", "low": 500, "high": 2000, "decimals": 2},
                    "fraud": True,
                },
                name="tasks.large_payment",
            )

            @app.task(
                name="payment",
                next=Next(when=[Rule(condition="payload.stolen", task="burst")]),
            )
            def payment(task_id):
                return payment_payload

            @app.task(
                name="burst",
                spawn=Spawn(
                    task="large_payment",
                    count=3,
                    after=2,
                    args={"card": generator({"gen": "upstream", "path": "card"})},
                ),
            )
            def burst(task_id):
                return NO_RECORD

            @app.task(name="large_payment", key=generator({"gen": "expr", "expr": "arg.card"}))
            def large_payment(task_id):
                return large_payment_payload


            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/stolen_card_makes_three_large_payments_low_level.py"
        """A stolen card makes three large payments seconds after a normal one.

        The Low-level form of stolen_card_makes_three_large_payments.yaml, with the same
        records, built on `DynamicRealtimeEnvironment`. Payments arrive from twenty cards, and 3
        percent of them come from a card that has just been stolen. Two seconds later the same
        card makes three large payments.

        Needs: nothing
        Run it with: python examples/gallery/stolen_card_makes_three_large_payments_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        SEED = 42
        UNTIL = 600


        def build(env):
            """Starts the payment source on `env`."""
            sampler = Sampler(seed=SEED)
            gap = DistributionConfig(dist="exponential", rate=1)
            gap.stream = "arrival.payments"
            pick_card = sampler.generator("arrivals.payments.vars.card")
            amount = sampler.generator("tasks.payment.payload.amount")
            stolen = sampler.generator("tasks.payment.payload.stolen")
            large_amount = sampler.generator("tasks.large_payment.payload.amount")
            instances = {"payment": itertools.count(), "large_payment": itertools.count()}

            def stolen_card(card):
                """Three large payments on the card, two seconds after the normal one."""
                yield env.timeout(2)
                for _ in range(3):
                    payload = {
                        "card": card,
                        "amount": round(500 + (2000 - 500) * large_amount.random(), 2),
                        "fraud": True,
                    }
                    env.publish_event(
                        card,
                        payload,
                        task="large_payment",
                        instance=next(instances["large_payment"]),
                    )


            def payments():
                for _ in itertools.count():
                    yield env.timeout(sampler.sample(gap))
                    card = f"card-{int(pick_card.integers(1, 21))}"
                    payload = {
                        "card": card,
                        "amount": round(5 + (120 - 5) * amount.random(), 2),
                        "stolen": bool(stolen.random() < 0.03),
                    }
                    env.publish_event(
                        card, payload, task="payment", instance=next(instances["payment"])
                    )
                    if payload["stolen"]:
                        env.process(stolen_card(card))

            env.process(payments())


        def run():
            """Runs the model for 600 simulation seconds."""
            env = DynamicRealtimeEnvironment(factor=0, logical_start_time=datetime(2026, 1, 1))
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

??? example "Bets and Payouts"

    === "YAML"

        ```yaml title="examples/gallery/bets_are_settled_and_winners_paid.yaml"
        # Each bet is settled after the match, and a winner is paid the stake times the odds.
        #
        # A bet is placed with a stake and odds. One to two minutes later it is settled: 45
        # percent win and are paid the stake times the odds, the rest lose and are paid
        # nothing, and the settled record repeats the bet id.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/bets_are_settled_and_winners_paid.yaml

        simulation:
          sim_id: Book
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          bets: {dist: exponential, rate: 0.2, spawn: place_bet}

        tasks:
          place_bet:
            payload:
              bet_id: {gen: sequence, start: 1}
              stake:
                gen: weighted
                options: {5: 50, 10: 30, 50: 15, 100: 5}
              odds: {gen: uniform, low: 1.5, high: 4, decimals: 2}
            next: settle_bet
          settle_bet:
            vars:
              won: {gen: boolean, p: 0.45}
            service_time: {gen: uniform, low: 60, high: 120}
            payload:
              bet_id: {gen: upstream, path: bet_id}
              result: {gen: when, condition: won, then: won, else: lost}
              payout:
                gen: when
                condition: won
                then:
                  gen: multiply
                  args:
                    - {gen: upstream, path: stake}
                    - {gen: upstream, path: odds}
                  decimals: 2
                else: 0

        run: {until: 20 min}
        ```

    === "Builder"

        ```python title="examples/gallery/bets_are_settled_and_winners_paid_builder.py"
        """Each bet is settled after the match, and a winner is paid the stake times the odds.

        The Builder form of bets_are_settled_and_winners_paid.yaml, with the same records. A bet
        is placed with a stake and odds. One to two minutes later it is settled: 45 percent win
        and are paid the stake times the odds, and the rest lose and are paid nothing.

        Needs: nothing
        Run it with: python examples/gallery/bets_are_settled_and_winners_paid_builder.py
        """

        import logging
        from datetime import datetime

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template, generator

        UNTIL = 1200


        def build() -> SimulationContext:
            """Builds the model."""
            app = (
                SimulationContext(
                    sim_id="Book",
                    factor=0,
                    random_seed=42,
                    logical_start_time=datetime(2026, 1, 1),
                )
                .add_egress(ConsoleEgress())
                .add_arrival("bets", "exponential", rate=0.2, spawn="place_bet")
            )

            place_payload = Template(
                {
                    "bet_id": {"gen": "sequence", "start": 1},
                    "stake": {
                        "gen": "weighted",
                        "options": {5: 50, 10: 30, 50: 15, 100: 5},
                    },
                    "odds": {"gen": "uniform", "low": 1.5, "high": 4, "decimals": 2},
                },
                name="tasks.place_bet",
            )
            settle_payload = Template(
                {
                    "bet_id": {"gen": "upstream", "path": "bet_id"},
                    "result": {
                        "gen": "when",
                        "condition": "won",
                        "then": "won",
                        "else": "lost",
                    },
                    "payout": {
                        "gen": "when",
                        "condition": "won",
                        "then": {
                            "gen": "multiply",
                            "args": [
                                {"gen": "upstream", "path": "stake"},
                                {"gen": "upstream", "path": "odds"},
                            ],
                            "decimals": 2,
                        },
                        "else": 0,
                    },
                },
                name="tasks.settle_bet",
            )

            @app.task(name="place_bet", next="settle_bet")
            def place_bet(task_id):
                return place_payload

            @app.task(
                name="settle_bet",
                vars={"won": generator({"gen": "boolean", "p": 0.45})},
                service_time=generator({"gen": "uniform", "low": 60, "high": 120}),
            )
            def settle_bet(task_id):
                return settle_payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/bets_are_settled_and_winners_paid_low_level.py"
        """Each bet is settled after the match, and a winner is paid the stake times the odds.

        The Low-level form of bets_are_settled_and_winners_paid.yaml, with the same records,
        built on `DynamicRealtimeEnvironment`. A bet is placed with a stake and odds. One to two
        minutes later it is settled: 45 percent win and are paid the stake times the odds, and
        the rest lose and are paid nothing.

        Needs: nothing
        Run it with: python examples/gallery/bets_are_settled_and_winners_paid_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        SEED = 42
        UNTIL = 1200
        STAKES = {5: 50, 10: 30, 50: 15, 100: 5}


        def weighted(rng, options):
            """One key of `options`, chosen by its weight, as the `weighted` generator does."""
            point = rng.random() * sum(options.values())
            running = 0.0
            for value, weight in options.items():
                running += weight
                if point < running:
                    return value
            return value


        def build(env):
            """Starts the bet source on `env`."""
            sampler = Sampler(seed=SEED)
            stake = sampler.generator("tasks.place_bet.payload.stake")
            odds = sampler.generator("tasks.place_bet.payload.odds")
            wins = sampler.generator("tasks.settle_bet.vars.won")
            until_settled = sampler.generator("tasks.settle_bet.service_time")
            gap = DistributionConfig(dist="exponential", rate=0.2)
            gap.stream = "arrival.bets"
            bet_ids = itertools.count(1)

            def bet(key, instance):
                placed = {
                    "bet_id": next(bet_ids),
                    "stake": weighted(stake, STAKES),
                    "odds": round(1.5 + (4 - 1.5) * odds.random(), 2),
                }
                env.publish_event(key, placed, task="place_bet", instance=instance)
                env.publish_event(
                    key, {"status": "started"}, task="settle_bet", instance=instance
                )
                yield env.timeout(60 + (120 - 60) * until_settled.random())
                # The blueprint's `won` var is first read when the settled record is made
                won = bool(wins.random() < 0.45)
                payout = round(placed["stake"] * placed["odds"], 2) if won else 0
                env.publish_event(
                    key,
                    {
                        "bet_id": placed["bet_id"],
                        "result": "won" if won else "lost",
                        "payout": payout,
                    },
                    task="settle_bet",
                    instance=instance,
                )


            def bets():
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(bet(f"bets-{number}", number - 1))

            env.process(bets())


        def run():
            """Runs the model for 20 simulation minutes."""
            env = DynamicRealtimeEnvironment(factor=0, logical_start_time=datetime(2026, 1, 1))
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
