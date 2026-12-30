# Shops and Customers

Data about what customers do: orders, rentals, bids, carts and sign-ups. In every set the ids agree, so an order never names a customer who does not exist.

---

## Before You Start

[Install desflow](../../get-started/installation.md). Each entry shows the lines of its model that matter most, and the command that runs it. Copy the whole file from [Full Files](#full-files) and save it under the name in its title. `--stdout` prints the records, so the YAML form needs no service. A Python file that writes to Kafka or PostgreSQL needs them running.

Each block of records shows only the ones that make the point, with their `timestamp` shortened to `...`.

---

## Entries

### Orders with the Customer's Tier

Customers sign up with a tier. Each order looks up one sign-up record, so its customer id and its tier agree. An order placed before any customer has signed up is dropped.

The first sign-up and the orders after it:

<!-- records: gallery-orders_carry_the_customers_tier -->
```text
{"stream_type":"event","sim_ts":42.95160161372071,"timestamp":"...","key":"signups-1","task":"sign_up","instance":0,"value":{"customer_id":0,"tier":"plus"}}
{"stream_type":"event","sim_ts":44.816407163479376,"timestamp":"...","key":"orders-33","task":"place_order","instance":32,"value":{"order_id":0,"customer_id":0,"tier":"plus","amount":48.5}}
{"stream_type":"event","sim_ts":45.43549590251013,"timestamp":"...","key":"orders-34","task":"place_order","instance":33,"value":{"order_id":1,"customer_id":0,"tier":"plus","amount":121.18}}
{"stream_type":"event","sim_ts":45.58801673322658,"timestamp":"...","key":"orders-35","task":"place_order","instance":34,"value":{"order_id":2,"customer_id":0,"tier":"plus","amount":192.09}}
{"stream_type":"event","sim_ts":45.75519547391547,"timestamp":"...","key":"orders-36","task":"place_order","instance":35,"value":{"order_id":3,"customer_id":0,"tier":"plus","amount":154.2}}
```

Customer 0 signed up with the tier `plus`, and every order of customer 0 carries `plus`.

=== "YAML"

    ```yaml title="examples/gallery/orders_carry_the_customers_tier.yaml:key"
    place_order:
      vars:
        customer: {gen: lookup, task: sign_up}
      payload:
        order_id: {gen: sequence}
        customer_id: {gen: var, name: customer, path: customer_id}
        tier: {gen: var, name: customer, path: tier}
        amount: {gen: uniform, low: 5, high: 200, decimals: 2}
    ```

    ```bash
    desflow run orders_carry_the_customers_tier.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/orders_carry_the_customers_tier_builder.py:key"
    place_order_payload = Template(
        {
            "order_id": {"gen": "sequence"},
            "customer_id": {"gen": "var", "name": "customer", "path": "customer_id"},
            "tier": {"gen": "var", "name": "customer", "path": "tier"},
            "amount": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2},
        },
        name="tasks.place_order",
        vars={"customer": {"gen": "lookup", "task": "sign_up"}},
    )
    ```

    ```bash
    python orders_carry_the_customers_tier_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/orders_carry_the_customers_tier_low_level.py:key"
    def orders():
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(order_gap))
            # The blueprint drops an order that arrives before the first sign-up, and
            # the dropped order keeps its number
            if not customers:
                continue
            customer = customers[int(pick.integers(len(customers)))]
            payload = {
                "order_id": next(order_ids),
                "customer_id": customer["customer_id"],
                "tier": customer["tier"],
                "amount": round(5 + (200 - 5) * amount.random(), 2),
            }
            env.publish_event(
                f"orders-{number}", payload, task="place_order", instance=number - 1
            )
    ```

    ```bash
    python orders_carry_the_customers_tier_low_level.py
    ```

### A Film Rental Store

A store has 20 films and 15 customers. About one rental starts every 8 minutes, for a week. Each rental is paid for at once and is returned 1 to 7 days later, so some are still out when the run ends. The tables have the shape of the Sakila sample database.

It needs the `fake` extra: `pip install "desflow[fake]"`.

Rental 1 with its film, its customer, its payment and its return:

<!-- records: gallery-film_rental_store -->
```text
{"stream_type":"event","sim_ts":0.0,"timestamp":"...","key":"films-18","task":"film","instance":17,"value":{"film_id":18,"title":"Last Letter","rating":"G","rental_rate":4.99,"length":169}}
{"stream_type":"event","sim_ts":0.0,"timestamp":"...","key":"customers-3","task":"customer","instance":2,"value":{"customer_id":3,"first_name":"Randall","last_name":"Mejia","active":true}}
{"stream_type":"event","sim_ts":15.04865322163982,"timestamp":"...","key":"rentals-1","task":"rental","instance":0,"value":{"rental_id":1,"rental_date":"2026-01-01T00:00:15.048+00:00","film_id":18,"rental_rate":4.99,"customer_id":3}}
{"stream_type":"event","sim_ts":15.04865322163982,"timestamp":"...","key":"rentals-1","task":"payment","instance":0,"value":{"rental_id":1,"customer_id":3,"amount":4.99,"payment_date":"2026-01-01T00:00:15.048+00:00"}}
{"stream_type":"event","sim_ts":363757.9903900558,"timestamp":"...","key":"rentals-1","task":"return","instance":0,"value":{"rental_id":1,"return_date":"2026-01-05T05:02:37.990+00:00"}}
```

The payment equals the film's `rental_rate`, and the return comes four days after the rental. A return before its rental, or a payment for a film that does not exist, cannot occur.

=== "YAML"

    ```yaml title="examples/gallery/film_rental_store.yaml:key"
    rental:
      vars:
        film: {gen: lookup, task: film}
      payload:
        rental_id: {gen: sequence, start: 1}
        rental_date: {gen: now}
        film_id: {gen: var, name: film, path: film_id}
        rental_rate: {gen: var, name: film, path: rental_rate}
        customer_id: {gen: lookup, task: customer, path: customer_id}
      next: payment
    ```

    ```bash
    desflow run film_rental_store.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/film_rental_store_builder.py:key"
    rental_payload = Template(
        {
            "rental_id": {"gen": "sequence", "start": 1},
            "rental_date": {"gen": "now"},
            "film_id": {"gen": "var", "name": "film", "path": "film_id"},
            "rental_rate": {"gen": "var", "name": "film", "path": "rental_rate"},
            "customer_id": {"gen": "lookup", "task": "customer", "path": "customer_id"},
        },
        name="tasks.rental",
        vars={"film": {"gen": "lookup", "task": "film"}},
    )
    ```

    ```bash
    python film_rental_store_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/film_rental_store_low_level.py:key"
    def rental(number):
        """A rental, its payment at once, and its return after the stay."""
        key = f"rentals-{number}"
        chosen = films[int(film_row.integers(len(films)))]
        rented = {
            "rental_id": number,
            "rental_date": iso(),
            "film_id": chosen["film_id"],
            "rental_rate": chosen["rental_rate"],
            "customer_id": customers[int(customer_row.integers(len(customers)))],
        }
        publish(key, "rental", rented)
        paid = {
            "rental_id": rented["rental_id"],
            "customer_id": rented["customer_id"],
            "amount": rented["rental_rate"],
            "payment_date": iso(),
        }
        publish(key, "payment", paid)
        instance = counts["return"]  # the return waits, so it is queued first
        counts["return"] += 1
        env.publish_event(key, {"status": "queued"}, task="return", instance=instance)
        yield env.timeout(86400 + (604800 - 86400) * stay.random())  # 1 to 7 days
        env.publish_event(key, {"status": "started"}, task="return", instance=instance)
        returned = {"rental_id": rented["rental_id"], "return_date": iso()}
        publish(key, "return", returned, instance)
    ```

    ```bash
    python film_rental_store_low_level.py
    ```

### Auctions and Bids

Three streams describe an auction site: people, auctions and bids. For each new person there are about 3 new auctions and 46 bids, as in the Nexmark benchmark. Ten people and five auctions exist at the start, so the first bid already has something to name. The run lasts 10 minutes.

It needs the `fake` extra: `pip install "desflow[fake]"`.

The first bid, with the bidder, the auction and the seller it leads to:

<!-- records: gallery-auction_streams -->
```text
{"stream_type":"event","sim_ts":0.0,"timestamp":"...","key":"people-1","task":"person","instance":0,"value":{"person_id":1000,"name":"Gabriel Klein","city":"Boise","state":"OR"}}
{"stream_type":"event","sim_ts":0.0,"timestamp":"...","key":"people-10","task":"person","instance":9,"value":{"person_id":1009,"name":"Adam Valdez","city":"Phoenix","state":"WA"}}
{"stream_type":"event","sim_ts":0.0,"timestamp":"...","key":"auctions-2","task":"auction","instance":1,"value":{"auction_id":2,"seller":1009,"category":9,"reserve":450,"expires":"2026-01-01T01:00:00.000+00:00"}}
{"stream_type":"event","sim_ts":0.45775732263098706,"timestamp":"...","key":"bids-1","task":"bid","instance":0,"value":{"auction":2,"bidder":1000,"price":177,"bid_time":"2026-01-01T00:00:00.457+00:00"}}
```

The bid names auction 2 and bidder 1000. Auction 2 names seller 1009. All of them exist, so a join of the three streams loses no row.

=== "YAML"

    ```yaml title="examples/gallery/auction_streams.yaml:key"
    bid:
      payload:
        auction: {gen: lookup, task: auction, path: auction_id}
        bidder: {gen: lookup, task: person, path: person_id}
        price: {gen: integer, bounds: [100, 2000]}
        bid_time: {gen: now}
    ```

    ```bash
    desflow run auction_streams.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/auction_streams_builder.py:key"
    bid_payload = Template(
        {
            "auction": {"gen": "lookup", "task": "auction", "path": "auction_id"},
            "bidder": {"gen": "lookup", "task": "person", "path": "person_id"},
            "price": {"gen": "integer", "bounds": [100, 2000]},
            "bid_time": {"gen": "now"},
        },
        name="tasks.bid",
    )
    ```

    ```bash
    python auction_streams_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/auction_streams_low_level.py:key"
    def bid():
        counts["bid"] += 1
        return {
            "auction": auctions[int(auction.integers(len(auctions)))],
            "bidder": people[int(bidder.integers(len(people)))],
            "price": integer(price, 100, 2000),
            "bid_time": iso(),
        }
    ```

    ```bash
    python auction_streams_low_level.py
    ```

### Carts Paid or Abandoned

A shopper adds an item every 5 to 30 seconds. After each item 60 percent add another, 25 percent pay and 15 percent leave. The payment provider gives the shop two lines, and each payment takes about 25 seconds, so shoppers wait to pay when both are busy.

One shopper who pays and one who leaves:

<!-- records: gallery-shoppers_add_items_then_pay_or_abandon -->
```text
{"stream_type":"event","sim_ts":22.33567323143638,"timestamp":"...","key":"shoppers-5","task":"add_item","instance":4,"value":{"status":"started"}}
{"stream_type":"event","sim_ts":28.849785069948013,"timestamp":"...","key":"shoppers-5","task":"add_item","instance":4,"value":{"event_type":"item_added","items":1}}
{"stream_type":"event","sim_ts":28.849785069948013,"timestamp":"...","key":"shoppers-5","task":"pay","instance":0,"value":{"path_id":"Shop.service.checkout","sim_id":"Shop","service":"checkout","status":"queued"}}
{"stream_type":"event","sim_ts":28.849785069948013,"timestamp":"...","key":"shoppers-5","task":"pay","instance":0,"value":{"path_id":"Shop.service.checkout","sim_id":"Shop","service":"checkout","status":"started"}}
{"stream_type":"event","sim_ts":49.951733446607605,"timestamp":"...","key":"shoppers-5","task":"pay","instance":0,"value":{"event_type":"paid","items":1}}
{"stream_type":"event","sim_ts":58.10965783818244,"timestamp":"...","key":"shoppers-8","task":"add_item","instance":11,"value":{"status":"started"}}
{"stream_type":"event","sim_ts":69.26918470210278,"timestamp":"...","key":"shoppers-8","task":"add_item","instance":11,"value":{"event_type":"item_added","items":1}}
{"stream_type":"event","sim_ts":69.26918470210278,"timestamp":"...","key":"shoppers-8","task":"abandon","instance":1,"value":{"event_type":"abandoned","items":1}}
```

Both put one item in the cart. `shoppers-5` finds a free line at once and pays 21 seconds later. `shoppers-8` abandons the cart.

=== "YAML"

    ```yaml title="examples/gallery/shoppers_add_items_then_pay_or_abandon.yaml:key"
    add_item:
      service_time: {gen: uniform, low: 5, high: 30}
      set:
        items: {gen: expr, expr: attr.items + 1}
      payload:
        event_type: item_added
        items: {gen: expr, expr: attr.items + 1}
      next:
        weights: {add_item: 60, pay: 25, abandon: 15}
    ```

    ```bash
    desflow run shoppers_add_items_then_pay_or_abandon.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/shoppers_add_items_then_pay_or_abandon_builder.py:key"
    @app.task(
        name="add_item",
        service_time=generator({"gen": "uniform", "low": 5, "high": 30}),
        set={"items": generator({"gen": "expr", "expr": "attr.items + 1"})},
        next=Next(weights={"add_item": 60, "pay": 25, "abandon": 15}),
    )
    def add_item(task_id):
        return item_added_payload
    ```

    ```bash
    python shoppers_add_items_then_pay_or_abandon_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/shoppers_add_items_then_pay_or_abandon_low_level.py:key"
    def shopper(key):
        cart = {"items": 0}
        while True:
            instance = next(instances["add_item"])
            env.publish_event(
                key, {"status": "started"}, task="add_item", instance=instance
            )
            yield env.timeout(5 + (30 - 5) * browse.random())
            env.publish_event(
                key,
                {"event_type": "item_added", "items": cart["items"] + 1},
                task="add_item",
                instance=instance,
            )
            cart["items"] += 1  # the blueprint's `set`, applied after the record
            task = router.choose(None, env=env)
            if task != "add_item":
                break
    ```

    ```bash
    python shoppers_add_items_then_pay_or_abandon_low_level.py
    ```

### A Sign-Up Funnel

Of every 100 visitors, 40 sign up, 20 of those start a trial, and 5 of those pay. A visitor who drops out ends in one `left` task, whose record names the last step they reached.

One visitor's way through the funnel:

<!-- records: gallery-visitors_drop_out_at_each_signup_step -->
```text
{"stream_type":"event","sim_ts":19.44481061129282,"timestamp":"...","key":"visitors-7","task":"visited","instance":6,"value":{"stage":"visited"}}
{"stream_type":"event","sim_ts":33.74635458069393,"timestamp":"...","key":"visitors-7","task":"signed_up","instance":1,"value":{"stage":"signed_up"}}
{"stream_type":"event","sim_ts":60.480379260647425,"timestamp":"...","key":"visitors-7","task":"trial_started","instance":0,"value":{"stage":"trial_started"}}
{"stream_type":"event","sim_ts":60.480379260647425,"timestamp":"...","key":"visitors-7","task":"left","instance":22,"value":{"stage":"left","after":"trial_started"}}
```

`visitors-7` signs up and starts a trial, then leaves without paying. Counting the `after` field of all `left` records gives the loss at each step.

=== "YAML"

    ```yaml title="examples/gallery/visitors_drop_out_at_each_signup_step.yaml:key"
    visited:
      payload: {stage: visited}
      next:
        weights: {signed_up: 40, left: 60}
    signed_up:
      service_time: {gen: uniform, low: 5, high: 30}
      payload: {stage: signed_up}
      next:
        weights: {trial_started: 50, left: 50}
    trial_started:
      service_time: {gen: uniform, low: 10, high: 60}
      payload: {stage: trial_started}
      next:
        weights: {paid: 25, left: 75}
    ```

    ```bash
    desflow run visitors_drop_out_at_each_signup_step.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/visitors_drop_out_at_each_signup_step_builder.py:key"
    @app.task(name="visited", next=Next(weights={"signed_up": 40, "left": 60}))
    def visited(task_id):
        return {"stage": "visited"}

    @app.task(
        name="signed_up",
        service_time=generator({"gen": "uniform", "low": 5, "high": 30}),
        next=Next(weights={"trial_started": 50, "left": 50}),
    )
    def signed_up(task_id):
        return {"stage": "signed_up"}

    @app.task(
        name="trial_started",
        service_time=generator({"gen": "uniform", "low": 10, "high": 60}),
        next=Next(weights={"paid": 25, "left": 75}),
    )
    def trial_started(task_id):
        return {"stage": "trial_started"}
    ```

    ```bash
    python visitors_drop_out_at_each_signup_step_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/visitors_drop_out_at_each_signup_step_low_level.py:key"
    STEPS = [
        ("visited", None, {"signed_up": 40, "left": 60}),
        ("signed_up", (5, 30), {"trial_started": 50, "left": 50}),
        ("trial_started", (10, 60), {"paid": 25, "left": 75}),
    ]
    ```

    ```bash
    python visitors_drop_out_at_each_signup_step_low_level.py
    ```

### Customer Changes with Deletes

Ten customers exist at the start. Then 40 percent of the changes insert a customer, 45 percent update one and 15 percent delete the oldest. Each change is keyed by its customer id. A delete is a **tombstone**: a record with a key and no value, which is how Kafka marks a deleted key.

It needs the `kafka` extra: `pip install "desflow[kafka]"`. To write to the topic `customers-cdc`, start a broker with `odctl up kafka-lite` and leave out `--stdout`. The Python files always write to the broker.

All changes of customers 0 and 18 in the first 15.5 seconds:

<!-- records: gallery-customer_deletes_become_kafka_tombstones -->
```text
{"stream_type":"event","sim_ts":0.0,"timestamp":"...","key":"0","task":"insert_customer","instance":0,"value":{"op":"insert","customer_id":0,"plan":"free"}}
{"stream_type":"event","sim_ts":1.0675777429387516,"timestamp":"...","key":"0","task":"delete_customer","instance":0,"value":null}
{"stream_type":"event","sim_ts":12.951659568780794,"timestamp":"...","key":"18","task":"insert_customer","instance":18,"value":{"op":"insert","customer_id":18,"plan":"free"}}
{"stream_type":"event","sim_ts":15.434064259558756,"timestamp":"...","key":"18","task":"update_customer","instance":0,"value":{"op":"update","customer_id":18,"plan":"pro"}}
```

Customer 0 is inserted and then deleted, so its last `value` is `null`. Customer 18 is inserted with the plan `free` and moves to `pro`.

=== "YAML"

    ```yaml title="examples/gallery/customer_deletes_become_kafka_tombstones.yaml:key"
    # An update changes the newest customer, so no record names a customer that is gone
    update_customer:
      key_field: customer_id
      payload:
        op: update
        customer_id:
          gen: lookup
          task: insert_customer
          path: customer_id
          strategy: last
        plan:
          gen: weighted
          options: {free: 40, pro: 60}
    delete_customer:
      key: {gen: sequence}
      payload: {gen: literal, value: null}
    ```

    ```bash
    desflow run customer_deletes_become_kafka_tombstones.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/customer_deletes_become_kafka_tombstones_builder.py:key"
    @app.task(name="insert_customer", key_field="customer_id", history=1_000_000)
    def insert_customer(task_id):
        return insert_payload

    @app.task(name="update_customer", key_field="customer_id")
    def update_customer(task_id):
        return update_payload

    @app.task(name="delete_customer", key=generator({"gen": "sequence"}))
    def delete_customer(task_id):
        return delete_payload
    ```

    ```bash
    python customer_deletes_become_kafka_tombstones_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/customer_deletes_become_kafka_tombstones_low_level.py:key"
    def delete_customer():
        # A value of None is a tombstone for a Kafka sink with the envelope off
        env.publish_event(
            str(next(deleted)),
            None,
            task="delete_customer",
            instance=next(instances["delete_customer"]),
        )
    ```

    ```bash
    python customer_deletes_become_kafka_tombstones_low_level.py
    ```

### Retail Records to Three Sinks

A shop has 20 customers and 10 products and takes about one order every two seconds. Each order names a customer and a product and is followed by its invoice. Customers and products go to PostgreSQL tables, orders to a Kafka topic and invoices to a Parquet file. The `when` expression of each sink picks its records.

It needs four extras: `pip install "desflow[kafka,postgres,parquet,fake]"`. To write to the real sinks, start them with `odctl up kafka-lite` and `odctl up postgres`, and leave out `--stdout`. The Python files always write to the sinks. `KAFKA_BOOTSTRAP_SERVERS` changes the broker address and `DEST_PATH` the folder of the Parquet file, which is `data` by default.

Order 1 with the customer, the product and the invoice that belong to it:

<!-- records: gallery-retail_records_to_three_sinks -->
```text
{"stream_type":"event","sim_ts":0.0,"timestamp":"...","key":"customers-19","task":"customer","instance":18,"value":{"customer_id":19,"name":"Theresa Jackson","country":"US"}}
{"stream_type":"event","sim_ts":0.0,"timestamp":"...","key":"products-3","task":"product","instance":2,"value":{"product_id":3,"title":"Backpack","price":118.47}}
{"stream_type":"event","sim_ts":0.6283113312939436,"timestamp":"...","key":"orders-1","task":"order","instance":0,"value":{"order_id":1,"customer_id":19,"product_id":3,"quantity":3,"total":355.41}}
{"stream_type":"event","sim_ts":0.6283113312939436,"timestamp":"...","key":"orders-1","task":"invoice","instance":0,"value":{"order_id":1,"amount":355.41}}
```

The order names customer 19 and product 3, which both exist. Its total is 3 times the price of product 3, and the invoice repeats it.

=== "YAML"

    ```yaml title="examples/gallery/retail_records_to_three_sinks.yaml:key"
    order:
      vars:
        product: {gen: lookup, task: product}
        price: {gen: var, name: product, path: price}
        quantity: {gen: integer, bounds: [1, 5]}
      payload:
        order_id: {gen: sequence, start: 1}
        customer_id: {gen: lookup, task: customer, path: customer_id}
        product_id: {gen: var, name: product, path: product_id}
        quantity: {gen: var, name: quantity}
        total: {gen: expr, expr: "round(price * quantity, 2)"}
      next: invoice

    invoice:
      payload:
        order_id: {gen: upstream, path: order_id}
        amount: {gen: upstream, path: total}
    ```

    ```bash
    desflow run retail_records_to_three_sinks.yaml --stdout
    ```

=== "Builder"

    ```python title="examples/gallery/retail_records_to_three_sinks_builder.py:key"
    order_payload = Template(
        {
            "order_id": {"gen": "sequence", "start": 1},
            "customer_id": {"gen": "lookup", "task": "customer", "path": "customer_id"},
            "product_id": {"gen": "var", "name": "product", "path": "product_id"},
            "quantity": {"gen": "var", "name": "quantity"},
            "total": {"gen": "expr", "expr": "round(price * quantity, 2)"},
        },
        name="tasks.order",
        vars={
            "product": {"gen": "lookup", "task": "product"},
            "price": {"gen": "var", "name": "product", "path": "price"},
            "quantity": {"gen": "integer", "bounds": [1, 5]},
        },
    )
    invoice_payload = Template(
        {
            "order_id": {"gen": "upstream", "path": "order_id"},
            "amount": {"gen": "upstream", "path": "total"},
        },
        name="tasks.invoice",
    )
    ```

    ```bash
    python retail_records_to_three_sinks_builder.py
    ```

=== "Low-level"

    ```python title="examples/gallery/retail_records_to_three_sinks_low_level.py:key"
    def order(number):
        """An order, and the invoice for it at once."""
        key = f"orders-{number}"
        chosen = products[int(product_row.integers(len(products)))]
        count = int(quantity.integers(1, 6))
        taken = {
            "order_id": number,
            "customer_id": customers[int(customer_row.integers(len(customers)))],
            "product_id": chosen["product_id"],
            "quantity": count,
            "total": round(chosen["price"] * count, 2),
        }
        publish(key, "order", taken)
        publish(key, "invoice", {"order_id": number, "amount": taken["total"]})
    ```

    ```bash
    python retail_records_to_three_sinks_low_level.py
    ```

---

## Full Files

??? example "Retail Records to Three Sinks"

    === "YAML"

        ```yaml title="examples/gallery/retail_records_to_three_sinks.yaml"
        # Retail records go to PostgreSQL, Kafka and Parquet.
        #
        # A shop has 20 customers and 10 products at the start and takes about one order every
        # two seconds. Each order picks a customer and a product at random and is followed by
        # its invoice. The reference data goes to PostgreSQL tables, the orders to a Kafka
        # topic and the invoices to a Parquet file, each sink taking the records of its own
        # tasks (the `when` expression of the entry).
        #
        # Needs: a broker and a database, with odctl up kafka-lite and odctl up postgres, and
        # the kafka, postgres, parquet and fake extras. KAFKA_BOOTSTRAP_SERVERS sets the broker
        # address, and DEST_PATH the folder of the Parquet file (data by default).
        # Run it with: desflow run examples/gallery/retail_records_to_three_sinks.yaml

        simulation:
          sim_id: Retail
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - type: Postgres
            when: {expr: "record.task == 'customer'"}
            config:
              connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
              tables:
                customers:
                  columns: {customer_id: INT, name: TEXT, country: TEXT}
                  primary_key: customer_id
          - type: Postgres
            when: {expr: "record.task == 'product'"}
            config:
              connection_dsn: postgresql://user:password@127.0.0.1:5432/odctl
              tables:
                products:
                  columns: {product_id: INT, title: TEXT, price: REAL}
                  primary_key: product_id
          - type: Kafka
            when: {expr: "record.task == 'order'"}
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
              event_topic: retail-orders
          - type: Parquet
            when: {expr: "record.task == 'invoice'"}
            config: {default_path: "${DEST_PATH:-data}/invoices.parquet"}

        arrivals:
          customers: {initial: 20, spawn: customer}
          products: {initial: 10, spawn: product}
          orders: {dist: exponential, rate: 0.5, spawn: order}

        tasks:
          customer:
            payload:
              customer_id: {gen: sequence, start: 1}
              name: {gen: fake, method: name}
              country:
                gen: weighted
                options: {AU: 5, US: 3, GB: 2}

          product:
            payload:
              product_id: {gen: sequence, start: 1}
              title:
                gen: one_of
                choices: [Desk lamp, Notebook, Water bottle, Backpack, Headphones, Keyboard]
              price: {gen: uniform, low: 2, high: 200, decimals: 2}

          order:
            vars:
              product: {gen: lookup, task: product}
              price: {gen: var, name: product, path: price}
              quantity: {gen: integer, bounds: [1, 5]}
            payload:
              order_id: {gen: sequence, start: 1}
              customer_id: {gen: lookup, task: customer, path: customer_id}
              product_id: {gen: var, name: product, path: product_id}
              quantity: {gen: var, name: quantity}
              total: {gen: expr, expr: "round(price * quantity, 2)"}
            next: invoice

          invoice:
            payload:
              order_id: {gen: upstream, path: order_id}
              amount: {gen: upstream, path: total}

        run: {until: 10 min}
        ```

    === "Builder"

        ```python title="examples/gallery/retail_records_to_three_sinks_builder.py"
        """Retail records go to PostgreSQL, Kafka and Parquet, builder API.

        The builder version of `retail_records_to_three_sinks.yaml`: 20 customers and 10
        products at the start, an order about every two seconds and an invoice for each order.
        The customers and products go to PostgreSQL tables, the orders to a Kafka topic and the
        invoices to a Parquet file.

        Needs: a broker and a database, with odctl up kafka-lite and odctl up postgres, and the
        kafka, postgres, parquet and fake extras. KAFKA_BOOTSTRAP_SERVERS sets the broker
        address, and DEST_PATH the folder of the Parquet file (data by default).
        Run it with: python examples/gallery/retail_records_to_three_sinks_builder.py
        """

        import logging
        import os
        from datetime import datetime, timezone

        from desflow import (
            KafkaEgress,
            ParquetStorageEgress,
            PostgresEgress,
            SimulationContext,
        )
        from desflow.values import Template

        UNTIL = 600
        DSN = "postgresql://user:password@127.0.0.1:5432/odctl"


        def build() -> SimulationContext:
            """Builds the shop, with a sink for each kind of record."""
            app = SimulationContext(
                sim_id="Retail",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(
                PostgresEgress(
                    DSN,
                    tables={
                        "customers": {
                            "columns": {
                                "customer_id": "INT",
                                "name": "TEXT",
                                "country": "TEXT",
                            },
                            "primary_key": "customer_id",
                        }
                    },
                ),
                when=lambda record: record.get("task") == "customer",
            )
            app.add_egress(
                PostgresEgress(
                    DSN,
                    tables={
                        "products": {
                            "columns": {"product_id": "INT", "title": "TEXT", "price": "REAL"},
                            "primary_key": "product_id",
                        }
                    },
                ),
                when=lambda record: record.get("task") == "product",
            )
            app.add_egress(
                KafkaEgress(
                    bootstrap_servers=os.environ.get(
                        "KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"
                    ),
                    event_topic="retail-orders",
                ),
                when=lambda record: record.get("task") == "order",
            )
            app.add_egress(
                ParquetStorageEgress(
                    default_path=f"{os.environ.get('DEST_PATH', 'data')}/invoices.parquet"
                ),
                when=lambda record: record.get("task") == "invoice",
            )
            app.add_initial_arrival("customers", 20, spawn="customer")
            app.add_initial_arrival("products", 10, spawn="product")
            app.add_arrival("orders", "exponential", rate=0.5, spawn="order")
            customer_payload = Template(
                {
                    "customer_id": {"gen": "sequence", "start": 1},
                    "name": {"gen": "fake", "method": "name"},
                    "country": {"gen": "weighted", "options": {"AU": 5, "US": 3, "GB": 2}},
                },
                name="tasks.customer",
            )
            product_payload = Template(
                {
                    "product_id": {"gen": "sequence", "start": 1},
                    "title": {
                        "gen": "one_of",
                        "choices": [
                            "Desk lamp",
                            "Notebook",
                            "Water bottle",
                            "Backpack",
                            "Headphones",
                            "Keyboard",
                        ],
                    },
                    "price": {"gen": "uniform", "low": 2, "high": 200, "decimals": 2},
                },
                name="tasks.product",
            )
            order_payload = Template(
                {
                    "order_id": {"gen": "sequence", "start": 1},
                    "customer_id": {"gen": "lookup", "task": "customer", "path": "customer_id"},
                    "product_id": {"gen": "var", "name": "product", "path": "product_id"},
                    "quantity": {"gen": "var", "name": "quantity"},
                    "total": {"gen": "expr", "expr": "round(price * quantity, 2)"},
                },
                name="tasks.order",
                vars={
                    "product": {"gen": "lookup", "task": "product"},
                    "price": {"gen": "var", "name": "product", "path": "price"},
                    "quantity": {"gen": "integer", "bounds": [1, 5]},
                },
            )
            invoice_payload = Template(
                {
                    "order_id": {"gen": "upstream", "path": "order_id"},
                    "amount": {"gen": "upstream", "path": "total"},
                },
                name="tasks.invoice",
            )

            @app.task(name="customer", history=1_000_000)
            def customer(task_id):
                """Gives one customer."""
                return customer_payload

            @app.task(name="product", history=1_000_000)
            def product(task_id):
                """Gives one product."""
                return product_payload

            @app.task(name="order", next="invoice")
            def order(task_id):
                """Takes one order."""
                return order_payload

            @app.task(name="invoice")
            def invoice(task_id):
                """Bills the order."""
                return invoice_payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/retail_records_to_three_sinks_low_level.py"
        """Retail records go to PostgreSQL, Kafka and Parquet, low-level API.

        The low-level version of `retail_records_to_three_sinks.yaml`: plain SimPy on a
        `DynamicRealtimeEnvironment`, which publishes each record with `publish_event`. Each
        draw is made with `Sampler.generator(<name>)`, from the random sequence the blueprint's
        generator at that place uses, so the draws are the blueprint's. A name is drawn with a
        Faker that is seeded from that sequence.

        Needs: a broker and a database, with odctl up kafka-lite and odctl up postgres, and the
        kafka, postgres, parquet and fake extras. KAFKA_BOOTSTRAP_SERVERS sets the broker
        address, and DEST_PATH the folder of the Parquet file (data by default).
        Run it with: python examples/gallery/retail_records_to_three_sinks_low_level.py
        """

        import itertools
        import logging
        import os
        from datetime import datetime, timezone

        from faker import Faker

        from desflow import (
            DistributionConfig,
            DynamicRealtimeEnvironment,
            KafkaEgress,
            ParquetStorageEgress,
            PostgresEgress,
            Sampler,
        )

        UNTIL = 600
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT = {"logical_start_time": START, "timezone": "UTC"}
        DSN = "postgresql://user:password@127.0.0.1:5432/odctl"
        COUNTRIES = {"AU": 5, "US": 3, "GB": 2}
        TITLES = ["Desk lamp", "Notebook", "Water bottle", "Backpack", "Headphones", "Keyboard"]


        def weighted(rng, options):
            """One key of `options`, chosen by its weight, as the `weighted` generator does."""
            point = rng.random() * sum(options.values())
            running = 0.0
            for value, weight in options.items():
                running += weight
                if point < running:
                    return value
            return value


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrivals on `env`."""
            sampler = Sampler(seed=42)
            faker = Faker("en_US")
            faker.seed_instance(
                int(sampler.generator("tasks.customer.payload.name#fake").integers(2**32))
            )
            country = sampler.generator("tasks.customer.payload.country")
            title = sampler.generator("tasks.product.payload.title")
            price = sampler.generator("tasks.product.payload.price")
            product_row = sampler.generator("tasks.order.vars.product")
            quantity = sampler.generator("tasks.order.vars.quantity")
            customer_row = sampler.generator("tasks.order.payload.customer_id")
            customers: list = []  # the ids of the customers so far, oldest first
            products: list = []  # the products so far, oldest first
            counts = {"customer": 0, "product": 0, "order": 0, "invoice": 0}

            def publish(key, task, payload):
                """Publishes a finished payload as the next instance of its task."""
                env.publish_event(key, payload, task=task, instance=counts[task])
                counts[task] += 1

            def customer():
                row = {
                    "customer_id": len(customers) + 1,
                    "name": faker.name(),
                    "country": weighted(country, COUNTRIES),
                }
                customers.append(row["customer_id"])
                return row

            def product():
                row = {
                    "product_id": len(products) + 1,
                    "title": TITLES[int(title.integers(len(TITLES)))],
                    "price": round(2 + (200 - 2) * price.random(), 2),
                }
                products.append(row)
                return row

            def order(number):
                """An order, and the invoice for it at once."""
                key = f"orders-{number}"
                chosen = products[int(product_row.integers(len(products)))]
                count = int(quantity.integers(1, 6))
                taken = {
                    "order_id": number,
                    "customer_id": customers[int(customer_row.integers(len(customers)))],
                    "product_id": chosen["product_id"],
                    "quantity": count,
                    "total": round(chosen["price"] * count, 2),
                }
                publish(key, "order", taken)
                publish(key, "invoice", {"order_id": number, "amount": taken["total"]})


            gap = DistributionConfig(dist="exponential", rate=0.5)
            gap.stream = "arrival.orders"

            def source():
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    order(number)

            def start(name, task, make, number):
                yield env.timeout(0)
                publish(f"{name}-{number}", task, make())

            env.process(source())
            for number in range(1, 21):
                env.process(start("customers", "customer", customer, number))
            for number in range(1, 11):
                env.process(start("products", "product", product, number))


        def run() -> None:
            """Runs the model unpaced, with a sink for each kind of record."""
            env = DynamicRealtimeEnvironment(factor=0, **ENVIRONMENT)
            bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
            sinks = [
                (
                    PostgresEgress(
                        DSN,
                        tables={
                            "customers": {
                                "columns": {
                                    "customer_id": "INT",
                                    "name": "TEXT",
                                    "country": "TEXT",
                                },
                                "primary_key": "customer_id",
                            }
                        },
                    ),
                    "customer",
                ),
                (
                    PostgresEgress(
                        DSN,
                        tables={
                            "products": {
                                "columns": {
                                    "product_id": "INT",
                                    "title": "TEXT",
                                    "price": "REAL",
                                },
                                "primary_key": "product_id",
                            }
                        },
                    ),
                    "product",
                ),
                (
                    KafkaEgress(bootstrap_servers=bootstrap, event_topic="retail-orders"),
                    "order",
                ),
                (
                    ParquetStorageEgress(
                        default_path=f"{os.environ.get('DEST_PATH', 'data')}/invoices.parquet"
                    ),
                    "invoice",
                ),
            ]
            env.setup_egress(
                [sink for sink, _ in sinks],
                predicates=[
                    lambda record, task=task: record.get("task") == task for _, task in sinks
                ],
            )
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            run()
        ```

??? example "A Film Rental Store"

    === "YAML"

        ```yaml title="examples/gallery/film_rental_store.yaml"
        # A film rental store: films, customers, rentals, payments and returns.
        #
        # The tables have the shape of the Sakila sample database. A store has 20 films and 15
        # customers at the start. About one rental starts every 8 minutes, for a week. A rental
        # names a film and a customer that exist, is paid for at once at the film's rental rate,
        # and is returned 1 to 7 days later.
        #
        # Needs: the fake extra.
        # Run it with: desflow run examples/gallery/film_rental_store.yaml

        simulation:
          sim_id: Store
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          films: {initial: 20, spawn: film}
          customers: {initial: 15, spawn: customer}
          rentals: {dist: exponential, rate: 0.002, spawn: rental}

        tasks:
          film:
            payload:
              film_id: {gen: sequence, start: 1}
              title:
                gen: format
                template: "{adjective} {noun}"
                names:
                  adjective: {gen: one_of, choices: [Silent, Broken, Golden, Hidden, Last]}
                  noun: {gen: one_of, choices: [River, Garden, Highway, Letter, Harbour]}
              rating:
                gen: weighted
                options: {G: 2, PG: 3, PG-13: 3, R: 3, NC-17: 1}
              rental_rate: {gen: one_of, choices: [0.99, 2.99, 4.99]}
              length: {gen: integer, bounds: [60, 180]}

          customer:
            payload:
              customer_id: {gen: sequence, start: 1}
              first_name: {gen: fake, method: first_name}
              last_name: {gen: fake, method: last_name}
              active: {gen: boolean, p: 0.9}

          rental:
            vars:
              film: {gen: lookup, task: film}
            payload:
              rental_id: {gen: sequence, start: 1}
              rental_date: {gen: now}
              film_id: {gen: var, name: film, path: film_id}
              rental_rate: {gen: var, name: film, path: rental_rate}
              customer_id: {gen: lookup, task: customer, path: customer_id}
            next: payment

          payment:
            payload:
              rental_id: {gen: upstream, path: rental_id}
              customer_id: {gen: upstream, path: customer_id}
              amount: {gen: upstream, path: rental_rate}
              payment_date: {gen: now}
            next: return

          return:
            # 1 to 7 days, in seconds
            wait:
              timeout: {gen: uniform, low: 86400, high: 604800}
            payload:
              rental_id: {gen: upstream, path: rental_id}
              return_date: {gen: now}

        run: {until: 7 days}
        ```

    === "Builder"

        ```python title="examples/gallery/film_rental_store_builder.py"
        """A film rental store: films, customers, rentals, payments and returns, builder API.

        The builder version of `film_rental_store.yaml`: 20 films and 15 customers at the start,
        a rental about every 8 minutes for a week, paid at once and returned 1 to 7 days later.

        Needs: the fake extra.
        Run it with: python examples/gallery/film_rental_store_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext, Wait
        from desflow.values import Template, generator

        UNTIL = 7 * 86400


        def build() -> SimulationContext:
            """Builds the store."""
            app = SimulationContext(
                sim_id="Store",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.add_initial_arrival("films", 20, spawn="film")
            app.add_initial_arrival("customers", 15, spawn="customer")
            app.add_arrival("rentals", "exponential", rate=0.002, spawn="rental")
            film_payload = Template(
                {
                    "film_id": {"gen": "sequence", "start": 1},
                    "title": {
                        "gen": "format",
                        "template": "{adjective} {noun}",
                        "names": {
                            "adjective": {
                                "gen": "one_of",
                                "choices": ["Silent", "Broken", "Golden", "Hidden", "Last"],
                            },
                            "noun": {
                                "gen": "one_of",
                                "choices": ["River", "Garden", "Highway", "Letter", "Harbour"],
                            },
                        },
                    },
                    "rating": {
                        "gen": "weighted",
                        "options": {"G": 2, "PG": 3, "PG-13": 3, "R": 3, "NC-17": 1},
                    },
                    "rental_rate": {"gen": "one_of", "choices": [0.99, 2.99, 4.99]},
                    "length": {"gen": "integer", "bounds": [60, 180]},
                },
                name="tasks.film",
            )
            customer_payload = Template(
                {
                    "customer_id": {"gen": "sequence", "start": 1},
                    "first_name": {"gen": "fake", "method": "first_name"},
                    "last_name": {"gen": "fake", "method": "last_name"},
                    "active": {"gen": "boolean", "p": 0.9},
                },
                name="tasks.customer",
            )
            rental_payload = Template(
                {
                    "rental_id": {"gen": "sequence", "start": 1},
                    "rental_date": {"gen": "now"},
                    "film_id": {"gen": "var", "name": "film", "path": "film_id"},
                    "rental_rate": {"gen": "var", "name": "film", "path": "rental_rate"},
                    "customer_id": {"gen": "lookup", "task": "customer", "path": "customer_id"},
                },
                name="tasks.rental",
                vars={"film": {"gen": "lookup", "task": "film"}},
            )
            payment_payload = Template(
                {
                    "rental_id": {"gen": "upstream", "path": "rental_id"},
                    "customer_id": {"gen": "upstream", "path": "customer_id"},
                    "amount": {"gen": "upstream", "path": "rental_rate"},
                    "payment_date": {"gen": "now"},
                },
                name="tasks.payment",
            )
            return_payload = Template(
                {
                    "rental_id": {"gen": "upstream", "path": "rental_id"},
                    "return_date": {"gen": "now"},
                },
                name="tasks.return",
            )

            @app.task(name="film", history=1_000_000)
            def film(task_id):
                """Gives one film."""
                return film_payload

            @app.task(name="customer", history=1_000_000)
            def customer(task_id):
                """Gives one customer."""
                return customer_payload

            @app.task(name="rental", next="payment")
            def rental(task_id):
                """Starts a rental of a film by a customer."""
                return rental_payload

            @app.task(name="payment", next="return")
            def payment(task_id):
                """Pays for the rental at its rate."""
                return payment_payload

            # 1 to 7 days, in seconds
            @app.task(
                name="return",
                wait=Wait(timeout=generator({"gen": "uniform", "low": 86400, "high": 604800})),
            )
            def return_(task_id):
                """Returns the film."""
                return return_payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/film_rental_store_low_level.py"
        """A film rental store: films, customers, rentals, payments and returns, low-level API.

        The low-level version of `film_rental_store.yaml`: plain SimPy on a `DynamicRealtimeEnvironment`,
        which publishes each record with `publish_event`. Each draw is made with
        `Sampler.generator(<name>)`, from the random sequence the blueprint's generator at that
        place uses, so the draws are the blueprint's. A name is drawn with a Faker that is
        seeded from that sequence.

        Needs: the fake extra.
        Run it with: python examples/gallery/film_rental_store_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime, timedelta, timezone

        from faker import Faker

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        UNTIL = 7 * 86400
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT = {"logical_start_time": START, "timezone": "UTC"}
        ADJECTIVES = ["Silent", "Broken", "Golden", "Hidden", "Last"]
        NOUNS = ["River", "Garden", "Highway", "Letter", "Harbour"]
        RATINGS = {"G": 2, "PG": 3, "PG-13": 3, "R": 3, "NC-17": 1}
        RATES = [0.99, 2.99, 4.99]


        def weighted(rng, options):
            """One key of `options`, chosen by its weight, as the `weighted` generator does."""
            point = rng.random() * sum(options.values())
            running = 0.0
            for value, weight in options.items():
                running += weight
                if point < running:
                    return value
            return value


        def one_of(rng, choices):
            """One of `choices`, each equally likely, as the `one_of` generator does."""
            return choices[int(rng.integers(len(choices)))]


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrivals on `env`."""
            sampler = Sampler(seed=42)

            def faker_of(place):
                faker = Faker("en_US")
                faker.seed_instance(int(sampler.generator(f"{place}#fake").integers(2**32)))
                return faker

            first_names = faker_of("tasks.customer.payload.first_name")
            last_names = faker_of("tasks.customer.payload.last_name")
            adjective = sampler.generator("tasks.film.payload.title.names.adjective")
            noun = sampler.generator("tasks.film.payload.title.names.noun")
            rating = sampler.generator("tasks.film.payload.rating")
            rate = sampler.generator("tasks.film.payload.rental_rate")
            length = sampler.generator("tasks.film.payload.length")
            active = sampler.generator("tasks.customer.payload.active")
            film_row = sampler.generator("tasks.rental.vars.film")
            customer_row = sampler.generator("tasks.rental.payload.customer_id")
            stay = sampler.generator("tasks.return.wait.timeout")
            films: list = []  # the films so far, oldest first
            customers: list = []  # the ids of the customers so far, oldest first
            counts = {"film": 0, "customer": 0, "rental": 0, "payment": 0, "return": 0}

            def iso():
                """The logical time now, as a timestamp text."""
                moment = START + timedelta(seconds=env.now)
                return moment.isoformat(timespec="milliseconds")

            def publish(key, task, payload, instance=None):
                """Publishes a finished payload, as the next instance of its task unless the
                task has queued one."""
                if instance is None:
                    instance = counts[task]
                    counts[task] += 1
                env.publish_event(key, payload, task=task, instance=instance)

            def film():
                row = {
                    "film_id": len(films) + 1,
                    "title": f"{one_of(adjective, ADJECTIVES)} {one_of(noun, NOUNS)}",
                    "rating": weighted(rating, RATINGS),
                    "rental_rate": one_of(rate, RATES),
                    "length": int(length.integers(60, 181)),
                }
                films.append(row)
                return row

            def customer():
                row = {
                    "customer_id": len(customers) + 1,
                    "first_name": first_names.first_name(),
                    "last_name": last_names.last_name(),
                    "active": bool(active.random() < 0.9),
                }
                customers.append(row["customer_id"])
                return row

            def rental(number):
                """A rental, its payment at once, and its return after the stay."""
                key = f"rentals-{number}"
                chosen = films[int(film_row.integers(len(films)))]
                rented = {
                    "rental_id": number,
                    "rental_date": iso(),
                    "film_id": chosen["film_id"],
                    "rental_rate": chosen["rental_rate"],
                    "customer_id": customers[int(customer_row.integers(len(customers)))],
                }
                publish(key, "rental", rented)
                paid = {
                    "rental_id": rented["rental_id"],
                    "customer_id": rented["customer_id"],
                    "amount": rented["rental_rate"],
                    "payment_date": iso(),
                }
                publish(key, "payment", paid)
                instance = counts["return"]  # the return waits, so it is queued first
                counts["return"] += 1
                env.publish_event(key, {"status": "queued"}, task="return", instance=instance)
                yield env.timeout(86400 + (604800 - 86400) * stay.random())  # 1 to 7 days
                env.publish_event(key, {"status": "started"}, task="return", instance=instance)
                returned = {"rental_id": rented["rental_id"], "return_date": iso()}
                publish(key, "return", returned, instance)


            gap = DistributionConfig(dist="exponential", rate=0.002)
            gap.stream = "arrival.rentals"

            def source():
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(rental(number))

            def start(name, task, make, number):
                yield env.timeout(0)
                publish(f"{name}-{number}", task, make())

            env.process(source())
            for number in range(1, 21):
                env.process(start("films", "film", film, number))
            for number in range(1, 16):
                env.process(start("customers", "customer", customer, number))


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

??? example "Auctions and Bids"

    === "YAML"

        ```yaml title="examples/gallery/auction_streams.yaml"
        # Auction streams: people, auctions and bids.
        #
        # The three streams have the shape of the Nexmark benchmark, with about 1 new person
        # for 3 new auctions and 46 bids. Each auction names a seller who exists and each bid
        # names an auction and a bidder who exist. Ten people and five auctions exist at the
        # start, so a bid always has something to name. The run lasts 10 minutes.
        #
        # Needs: the fake extra.
        # Run it with: desflow run examples/gallery/auction_streams.yaml

        simulation:
          sim_id: Auction
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          people: {initial: 10, dist: exponential, rate: 0.02, spawn: person}
          auctions: {initial: 5, dist: exponential, rate: 0.06, spawn: auction}
          bids: {dist: exponential, rate: 0.92, spawn: bid}

        tasks:
          person:
            payload:
              person_id: {gen: sequence, start: 1000}
              name: {gen: fake, method: name}
              city: {gen: one_of, choices: [Phoenix, Boise, Cheyenne, Portland, Kent]}
              state:
                gen: weighted
                options: {AZ: 3, ID: 2, WY: 1, OR: 3, WA: 3}

          auction:
            payload:
              auction_id: {gen: sequence, start: 1}
              seller: {gen: lookup, task: person, path: person_id}
              category: {gen: integer, bounds: [1, 10]}
              reserve: {gen: integer, bounds: [100, 1000]}
              expires: {gen: now, offset: 1 hour}

          bid:
            payload:
              auction: {gen: lookup, task: auction, path: auction_id}
              bidder: {gen: lookup, task: person, path: person_id}
              price: {gen: integer, bounds: [100, 2000]}
              bid_time: {gen: now}

        run: {until: 10 min}
        ```

    === "Builder"

        ```python title="examples/gallery/auction_streams_builder.py"
        """Auction streams: people, auctions and bids, builder API.

        The builder version of `auction_streams.yaml`: about 1 new person for 3 new auctions and
        46 bids, with ten people and five auctions at the start so that every lookup finds a
        row.

        Needs: the fake extra.
        Run it with: python examples/gallery/auction_streams_builder.py
        """

        import logging
        from datetime import datetime, timezone

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        UNTIL = 600


        def build() -> SimulationContext:
            """Builds the auction house."""
            app = SimulationContext(
                sim_id="Auction",
                factor=0,
                random_seed=42,
                logical_start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
            app.add_egress(ConsoleEgress())
            app.add_arrival("people", "exponential", rate=0.02, spawn="person", initial=10)
            app.add_arrival("auctions", "exponential", rate=0.06, spawn="auction", initial=5)
            app.add_arrival("bids", "exponential", rate=0.92, spawn="bid")
            person_payload = Template(
                {
                    "person_id": {"gen": "sequence", "start": 1000},
                    "name": {"gen": "fake", "method": "name"},
                    "city": {
                        "gen": "one_of",
                        "choices": ["Phoenix", "Boise", "Cheyenne", "Portland", "Kent"],
                    },
                    "state": {
                        "gen": "weighted",
                        "options": {"AZ": 3, "ID": 2, "WY": 1, "OR": 3, "WA": 3},
                    },
                },
                name="tasks.person",
            )
            auction_payload = Template(
                {
                    "auction_id": {"gen": "sequence", "start": 1},
                    "seller": {"gen": "lookup", "task": "person", "path": "person_id"},
                    "category": {"gen": "integer", "bounds": [1, 10]},
                    "reserve": {"gen": "integer", "bounds": [100, 1000]},
                    "expires": {"gen": "now", "offset": "1 hour"},
                },
                name="tasks.auction",
            )
            bid_payload = Template(
                {
                    "auction": {"gen": "lookup", "task": "auction", "path": "auction_id"},
                    "bidder": {"gen": "lookup", "task": "person", "path": "person_id"},
                    "price": {"gen": "integer", "bounds": [100, 2000]},
                    "bid_time": {"gen": "now"},
                },
                name="tasks.bid",
            )

            # A task that something looks up keeps its finished rows
            @app.task(name="person", history=1_000_000)
            def person(task_id):
                """Gives one person."""
                return person_payload

            @app.task(name="auction", history=1_000_000)
            def auction(task_id):
                """Gives one auction."""
                return auction_payload

            @app.task(name="bid")
            def bid(task_id):
                """Gives one bid."""
                return bid_payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/auction_streams_low_level.py"
        """Auction streams: people, auctions and bids, low-level API.

        The low-level version of `auction_streams.yaml`: plain SimPy on a `DynamicRealtimeEnvironment`,
        which publishes each record with `publish_event`. Each draw is made with
        `Sampler.generator(<name>)`, from the random sequence the blueprint's generator at that
        place uses, so the draws are the blueprint's. A name is drawn with a Faker that is
        seeded from that sequence.

        Needs: the fake extra.
        Run it with: python examples/gallery/auction_streams_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime, timedelta, timezone

        from faker import Faker

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Sampler,
        )

        UNTIL = 600
        START = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ENVIRONMENT = {"logical_start_time": START, "timezone": "UTC"}
        CITIES = ["Phoenix", "Boise", "Cheyenne", "Portland", "Kent"]
        STATES = {"AZ": 3, "ID": 2, "WY": 1, "OR": 3, "WA": 3}


        def weighted(rng, options):
            """One key of `options`, chosen by its weight, as the `weighted` generator does."""
            point = rng.random() * sum(options.values())
            running = 0.0
            for value, weight in options.items():
                running += weight
                if point < running:
                    return value
            return value


        def integer(rng, low, high):
            """A whole number from `low` to `high`, both included, as `integer` draws it."""
            return int(rng.integers(low, high + 1))


        def build(env: DynamicRealtimeEnvironment) -> None:
            """Starts the arrivals on `env`."""
            sampler = Sampler(seed=42)
            faker = Faker("en_US")
            faker.seed_instance(
                int(sampler.generator("tasks.person.payload.name#fake").integers(2**32))
            )
            city = sampler.generator("tasks.person.payload.city")
            state = sampler.generator("tasks.person.payload.state")
            seller = sampler.generator("tasks.auction.payload.seller")
            category = sampler.generator("tasks.auction.payload.category")
            reserve = sampler.generator("tasks.auction.payload.reserve")
            auction = sampler.generator("tasks.bid.payload.auction")
            bidder = sampler.generator("tasks.bid.payload.bidder")
            price = sampler.generator("tasks.bid.payload.price")
            people: list = []  # the ids of the people so far, oldest first
            auctions: list = []  # the ids of the auctions so far, oldest first
            counts = {"person": 0, "auction": 0, "bid": 0}

            def iso(offset=0):
                """The logical time now plus `offset` seconds, as a timestamp text."""
                moment = START + timedelta(seconds=env.now + offset)
                return moment.isoformat(timespec="milliseconds")

            def person():
                counts["person"] += 1
                row = {
                    "person_id": 999 + counts["person"],
                    "name": faker.name(),
                    "city": CITIES[int(city.integers(len(CITIES)))],
                    "state": weighted(state, STATES),
                }
                people.append(row["person_id"])
                return row

            def new_auction():
                counts["auction"] += 1
                row = {
                    "auction_id": counts["auction"],
                    "seller": people[int(seller.integers(len(people)))],
                    "category": integer(category, 1, 10),
                    "reserve": integer(reserve, 100, 1000),
                    "expires": iso(3600),
                }
                auctions.append(row["auction_id"])
                return row

            def bid():
                counts["bid"] += 1
                return {
                    "auction": auctions[int(auction.integers(len(auctions)))],
                    "bidder": people[int(bidder.integers(len(people)))],
                    "price": integer(price, 100, 2000),
                    "bid_time": iso(),
                }


            def arrival(name, task, make, rate, initial=0):
                """Starts `initial` entities at time 0, then one after each gap."""
                gap = DistributionConfig(dist="exponential", rate=rate)
                gap.stream = f"arrival.{name}"

                def start(number):
                    key = f"{name}-{number}"
                    payload = make()
                    env.publish_event(key, payload, task=task, instance=counts[task] - 1)

                def source():
                    for number in itertools.count(initial + 1):
                        yield env.timeout(sampler.sample(gap))
                        start(number)

                def first(number):
                    yield env.timeout(0)
                    start(number)

                env.process(source())
                for number in range(1, initial + 1):
                    env.process(first(number))

            arrival("people", "person", person, 0.02, initial=10)
            arrival("auctions", "auction", new_auction, 0.06, initial=5)
            arrival("bids", "bid", bid, 0.92)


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

??? example "Orders with the Customer's Tier"

    === "YAML"

        ```yaml title="examples/gallery/orders_carry_the_customers_tier.yaml"
        # Each order carries the tier of the customer who placed it.
        #
        # Customers sign up with a tier, and each order reads one sign-up row, so its customer
        # id and tier agree. An order placed before any customer has signed up is dropped.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/orders_carry_the_customers_tier.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          signups: {dist: exponential, rate: 0.1, spawn: sign_up}
          orders: {dist: exponential, rate: 1, spawn: place_order}

        tasks:
          sign_up:
            payload:
              customer_id: {gen: sequence}
              tier:
                gen: weighted
                options: {basic: 70, plus: 25, pro: 5}
          place_order:
            vars:
              customer: {gen: lookup, task: sign_up}
            payload:
              order_id: {gen: sequence}
              customer_id: {gen: var, name: customer, path: customer_id}
              tier: {gen: var, name: customer, path: tier}
              amount: {gen: uniform, low: 5, high: 200, decimals: 2}

        run: {until: 300}
        ```

    === "Builder"

        ```python title="examples/gallery/orders_carry_the_customers_tier_builder.py"
        """Each order carries the tier of the customer who placed it.

        The Builder form of orders_carry_the_customers_tier.yaml, with the same records.
        Customers sign up with a tier, and each order reads one sign-up row, so its customer id
        and tier agree. An order placed before any customer has signed up is dropped.

        Needs: nothing
        Run it with: python examples/gallery/orders_carry_the_customers_tier_builder.py
        """

        import logging
        from datetime import datetime

        from desflow import ConsoleEgress, SimulationContext
        from desflow.values import Template

        UNTIL = 300


        def build() -> SimulationContext:
            """Builds the model."""
            app = (
                SimulationContext(
                    sim_id="Shop",
                    factor=0,
                    random_seed=42,
                    logical_start_time=datetime(2026, 1, 1),
                )
                .add_egress(ConsoleEgress())
                .add_arrival("signups", "exponential", rate=0.1, spawn="sign_up")
                .add_arrival("orders", "exponential", rate=1, spawn="place_order")
            )

            sign_up_payload = Template(
                {
                    "customer_id": {"gen": "sequence"},
                    "tier": {
                        "gen": "weighted",
                        "options": {"basic": 70, "plus": 25, "pro": 5},
                    },
                },
                name="tasks.sign_up",
            )
            place_order_payload = Template(
                {
                    "order_id": {"gen": "sequence"},
                    "customer_id": {"gen": "var", "name": "customer", "path": "customer_id"},
                    "tier": {"gen": "var", "name": "customer", "path": "tier"},
                    "amount": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2},
                },
                name="tasks.place_order",
                vars={"customer": {"gen": "lookup", "task": "sign_up"}},
            )

            # history is the number of rows a blueprint keeps (1_000_000 here, as in the YAML);
            # place_order looks up the sign-up rows
            @app.task(name="sign_up", history=1_000_000)
            def sign_up(task_id):
                return sign_up_payload

            @app.task(name="place_order")
            def place_order(task_id):
                return place_order_payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/orders_carry_the_customers_tier_low_level.py"
        """Each order carries the tier of the customer who placed it.

        The Low-level form of orders_carry_the_customers_tier.yaml, with the same records, built
        on `DynamicRealtimeEnvironment`. Customers sign up with a tier, and each order reads one
        sign-up row, so its customer id and tier agree. An order placed before any customer has
        signed up is dropped.

        Needs: nothing
        Run it with: python examples/gallery/orders_carry_the_customers_tier_low_level.py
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
        UNTIL = 300
        TIERS = {"basic": 70, "plus": 25, "pro": 5}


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
            """Starts the sign-up and order sources on `env`."""
            sampler = Sampler(seed=SEED)
            tier = sampler.generator("tasks.sign_up.payload.tier")
            pick = sampler.generator("tasks.place_order.vars.customer")
            amount = sampler.generator("tasks.place_order.payload.amount")
            signup_gap = DistributionConfig(dist="exponential", rate=0.1)
            signup_gap.stream = "arrival.signups"
            order_gap = DistributionConfig(dist="exponential", rate=1)
            order_gap.stream = "arrival.orders"
            customers = []  # the sign-ups so far, oldest first
            order_ids = itertools.count()  # the `sequence` of the published orders

            def signups():
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(signup_gap))
                    customer = {"customer_id": number - 1, "tier": weighted(tier, TIERS)}
                    customers.append(customer)
                    env.publish_event(
                        f"signups-{number}", customer, task="sign_up", instance=number - 1
                    )

            def orders():
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(order_gap))
                    # The blueprint drops an order that arrives before the first sign-up, and
                    # the dropped order keeps its number
                    if not customers:
                        continue
                    customer = customers[int(pick.integers(len(customers)))]
                    payload = {
                        "order_id": next(order_ids),
                        "customer_id": customer["customer_id"],
                        "tier": customer["tier"],
                        "amount": round(5 + (200 - 5) * amount.random(), 2),
                    }
                    env.publish_event(
                        f"orders-{number}", payload, task="place_order", instance=number - 1
                    )


            env.process(signups())
            env.process(orders())


        def run():
            """Runs the model for 300 simulation seconds."""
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

??? example "Carts Paid or Abandoned"

    === "YAML"

        ```yaml title="examples/gallery/shoppers_add_items_then_pay_or_abandon.yaml"
        # A shopper keeps adding items to a cart, then pays or abandons it.
        #
        # A shopper adds an item every 5 to 30 seconds, and after each item 60 percent add
        # another, 25 percent pay and 15 percent leave. Two lines take the payments, each for
        # about 25 seconds, so shoppers queue to pay when both are busy.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/shoppers_add_items_then_pay_or_abandon.yaml

        simulation:
          sim_id: Shop
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        resources:
          lines: {current_cap: 2, max_cap: 2}

        services:
          checkout: {dist: normal, mean: 25, std: 5}

        arrivals:
          shoppers:
            dist: exponential
            rate: 0.1
            attributes: {items: 0}
            spawn: add_item

        tasks:
          add_item:
            service_time: {gen: uniform, low: 5, high: 30}
            set:
              items: {gen: expr, expr: attr.items + 1}
            payload:
              event_type: item_added
              items: {gen: expr, expr: attr.items + 1}
            next:
              weights: {add_item: 60, pay: 25, abandon: 15}
          pay:
            service: checkout
            resource: lines
            payload:
              event_type: paid
              items: {gen: attr, name: items}
          abandon:
            payload:
              event_type: abandoned
              items: {gen: attr, name: items}

        run: {until: 1 hour}
        ```

    === "Builder"

        ```python title="examples/gallery/shoppers_add_items_then_pay_or_abandon_builder.py"
        """A shopper keeps adding items to a cart, then pays or abandons it.

        The Builder form of shoppers_add_items_then_pay_or_abandon.yaml, with the same records.
        A shopper adds an item every 5 to 30 seconds, and after each item 60 percent add
        another, 25 percent pay and 15 percent leave. Two lines take the payments, each for
        about 25 seconds.

        Needs: nothing
        Run it with: python examples/gallery/shoppers_add_items_then_pay_or_abandon_builder.py
        """

        import logging
        from datetime import datetime

        from desflow import ConsoleEgress, Next, SimulationContext
        from desflow.values import Template, generator

        UNTIL = 3600


        def build() -> SimulationContext:
            """Builds the model."""
            app = (
                SimulationContext(
                    sim_id="Shop",
                    factor=0,
                    random_seed=42,
                    logical_start_time=datetime(2026, 1, 1),
                )
                .add_egress(ConsoleEgress())
                .add_resource("lines", current_cap=2, max_cap=2)
                .add_service("checkout", dist="normal", mean=25, std=5)
                .add_arrival(
                    "shoppers",
                    "exponential",
                    rate=0.1,
                    attributes={"items": 0},
                    spawn="add_item",
                )
            )

            item_added_payload = Template(
                {
                    "event_type": "item_added",
                    "items": {"gen": "expr", "expr": "attr.items + 1"},
                },
                name="tasks.add_item",
            )
            paid_payload = Template(
                {"event_type": "paid", "items": {"gen": "attr", "name": "items"}},
                name="tasks.pay",
            )
            abandoned_payload = Template(
                {"event_type": "abandoned", "items": {"gen": "attr", "name": "items"}},
                name="tasks.abandon",
            )

            @app.task(
                name="add_item",
                service_time=generator({"gen": "uniform", "low": 5, "high": 30}),
                set={"items": generator({"gen": "expr", "expr": "attr.items + 1"})},
                next=Next(weights={"add_item": 60, "pay": 25, "abandon": 15}),
            )
            def add_item(task_id):
                return item_added_payload


            @app.task(name="pay", resource_id="lines", service_id="checkout")
            def pay(task_id):
                return paid_payload

            @app.task(name="abandon")
            def abandon(task_id):
                return abandoned_payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/shoppers_add_items_then_pay_or_abandon_low_level.py"
        """A shopper keeps adding items to a cart, then pays or abandons it.

        The Low-level form of shoppers_add_items_then_pay_or_abandon.yaml, with the same
        records, built on `DynamicRealtimeEnvironment`. A shopper adds an item every 5 to 30
        seconds, and after each item 60 percent add another, 25 percent pay and 15 percent
        leave. Two lines take the payments, each for about 25 seconds.

        Needs: nothing
        Run it with: python examples/gallery/shoppers_add_items_then_pay_or_abandon_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime

        from desflow import (
            CapacityConfig,
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            DynamicResource,
            Next,
            Router,
            Sampler,
            SimParameter,
        )

        SEED = 42
        UNTIL = 3600
        PARAMS = SimParameter(
            sim_id="Shop",
            arrival={"shoppers": DistributionConfig(dist="exponential", rate=0.1)},
            service={"checkout": DistributionConfig(dist="normal", mean=25, std=5)},
            resources={"lines": CapacityConfig(current_cap=2, max_cap=2)},
        )


        def build(env):
            """Starts the shopper source on `env`."""
            env.registry.register_sim_parameter(PARAMS)
            sampler = Sampler(seed=SEED)
            browse = sampler.generator("tasks.add_item.service_time")
            router = Router(
                Next(weights={"add_item": 60, "pay": 25, "abandon": 15}),
                rng=sampler.generator("route.add_item"),
            )
            lines = DynamicResource(env, "Shop", "lines")
            path_id = "Shop.service.checkout"
            instances = {task: itertools.count() for task in ("add_item", "pay", "abandon")}

            def shopper(key):
                cart = {"items": 0}
                while True:
                    instance = next(instances["add_item"])
                    env.publish_event(
                        key, {"status": "started"}, task="add_item", instance=instance
                    )
                    yield env.timeout(5 + (30 - 5) * browse.random())
                    env.publish_event(
                        key,
                        {"event_type": "item_added", "items": cart["items"] + 1},
                        task="add_item",
                        instance=instance,
                    )
                    cart["items"] += 1  # the blueprint's `set`, applied after the record
                    task = router.choose(None, env=env)
                    if task != "add_item":
                        break
                instance = next(instances[task])
                if task == "pay":
                    env.publish_event(
                        key,
                        {
                            "path_id": path_id,
                            "sim_id": "Shop",
                            "service": "checkout",
                            "status": "queued",
                        },
                        task="pay",
                        instance=instance,
                    )
                    with lines.request() as request:
                        yield request
                        env.publish_event(
                            key,
                            {
                                "path_id": path_id,
                                "sim_id": "Shop",
                                "service": "checkout",
                                "status": "started",
                            },
                            task="pay",
                            instance=instance,
                        )
                        yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
                        env.publish_event(
                            key,
                            {"event_type": "paid", "items": cart["items"]},
                            task="pay",
                            instance=instance,
                        )
                else:
                    env.publish_event(
                        key,
                        {"event_type": "abandoned", "items": cart["items"]},
                        task="abandon",
                        instance=instance,
                    )

            def shoppers():
                gap = env.registry.get_config("Shop.arrival.shoppers")
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(shopper(f"shoppers-{number}"))

            env.process(shoppers())


        def run():
            """Runs the model for one simulation hour."""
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

??? example "A Sign-Up Funnel"

    === "YAML"

        ```yaml title="examples/gallery/visitors_drop_out_at_each_signup_step.yaml"
        # Visitors drop out at each step of a signup funnel.
        #
        # Of every 100 visitors, 40 sign up, 20 of those start a trial, and 5 of those pay. A
        # visitor who drops out ends in one `left` task, whose record names the step the
        # visitor left after.
        #
        # Needs: nothing
        # Run it with: desflow run examples/gallery/visitors_drop_out_at_each_signup_step.yaml

        simulation:
          sim_id: Funnel
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - {type: Console}

        arrivals:
          visitors: {dist: exponential, rate: 0.5, spawn: visited}

        tasks:
          visited:
            payload: {stage: visited}
            next:
              weights: {signed_up: 40, left: 60}
          signed_up:
            service_time: {gen: uniform, low: 5, high: 30}
            payload: {stage: signed_up}
            next:
              weights: {trial_started: 50, left: 50}
          trial_started:
            service_time: {gen: uniform, low: 10, high: 60}
            payload: {stage: trial_started}
            next:
              weights: {paid: 25, left: 75}
          paid:
            payload: {stage: paid}
          left:
            payload:
              stage: left
              after: {gen: upstream, path: stage}

        run: {until: 20 min}
        ```

    === "Builder"

        ```python title="examples/gallery/visitors_drop_out_at_each_signup_step_builder.py"
        """Visitors drop out at each step of a signup funnel.

        The Builder form of visitors_drop_out_at_each_signup_step.yaml, with the same records.
        Of every 100 visitors, 40 sign up, 20 of those start a trial, and 5 of those pay. A
        visitor who drops out ends in one `left` task, whose record names the step the visitor
        left after.

        Needs: nothing
        Run it with: python examples/gallery/visitors_drop_out_at_each_signup_step_builder.py
        """

        import logging
        from datetime import datetime

        from desflow import ConsoleEgress, Next, SimulationContext
        from desflow.values import Template, generator

        UNTIL = 1200


        def build() -> SimulationContext:
            """Builds the model."""
            app = (
                SimulationContext(
                    sim_id="Funnel",
                    factor=0,
                    random_seed=42,
                    logical_start_time=datetime(2026, 1, 1),
                )
                .add_egress(ConsoleEgress())
                .add_arrival("visitors", "exponential", rate=0.5, spawn="visited")
            )

            left_payload = Template(
                {"stage": "left", "after": {"gen": "upstream", "path": "stage"}},
                name="tasks.left",
            )

            @app.task(name="visited", next=Next(weights={"signed_up": 40, "left": 60}))
            def visited(task_id):
                return {"stage": "visited"}

            @app.task(
                name="signed_up",
                service_time=generator({"gen": "uniform", "low": 5, "high": 30}),
                next=Next(weights={"trial_started": 50, "left": 50}),
            )
            def signed_up(task_id):
                return {"stage": "signed_up"}

            @app.task(
                name="trial_started",
                service_time=generator({"gen": "uniform", "low": 10, "high": 60}),
                next=Next(weights={"paid": 25, "left": 75}),
            )
            def trial_started(task_id):
                return {"stage": "trial_started"}


            @app.task(name="paid")
            def paid(task_id):
                return {"stage": "paid"}

            @app.task(name="left")
            def left(task_id):
                return left_payload

            return app


        if __name__ == "__main__":
            logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/visitors_drop_out_at_each_signup_step_low_level.py"
        """Visitors drop out at each step of a signup funnel.

        The Low-level form of visitors_drop_out_at_each_signup_step.yaml, with the same
        records, built on `DynamicRealtimeEnvironment`. Each visitor is one process that goes
        through the steps. A `Router` for each step makes the choice as the blueprint's `next`
        does, and the time a step takes is drawn with `Sampler`, from the random sequence the
        blueprint's generator uses.

        Needs: nothing
        Run it with: python examples/gallery/visitors_drop_out_at_each_signup_step_low_level.py
        """

        import itertools
        import logging
        from datetime import datetime

        from desflow import (
            ConsoleEgress,
            DistributionConfig,
            DynamicRealtimeEnvironment,
            Next,
            Router,
            Sampler,
        )

        SEED = 42
        UNTIL = 1200
        # Each step: its name, the least and the most seconds it takes (none for the first),
        # and the weights of the choice that follows it
        STEPS = [
            ("visited", None, {"signed_up": 40, "left": 60}),
            ("signed_up", (5, 30), {"trial_started": 50, "left": 50}),
            ("trial_started", (10, 60), {"paid": 25, "left": 75}),
        ]


        def build(env):
            """Starts the visitor source on `env`."""
            sampler = Sampler(seed=SEED)
            times, routers = {}, {}
            bounds_of = {step: bounds for step, bounds, _ in STEPS}
            for step, bounds, weights in STEPS:
                routers[step] = Router(
                    Next(weights=weights), rng=sampler.generator(f"route.{step}")
                )
                if bounds is not None:
                    times[step] = sampler.generator(f"tasks.{step}.service_time")
            gap = DistributionConfig(dist="exponential", rate=0.5)
            gap.stream = "arrival.visitors"
            instances = {
                task: itertools.count()
                for task in ("visited", "signed_up", "trial_started", "paid", "left")
            }

            def visitor(key):
                step = "visited"
                while step in routers:
                    instance = next(instances[step])
                    if step in times:
                        env.publish_event(
                            key, {"status": "started"}, task=step, instance=instance
                        )
                        low, high = bounds_of[step]
                        yield env.timeout(low + (high - low) * times[step].random())
                    env.publish_event(key, {"stage": step}, task=step, instance=instance)
                    came_from, step = step, routers[step].choose(None, env=env)
                # `paid` and `left` end the visit. `left` names the step the visitor left after.
                payload = {"stage": step}
                if step == "left":
                    payload["after"] = came_from
                env.publish_event(key, payload, task=step, instance=next(instances[step]))

            def visitors():
                for number in itertools.count(1):
                    yield env.timeout(sampler.sample(gap))
                    env.process(visitor(f"visitors-{number}"))

            env.process(visitors())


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

??? example "Customer Changes with Deletes"

    === "YAML"

        ```yaml title="examples/gallery/customer_deletes_become_kafka_tombstones.yaml"
        # A customer table's changes are written to Kafka, and each delete is a tombstone.
        #
        # Ten customers exist at the start, then inserts, updates and deletes arrive in the
        # shares 40, 45 and 15 percent, each keyed by its customer id. A delete has no value,
        # which is how Kafka marks a deleted key (a tombstone), and the oldest customer is
        # deleted first.
        #
        # Needs: odctl up kafka-lite and the kafka extra
        # Run it with: desflow run
        # examples/gallery/customer_deletes_become_kafka_tombstones.yaml

        simulation:
          sim_id: Customers
          factor: 0
          random_seed: 42
          logical_start_time: 2026-01-01T00:00:00

        egress:
          - type: Kafka
            envelope: false
            config:
              bootstrap_servers: ${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}
              event_topic: customers-cdc

        arrivals:
          existing: {initial: 10, spawn: insert_customer}
          changes: {dist: exponential, rate: 1, spawn: change}

        tasks:
          change:
            payload: null
            next:
              weights: {insert_customer: 40, update_customer: 45, delete_customer: 15}
          insert_customer:
            key_field: customer_id
            payload:
              op: insert
              customer_id: {gen: sequence}
              plan:
                gen: weighted
                options: {free: 60, pro: 40}
          # An update changes the newest customer, so no record names a customer that is gone
          update_customer:
            key_field: customer_id
            payload:
              op: update
              customer_id:
                gen: lookup
                task: insert_customer
                path: customer_id
                strategy: last
              plan:
                gen: weighted
                options: {free: 40, pro: 60}
          delete_customer:
            key: {gen: sequence}
            payload: {gen: literal, value: null}

        run: {until: 120}
        ```

    === "Builder"

        ```python title="examples/gallery/customer_deletes_become_kafka_tombstones_builder.py"
        """A customer table's changes are written to Kafka, and each delete is a tombstone.

        The Builder form of customer_deletes_become_kafka_tombstones.yaml, with the same
        records. Every message is keyed by its customer id, and a delete has no value, so with
        `envelope=False` the Kafka sink sends it as a tombstone.

        Needs: odctl up kafka-lite and the kafka extra
        Run it with: python examples/gallery/customer_deletes_become_kafka_tombstones_builder.py
        """

        import os
        from datetime import datetime

        from desflow import NO_RECORD, KafkaEgress, Next, SimulationContext
        from desflow.values import Template, generator

        BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")

        UNTIL = 120


        def build() -> SimulationContext:
            """Builds the model."""
            app = (
                SimulationContext(
                    sim_id="Customers",
                    factor=0,
                    random_seed=42,
                    logical_start_time=datetime(2026, 1, 1),
                )
                # envelope=False sends each event's value alone, and a null value as a tombstone
                .add_egress(
                    KafkaEgress(
                        bootstrap_servers=BOOTSTRAP_SERVERS, event_topic="customers-cdc"
                    ),
                    envelope=False,
                )
                .add_initial_arrival("existing", 10, spawn="insert_customer")
                .add_arrival("changes", "exponential", rate=1, spawn="change")
            )

            insert_payload = Template(
                {
                    "op": "insert",
                    "customer_id": {"gen": "sequence"},
                    "plan": {"gen": "weighted", "options": {"free": 60, "pro": 40}},
                },
                name="tasks.insert_customer",
            )
            update_payload = Template(
                {
                    "op": "update",
                    "customer_id": {
                        "gen": "lookup",
                        "task": "insert_customer",
                        "path": "customer_id",
                        "strategy": "last",
                    },
                    "plan": {"gen": "weighted", "options": {"free": 40, "pro": 60}},
                },
                name="tasks.update_customer",
            )
            # One generator that gives null: the task publishes a record whose value is null
            delete_payload = Template(
                {"gen": "literal", "value": None}, name="tasks.delete_customer"
            )

            @app.task(
                name="change",
                next=Next(
                    weights={
                        "insert_customer": 40,
                        "update_customer": 45,
                        "delete_customer": 15,
                    }
                ),
            )
            def change(task_id):
                return NO_RECORD

            # history is the number of rows a blueprint keeps (1_000_000 here, as in the YAML);
            # update_customer looks up the insert rows
            @app.task(name="insert_customer", key_field="customer_id", history=1_000_000)
            def insert_customer(task_id):
                return insert_payload

            @app.task(name="update_customer", key_field="customer_id")
            def update_customer(task_id):
                return update_payload

            @app.task(name="delete_customer", key=generator({"gen": "sequence"}))
            def delete_customer(task_id):
                return delete_payload


            return app


        if __name__ == "__main__":
            build().run(until=UNTIL)
        ```

    === "Low-level"

        ```python title="examples/gallery/customer_deletes_become_kafka_tombstones_low_level.py"
        """A customer table's changes are written to Kafka, and each delete is a tombstone.

        The Low-level form of customer_deletes_become_kafka_tombstones.yaml, with the same
        records, built on `DynamicRealtimeEnvironment`. `publish_event(key, None)` publishes a
        delete, and a Kafka sink set up with `envelopes=[False]` sends it as a tombstone.

        Needs: odctl up kafka-lite and the kafka extra
        Run it with: python examples/gallery/customer_deletes_become_kafka_tombstones_low_level.py
        """

        import itertools
        import os
        from datetime import datetime

        from desflow import (
            DistributionConfig,
            DynamicRealtimeEnvironment,
            KafkaEgress,
            Next,
            Router,
            Sampler,
        )

        SEED = 42
        UNTIL = 120
        BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")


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
            """Starts the ten customers and the source of changes on `env`."""
            sampler = Sampler(seed=SEED)
            insert_plan = sampler.generator("tasks.insert_customer.payload.plan")
            update_plan = sampler.generator("tasks.update_customer.payload.plan")
            router = Router(
                Next(
                    weights={
                        "insert_customer": 40,
                        "update_customer": 45,
                        "delete_customer": 15,
                    }
                ),
                rng=sampler.generator("route.change"),
            )
            gap = DistributionConfig(dist="exponential", rate=1)
            gap.stream = "arrival.changes"
            instances = {
                task: itertools.count()
                for task in ("insert_customer", "update_customer", "delete_customer")
            }
            customers = itertools.count()  # the customer ids, as `sequence` counts
            deleted = itertools.count()  # the oldest customer goes first
            inserted = []  # the customer ids of the inserts so far, oldest first

            def insert_customer():
                payload = {
                    "op": "insert",
                    "customer_id": next(customers),
                    "plan": weighted(insert_plan, {"free": 60, "pro": 40}),
                }
                inserted.append(payload["customer_id"])
                env.publish_event(
                    str(payload["customer_id"]),
                    payload,
                    task="insert_customer",
                    instance=next(instances["insert_customer"]),
                )

            def update_customer():
                # An update changes the newest customer, as `lookup` with `strategy: last` does
                payload = {
                    "op": "update",
                    "customer_id": inserted[-1],
                    "plan": weighted(update_plan, {"free": 40, "pro": 60}),
                }
                env.publish_event(
                    str(payload["customer_id"]),
                    payload,
                    task="update_customer",
                    instance=next(instances["update_customer"]),
                )

            def delete_customer():
                # A value of None is a tombstone for a Kafka sink with the envelope off
                env.publish_event(
                    str(next(deleted)),
                    None,
                    task="delete_customer",
                    instance=next(instances["delete_customer"]),
                )


            def changes():
                for _ in itertools.count():
                    yield env.timeout(sampler.sample(gap))
                    task = router.choose(None, env=env)
                    {
                        "insert_customer": insert_customer,
                        "update_customer": update_customer,
                        "delete_customer": delete_customer,
                    }[task]()

            for _ in range(10):
                insert_customer()
            env.process(changes())


        def run():
            """Runs the model for 120 simulation seconds."""
            env = DynamicRealtimeEnvironment(factor=0, logical_start_time=datetime(2026, 1, 1))
            env.setup_egress(
                [KafkaEgress(bootstrap_servers=BOOTSTRAP_SERVERS, event_topic="customers-cdc")],
                envelopes=[False],
            )
            build(env)
            try:
                env.run(until=UNTIL)
            finally:
                env.teardown()


        if __name__ == "__main__":
            run()
        ```
