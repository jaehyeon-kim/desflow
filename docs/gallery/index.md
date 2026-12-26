# Examples

Examples are finished files to copy and run. To learn how to make one kind of data yourself, such as names or linked records, see [Generate and Send Data](../how-to/index.md). To check a pipeline, an alert or an AI agent of your own, see [Test Your Systems](../testing/index.md).

Each is written three ways, in three tabs: as a YAML blueprint, with the builder API and with the low-level API. [Ways to write a simulation](../user-guide/writing-a-model/index.md) compares the three.

## Examples by Field

| Field | Examples |
| --- | --- |
| Shop and warehouse | [Orders Wait for Busy Packers](data-generation/queues-and-machines.md#orders-wait-for-busy-packers), [Carts Paid or Abandoned](data-generation/shops-and-customers.md#carts-paid-or-abandoned), [Stock Levels and Queries](data-generation/stock-trips-and-traces.md#stock-levels-and-queries) |
| Bank and payments | [Bank Renege](../simpy/examples/bank-renege.md), whose customers leave a long queue, and [A Stolen Card](data-generation/payments-and-bets.md#a-stolen-card) |
| Call centre and support desk | [Callers Hang Up](data-generation/queues-and-machines.md#callers-hang-up), [Urgent Tickets First](data-generation/queues-and-machines.md#urgent-tickets-first), [Build a Model from a Log](../how-to/analysis/build-from-a-log.md) of a repair desk |
| Clinic and hospital | [How Many People Do I Need?](../how-to/analysis/how-many-people.md), a clinic with nurses, [Customers Who Leave a Queue](../how-to/modelling/reneging-and-balking.md) and [a unit kept over several steps](../user-guide/resources/several-resources.md), such as a bed |
| Factory | [Model Breakdowns](../how-to/modelling/breakdowns.md), the easiest start, [Machine Shop](../simpy/examples/machine-shop.md), a harder model, [A Machine Slows as It Wears](data-generation/queues-and-machines.md#a-machine-slows-as-it-wears) |
| Transport | [Taxi Rides](data-generation/stock-trips-and-traces.md#taxi-rides), [Gas Station Refueling](../simpy/examples/gas-station-refuel.md) |

## Ready-Made Data Sets

Each of these is one short file that makes data for a table, a stream or a test. Copy the file, run it, then change it to your own data.

| Page | Entries |
| --- | --- |
| [Shops and Customers](data-generation/shops-and-customers.md) | [Retail Records to Three Sinks](data-generation/shops-and-customers.md#retail-records-to-three-sinks), [A Film Rental Store](data-generation/shops-and-customers.md#a-film-rental-store), [Auctions and Bids](data-generation/shops-and-customers.md#auctions-and-bids), [Orders with the Customer's Tier](data-generation/shops-and-customers.md#orders-with-the-customers-tier), [Carts Paid or Abandoned](data-generation/shops-and-customers.md#carts-paid-or-abandoned), [A Sign-Up Funnel](data-generation/shops-and-customers.md#a-sign-up-funnel), [Customer Changes with Deletes](data-generation/shops-and-customers.md#customer-changes-with-deletes) |
| [Payments and Bets](data-generation/payments-and-bets.md) | [A Stolen Card](data-generation/payments-and-bets.md#a-stolen-card), [Bets and Payouts](data-generation/payments-and-bets.md#bets-and-payouts) |
| [Stock, Trips and Traces](data-generation/stock-trips-and-traces.md) | [Stock Levels and Queries](data-generation/stock-trips-and-traces.md#stock-levels-and-queries), [Taxi Rides](data-generation/stock-trips-and-traces.md#taxi-rides), [Traces of Nested Spans](data-generation/stock-trips-and-traces.md#traces-of-nested-spans) |
| [Training and Test Data](data-generation/training-and-test-data.md) | [A Table for Group-By Tests](data-generation/training-and-test-data.md#a-table-for-group-by-tests), [Messages and Reviews with Labels](data-generation/training-and-test-data.md#messages-and-reviews-with-labels), [A Point-in-Time Training Set](data-generation/training-and-test-data.md#a-point-in-time-training-set) |
| [Queues and Machines](data-generation/queues-and-machines.md) | [Orders Wait for Busy Packers](data-generation/queues-and-machines.md#orders-wait-for-busy-packers), [A Machine Slows as It Wears](data-generation/queues-and-machines.md#a-machine-slows-as-it-wears), [Capacity Drops, the Queue Grows](data-generation/queues-and-machines.md#capacity-drops-the-queue-grows), [Callers Hang Up](data-generation/queues-and-machines.md#callers-hang-up), [Urgent Tickets First](data-generation/queues-and-machines.md#urgent-tickets-first), [Audits and Follow-Ups](data-generation/queues-and-machines.md#audits-and-follow-ups) |

## Complete Models

The same kind of shop each time, with another place for its records: the terminal, files or a service. `desflow examples get` downloads them. **Do you look for a larger model,** for a course or a project? Take [Complete Model](../learn/studies/complete-model.md), [Build a Model from a Log](../how-to/analysis/build-from-a-log.md), or one of the [SimPy Examples](../simpy/examples/index.md).

| Example | What it covers |
| --- | --- |
| [Local Simulation](simulation-models/local.md) | prints a shop's records to the terminal, with no service |
| [Kafka Digital Twin](simulation-models/kafka.md) | sends records to Kafka and takes changes from Kafka while it runs |
| [Fast-Forward to Parquet](simulation-models/parquet.md) | writes a week of orders to Parquet files in about 20 seconds |
| [Fast-Forward to Iceberg](simulation-models/iceberg.md) | appends a day of orders to an Iceberg table |
| [PostgreSQL](simulation-models/postgres.md) | writes orders to PostgreSQL and takes updates from a table |
| [Redis](simulation-models/redis.md) | writes orders to a Redis Stream and takes updates from a channel |
| [Parquet History, Kafka Live](simulation-models/backfill-live.md) | writes ten minutes of history to Parquet, then goes live on Kafka |
| [Orders with Their Items](simulation-models/advanced-postgres-orders.md) | orders and their line items, in two PostgreSQL tables |

## More Examples

[Projects Using desflow](projects.md) lists public projects that generate their data with desflow. The seven programs of SimPy's own documentation, each written in desflow, are in [SimPy Examples](../simpy/examples/index.md).

`desflow examples list` prints the examples you can download, with the odctl profile of [Services on Your Machine](../get-started/local-services.md) each one needs. The list also has the shop examples, such as `stock` and `breakdowns`, which are shown on the page that teaches their feature. It does not have the data generation files above, which you copy from their page.

`desflow examples get NAME` downloads an example into the folder `NAME`, and prints the packages it needs and the command that runs it. [desflow examples](../cli/examples.md) lists its options. This gets the YAML form of one example:

```bash
desflow examples list
desflow examples get local --api yaml --dest work
```

The second command writes `work/local/yaml/local.yaml`. `pip install "desflow[all]"` installs the packages of every example at once.
