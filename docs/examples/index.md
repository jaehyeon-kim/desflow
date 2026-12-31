# Examples

Examples are finished files to copy and run. To learn how to make one kind of data yourself, such as names or linked records, see [Generate and Send Data](../generate-and-send-data/index.md). To check a pipeline, an alert or an AI agent of your own, see [Test Your Systems](../test-your-systems/index.md).

Each is written three ways, in three tabs: as a YAML blueprint, with the builder API and with the low-level API. [YAML or Python](../get-started/yaml-or-python.md) compares the three.

## Examples by Field

| Field | Examples |
| --- | --- |
| Shop and warehouse | [Orders Wait for Busy Packers](ready-made-data-sets/queues-and-machines.md#orders-wait-for-busy-packers), [Carts Paid or Abandoned](ready-made-data-sets/shops-and-customers.md#carts-paid-or-abandoned), [Stock Levels and Queries](ready-made-data-sets/stock-trips-and-traces.md#stock-levels-and-queries), [Model Breakdowns](../build-a-model/resources-and-queues/model-breakdowns.md) of a packing station, [Discover a Model](../build-a-model/build-from-your-data/discover-a-model.md) of a shop from its log |
| Bank and payments | [Bank Renege](simpy-examples/bank-renege.md), whose customers leave a long queue, and [A Stolen Card](ready-made-data-sets/payments-and-bets.md#a-stolen-card) |
| Call centre and support desk | [Callers Hang Up](ready-made-data-sets/queues-and-machines.md#callers-hang-up), [Urgent Tickets First](ready-made-data-sets/queues-and-machines.md#urgent-tickets-first) |
| Factory | [A Machine Slows as It Wears](ready-made-data-sets/queues-and-machines.md#a-machine-slows-as-it-wears), the easiest start, [Machine Shop](simpy-examples/machine-shop.md), a harder model |
| Transport | [Taxi Rides](ready-made-data-sets/stock-trips-and-traces.md#taxi-rides), [Gas Station Refueling](simpy-examples/gas-station-refueling.md) |

## Ready-Made Data Sets

Each of these is one short file that makes data for a table, a stream or a test. Copy the file, run it, then change it to your own data.

| Page | Entries |
| --- | --- |
| [Shops and Customers](ready-made-data-sets/shops-and-customers.md) | [Retail Records to Three Sinks](ready-made-data-sets/shops-and-customers.md#retail-records-to-three-sinks), [A Film Rental Store](ready-made-data-sets/shops-and-customers.md#a-film-rental-store), [Auctions and Bids](ready-made-data-sets/shops-and-customers.md#auctions-and-bids), [Orders with the Customer's Tier](ready-made-data-sets/shops-and-customers.md#orders-with-the-customers-tier), [Carts Paid or Abandoned](ready-made-data-sets/shops-and-customers.md#carts-paid-or-abandoned), [A Sign-Up Funnel](ready-made-data-sets/shops-and-customers.md#a-sign-up-funnel), [Customer Changes with Deletes](ready-made-data-sets/shops-and-customers.md#customer-changes-with-deletes) |
| [Payments and Bets](ready-made-data-sets/payments-and-bets.md) | [A Stolen Card](ready-made-data-sets/payments-and-bets.md#a-stolen-card), [Bets and Payouts](ready-made-data-sets/payments-and-bets.md#bets-and-payouts) |
| [Stock, Trips and Traces](ready-made-data-sets/stock-trips-and-traces.md) | [Stock Levels and Queries](ready-made-data-sets/stock-trips-and-traces.md#stock-levels-and-queries), [Taxi Rides](ready-made-data-sets/stock-trips-and-traces.md#taxi-rides), [Traces of Nested Spans](ready-made-data-sets/stock-trips-and-traces.md#traces-of-nested-spans) |
| [Training and Test Data](ready-made-data-sets/training-and-test-data.md) | [A Table for Group-By Tests](ready-made-data-sets/training-and-test-data.md#a-table-for-group-by-tests), [Messages and Reviews with Labels](ready-made-data-sets/training-and-test-data.md#messages-and-reviews-with-labels), [A Point-in-Time Training Set](ready-made-data-sets/training-and-test-data.md#a-point-in-time-training-set) |
| [Queues and Machines](ready-made-data-sets/queues-and-machines.md) | [Orders Wait for Busy Packers](ready-made-data-sets/queues-and-machines.md#orders-wait-for-busy-packers), [A Machine Slows as It Wears](ready-made-data-sets/queues-and-machines.md#a-machine-slows-as-it-wears), [Capacity Drops, the Queue Grows](ready-made-data-sets/queues-and-machines.md#capacity-drops-the-queue-grows), [Callers Hang Up](ready-made-data-sets/queues-and-machines.md#callers-hang-up), [Urgent Tickets First](ready-made-data-sets/queues-and-machines.md#urgent-tickets-first), [Audits and Follow-Ups](ready-made-data-sets/queues-and-machines.md#audits-and-follow-ups) |

## Complete Models

The same kind of shop each time, with another place for its records: the terminal, files or a service. `desflow examples get` downloads them. **For a larger model,** see [Complete Model](../learn/studies/complete-model.md), [Discover a Model](../build-a-model/build-from-your-data/discover-a-model.md), or one of the [SimPy Examples](simpy-examples/index.md).

| Example | What it covers |
| --- | --- |
| [Local Simulation](complete-models/local-simulation.md) | prints a shop's records to the terminal, with no service |
| [Kafka Digital Twin](complete-models/kafka-digital-twin.md) | sends records to Kafka and takes changes from Kafka while it runs |
| [Fast-Forward to Parquet](complete-models/fast-forward-to-parquet.md) | writes a week of orders to Parquet files in about 20 seconds |
| [Fast-Forward to Iceberg](complete-models/fast-forward-to-iceberg.md) | appends a day of orders to an Iceberg table |
| [PostgreSQL](complete-models/postgresql.md) | writes orders to PostgreSQL and takes updates from a table |
| [Redis](complete-models/redis.md) | writes orders to a Redis Stream and takes updates from a channel |
| [Parquet History, Kafka Live](complete-models/parquet-history-kafka-live.md) | writes ten minutes of history to Parquet, then goes live on Kafka |
| [Orders with Their Items](complete-models/orders-with-their-items.md) | orders and their line items, in two PostgreSQL tables |

## More Examples

[Projects Using desflow](projects-using-desflow.md) lists public projects that generate their data with desflow. The seven programs of SimPy's own documentation, each written in desflow, are in [SimPy Examples](simpy-examples/index.md).

`desflow examples list` prints the examples you can download, with the odctl profile of [External Services and Simulation Server](../get-started/local-services.md) each one needs. The ready-made data sets are not in the list: copy them from their page.

`desflow examples get NAME` downloads an example into the folder `NAME`, and prints the packages it needs and the command that runs it. [desflow examples](../cli/examples.md) lists its options. This gets the YAML form of one example:

```bash
desflow examples list
desflow examples get local --api yaml --dest work
```

The second command writes `work/local/yaml/local.yaml`. `pip install "desflow[all]"` installs the packages of every example at once.
