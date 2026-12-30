# SimPy Examples

SimPy's documentation ships seven example programs. Each page here takes one of them, and shows SimPy's code piece by piece, with the same piece in desflow beside it. If you know SimPy, this is a quick way to see what a model looks like in desflow. `desflow examples get` downloads each desflow version, and each is compared with SimPy's own output.

| Example | What it shows |
| --- | --- |
| [Bank Renege](bank-renege.md) | customers who wait too long at a counter go away |
| [Carwash](carwash.md) | a car keeps a washing machine while the wash runs |
| [Machine Shop](machine-shop.md) | machines break down, and a repair preempts the repairman's other jobs |
| [Movie Renege](movie-renege.md) | a film that sells out sends its queue away |
| [Gas Station Refueling](gas-station-refueling.md) | cars drain a tank that a tank truck refills |
| [Process Communication](process-communication.md) | messages through a store, one to one and broadcast |
| [Event Latency](event-latency.md) | each message reaches the receiver after a fixed delay |

## How to Read the Pages

Each page keeps the system of SimPy's example and changes two things that a reader would otherwise take for a difference in the model.

- **Times are seconds.** SimPy's times have no unit. desflow reads each time unit as one second. In Carwash, Machine Shop and Movie Renege, SimPy counts minutes, and each of its minutes is one second here. A run of 20 minutes in SimPy is a run of 20 seconds in desflow.
- **Numbers differ from SimPy's output.** desflow draws each random value from its own stream, named by the place where the value is used, such as `tasks.customer.patience`. A seed of 42 gives different numbers from SimPy's `random.seed(42)`. Each page shows SimPy's output beside the figures of the desflow run. The two have the same structure and different numbers.

The three versions of an example in desflow print the same records. Each record has `sim_ts`, the simulation time, and a key for the entity it belongs to. The statistics and the parameters that a live run can change are in the same stream, which SimPy's file does not have.

SimPy's code is shown with its licence notice. To compare a port of your own with its SimPy program, see [Check Your Port](../../reference/simpy/coming-from-simpy.md#check-your-port). [Coming from SimPy](../../reference/simpy/coming-from-simpy.md) maps each SimPy construct to its desflow form, and [SimPy Compatibility](../../reference/simpy/simpy-compatibility.md) lists what is supported.
