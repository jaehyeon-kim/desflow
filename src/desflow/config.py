"""Settings shared by more than one module.

The names here are part of the YAML format and the builder's arguments, so a value
changes only with an Upgrading line in the Changelog.
"""

import logging

# The levels `simulation.log_level` and `desflow run --log-level` take, with the
# `logging` level each sets on the `desflow` logger
LOG_LEVELS = {
    "debug": logging.DEBUG,
    "info": logging.INFO,
    "warning": logging.WARNING,
    "error": logging.ERROR,
}

# How a resource orders the requests waiting for it. `fifo` serves the oldest first,
# `lifo` the newest first, and `priority` the lowest task priority first, oldest
# first among equal priorities.
QUEUE_ORDERS = ("fifo", "lifo", "priority")
DEFAULT_QUEUE_ORDER = "fifo"

# What a task does when it is interrupted or preempted: `resume` asks again for a
# unit it lost and serves the remaining time, `restart` does the same with a new
# service time, and `abandon` gives back every unit and ends the task. A plain
# interrupt leaves a granted unit with the task; a preemption takes it.
INTERRUPT_POLICIES = ("resume", "restart", "abandon")
UNHANDLED_FAILURE_POLICIES = ("stop", "continue")

# The built-in statistics levels, from none to every statistic. Each level publishes
# what the levels before it publish, and more.
STATS_LEVELS = ("none", "minimal", "basic", "typical", "all")
DEFAULT_STATS_LEVEL = "none"
# Simulation seconds between two publications of the built-in statistics.
DEFAULT_STATS_INTERVAL = 10.0

# The egress `when` value that makes a sink receive ground-truth records, and only
# those.
LABELS = "labels"
# The egress `when` value that makes a sink receive the event trace, and only that.
TRACE = "trace"

# How long a sink and its own process wait before each looks for something new, in
# real seconds: at first, and at most when nothing has come for a while.
SHORT_NAP = 0.0005
LONG_NAP = 0.02

# The shortest time a draw gives: the sampler raises a draw below it to it, so a
# time is never negative. A draw of 0 stays 0, as SimPy's `timeout(0)` does.
MIN_DELAY = 0
