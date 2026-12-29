"""ST-I10: A process that tries to interrupt itself. The plain SimPy program: from the SimPy test's program."""

from tests.known_cases import simpy_harness
from tests.known_cases.simpy_harness import arrival, go, new

HARNESS = simpy_harness  # the module that holds the harness state the test sets


def program():  # tests/test_interrupts.py test_interrupt_self: the self-interrupt raises RuntimeError, which the test catches
    env, log, L = new()

    def pem(k):
        try:
            env.active_process.interrupt()
        except RuntimeError:
            pass  # desflow goes on (model.yaml)
        else:
            raise AssertionError("SimPy did not refuse the interrupt")
        yield env.timeout(0)
        L(k, "pem", {"event_type": "done"})

    arrival(env, "a", pem, initial=1)
    return go(env, log)
