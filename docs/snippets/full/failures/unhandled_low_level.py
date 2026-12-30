"""When Nobody Handles It: orders packed after 12 seconds fail, and nobody catches the
failure. The first run stops at the first failure. The second goes on until the closing
event, which fails too.

Run it with: python unhandled_low_level.py
"""

from desflow import DynamicRealtimeEnvironment, TaskFailed


def pack(env):
    yield env.timeout(2)
    if env.now > 12:
        raise TaskFailed("pack", "after the cut-off")


def orders(env, when_done=()):
    """An order every 5 seconds. The functions of when_done run when its packing ends."""
    while True:
        yield env.timeout(5)
        packing = env.process(pack(env))
        packing.callbacks.extend(when_done)


def stop_at_first_failure():
    env = DynamicRealtimeEnvironment(factor=0)
    env.process(orders(env))
    try:
        env.run(until=60)
    except TaskFailed as failure:
        print(f"{failure.task} failed: {failure.reason}")
    env.teardown()


# --8<-- [start:continue]
def go_on(process):
    """A callback of the process: a failure that nobody handles does not stop the run."""
    if not process.ok:
        print(f"not handled: {process.value}")
        process.defused = True


# --8<-- [end:continue]


def stop_at_closing():
    env = DynamicRealtimeEnvironment(factor=0)
    env.process(orders(env, when_done=[go_on]))

    # --8<-- [start:stop-event]
    closing = env.event()

    def close(env):
        yield env.timeout(30)
        closing.fail(RuntimeError("5 boxes are missing"))

    env.process(close(env))
    try:
        env.run(until=closing)  # raises the exception the event failed with
    except RuntimeError as failure:
        print(f"closing failed: {failure}")
    # --8<-- [end:stop-event]
    env.teardown()


if __name__ == "__main__":
    stop_at_first_failure()
    stop_at_closing()
