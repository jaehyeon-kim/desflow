"""The resource class that logged_packers.yaml names. Keep the two files in one folder."""

from desflow import ResourceBase


# --8<-- [start:class]
class LoggedPackers(ResourceBase):
    """A resource that keeps how long each request waited before it was granted."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.waits = []

    def _do_put(self, request):
        super()._do_put(request)
        if request.triggered:  # the request was granted just now
            self.waits.append(self.env.now - request.time)


# --8<-- [end:class]


def packed(task_id, context):
    """The record of an order, with the wait that the class kept last."""
    waits = context.get_resource("packers").waits
    return {"event_type": "order_packed", "waited": waits[-1]}
