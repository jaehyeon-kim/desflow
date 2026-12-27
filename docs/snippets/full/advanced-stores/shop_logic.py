"""The container type of counted_bin.yaml."""

from desflow import ContainerBase


# --8<-- [start:counted-bin]
class CountedBin(ContainerBase):
    """A container that counts the puts it grants."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.restocks = 0

    def _do_put(self, event):
        granted = super()._do_put(event)
        if event.triggered:
            self.restocks += 1
            event.env.publish_telemetry("Shop.restocks", self.restocks)
        return granted


# --8<-- [end:counted-bin]
