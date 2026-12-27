"""The store type the loading lane example uses: a lane where the newest cart goes first."""

from desflow import StoreBase


class Lane(StoreBase):
    """A store that gives back the newest item, like carts standing nose to tail."""

    def _do_get(self, event):
        if self.items:
            event.succeed(self.items.pop())
