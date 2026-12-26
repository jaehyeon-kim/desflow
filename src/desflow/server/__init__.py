"""`desflow serve`: runs simulations from a browser or a REST API.

The package needs the `server` extra. `app.create_app()` builds everything; the pages
and the routes change state only through `services.py` and read through `views.py`.
`SecretStore` is for a secret store of your own.
"""

from desflow.server.secret_store import SecretInfo, SecretRequest, SecretStore

__all__ = ["SecretInfo", "SecretRequest", "SecretStore"]
