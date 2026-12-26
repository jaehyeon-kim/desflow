"""A secret store that reads one file for each secret, as Docker and Kubernetes mount
them: /run/secrets/<simulation>/<NAME>."""

import os
from pathlib import Path

from desflow.server import SecretRequest, SecretStore


class FolderSecrets(SecretStore):
    def __init__(self):
        self.folder = Path(os.environ.get("SECRETS_FOLDER", "/run/secrets"))

    def read(self, request: SecretRequest) -> dict[str, str]:
        folder = self.folder / request.simulation
        if not folder.is_dir():
            return {}  # this simulation has no secret
        # Most editors end a file with a newline, which is not part of the value
        return {
            file.name: file.read_text().rstrip("\n")
            for file in folder.iterdir()
            if file.is_file() and not file.name.startswith(".")
        }
