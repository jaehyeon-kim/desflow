"""What each key and field does in a few words, from the YAML files beside this one."""

from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, Iterable


class Meanings:
    """The meanings of one page, by model and key.

    Args:
        name: The name of the YAML file.
    """

    def __init__(self, name: str) -> None:
        import yaml

        self.name = name
        self._found: Dict[str, Dict[str, str]] = yaml.safe_load(
            (Path(__file__).parent / name).read_text(encoding="utf-8")
        )

    def of(self, model: str, key: str) -> str:
        """What a key does.

        Args:
            model: The model that has the key.
            key: The key.

        Raises:
            KeyError: If the file has no meaning for it.
        """
        for group in (self._found.get(model) or {}, self._found["shared"]):
            if key in group:
                return group[key]
        raise KeyError(f"{self.name} has no meaning for {key} of {model}")

    def unused(self, models: Dict[str, Iterable[str]]) -> Dict[str, Any]:
        """The entries that name no key, by model.

        Args:
            models: The keys of each model of the page.
        """
        left = {
            model: sorted(set(keys or {}) - set(models.get(model, [])))
            for model, keys in self._found.items()
            if model != "shared"
        }
        return {model: keys for model, keys in left.items() if keys}


@lru_cache
def meanings(name: str) -> Meanings:
    """The meanings that a YAML file holds, read once.

    Args:
        name: The name of the file.
    """
    return Meanings(name)
