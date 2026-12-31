"""Single draws of a random sequence, made in blocks.

A call of a NumPy generator for one number costs more than most other work for a record,
and a block of numbers costs little more than one. Each class here gives exactly the
numbers that single calls would give. `end` puts the generator where single calls would
have left it, for a reader that takes the generator itself.
"""

from operator import length_hint
from types import SimpleNamespace
from typing import Any, Iterator, Optional

import numpy as np

from desflow.models.distributions import Distribution

# The first block is small, because many sequences of a short run give few numbers
_FIRST, _LARGEST = 16, 256

_WORDS = 2**32


class _Block:
    """Numbers drawn ahead of their use.

    Attributes:
        ahead: The numbers of the block that were not used yet.
    """

    def __init__(self, rng: np.random.Generator, ahead: bool = True):
        """
        Args:
            rng: The generator, which nothing else may draw from before `end`.
            ahead: False to draw each number alone, for a generator that others use.
        """
        self.ahead: Iterator[Any] = iter(())
        self._rng = rng
        self._is_single = not ahead
        self._size = 0
        # The state of the generator before the block
        self._before: Optional[Any] = None

    def _draw(self, size: int) -> np.ndarray:
        raise NotImplementedError

    def _fill(self) -> None:
        """Draws the next block."""
        self._size = min(max(self._size * 2, _FIRST), _LARGEST)
        self._before = self._rng.bit_generator.state
        self.ahead = iter(self._draw(self._size).tolist())

    def end(self, for_good: bool = True) -> None:
        """Puts the generator behind the last number that was used.

        Args:
            for_good: Whether each number is drawn alone from now on.
        """
        self._is_single = self._is_single or for_good
        if self._before is None:
            return
        used = self._size - length_hint(self.ahead)
        self._rng.bit_generator.state = self._before
        if used:
            self._draw(used)
        self.ahead, self._before, self._size = iter(()), None, 0


class Integers(_Block):
    """Whole numbers of a generator, as `Generator.integers` gives them."""

    def _draw(self, size: int) -> np.ndarray:
        return self._rng.integers(0, _WORDS, size=size, dtype=np.uint32)

    def below(self, count: int) -> int:
        """`int(rng.integers(count))`: a whole number from 0 to `count - 1`.

        Args:
            count: How many numbers are possible.
        """
        if count == 1:
            return 0  # for which NumPy draws nothing
        if self._is_single or not 0 < count <= _WORDS:
            self.end(for_good=False)
            # As many as an int64 has do not fit into one, and give the same numbers
            kind = np.int64 if count < 2**63 else np.uint64
            return int(self._rng.integers(count, dtype=kind))
        while True:
            # The method of Lemire, with which NumPy makes a number from 32 random bits
            for word in self.ahead:
                product = word * count
                rest = product & 0xFFFFFFFF
                if rest >= count or rest >= (_WORDS - count) % count:
                    return product >> 32
            self._fill()


class Gaps(_Block):
    """Exponential times of a generator with a mean of 1. Times a mean, each is what
    `Generator.exponential` gives for that mean."""

    def _draw(self, size: int) -> np.ndarray:
        return self._rng.standard_exponential(size)

    def more(self) -> float:
        """The next time, when `ahead` has none."""
        if self._is_single:
            return self._rng.standard_exponential()
        self._fill()
        return next(self.ahead)


class Numbers(_Block):
    """Numbers of any distribution, as `Distribution.draw` gives them.

    A block holds for the parameters it was drawn with. After a change of them, or of the
    family, the first numbers are drawn alone, so parameters that change at each draw
    cost no blocks.
    """

    def __init__(self, rng: np.random.Generator, ahead: bool = True):
        """
        Args:
            rng: The generator, which nothing else may draw from before `end`.
            ahead: False to draw each number alone, for a generator that others use.
        """
        super().__init__(rng, ahead)
        self._family: Optional[Distribution] = None
        self._settings: Any = None
        # The parameters of the block, since a live configuration changes in place
        self._config: Any = None
        self._alone = 0

    def _draw(self, size: int) -> np.ndarray:
        assert self._family is not None and self._family.block is not None
        return self._family.block(self._config, self._rng, size)

    def next(self, family: Distribution, config: Any) -> Any:
        """The next number: what `family.draw(config, rng)` gives.

        Args:
            family: The distribution.
            config: Its parameters.
        """
        settings = family.settings(config)
        if family is self._family and settings == self._settings:
            for number in self.ahead:
                return number
        else:
            self.end(for_good=False)
            self._family, self._settings, self._alone = family, settings, 0
        if (
            self._is_single
            or self._alone < _FIRST
            or family.block is None
            # A std of 0 may give the mean itself, a whole number or not
            or getattr(config, "std", None) == 0
            # A histogram calls the generator twice for each number
            or getattr(config, "edges", None) is not None
        ):
            self._alone += 1
            return family.draw(config, self._rng)
        self._config = SimpleNamespace(
            **{name: getattr(config, name) for name in family.parameters}
        )
        self._fill()
        return next(self.ahead)
