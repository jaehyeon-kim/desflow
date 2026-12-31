import hashlib
from typing import Dict, List, Optional, Tuple, Union

import numpy as np

from desflow.config import MIN_DELAY
from desflow.core.draws import Gaps, Numbers
from desflow.models.distributions import DISTRIBUTIONS, get_distribution
from desflow.models.params import DistributionConfig


def stream_key(name: str) -> Tuple[int, ...]:
    """The key that names one random sequence: the eight 32-bit words of the SHA-256
    hash of its name.

    A name, not a short checksum, picks the sequence, so two different names share a
    sequence only if their hashes collide, which does not happen in practice. The
    distributions of a `Sampler` and the generators of a blueprint both use it.

    Args:
        name: The name of the sequence, such as `arrival.orders`.

    Returns:
        Tuple[int, ...]: The key, for `SeedSequence(spawn_key=...)`.
    """
    digest = hashlib.sha256(name.encode()).digest()
    return tuple(int(word) for word in np.frombuffer(digest, "<u4"))


class Sampler:
    """
    Generates random numbers based on live `DistributionConfig` objects.

    The Sampler evaluates the configuration *at the exact moment* it is called.
    This allows the simulation to dynamically respond to external parameter changes.

    Each distribution draws from a random sequence of its own, made from the run's
    seed and the distribution's registry path without the sim id (`arrival.orders`,
    `service.packing`): `SeedSequence(seed, spawn_key=stream_key(path))`. Adding
    an arrival therefore leaves every other distribution's draws unchanged, so two
    versions of a model run with one seed draw the same numbers for every
    distribution they share (common random numbers).

    Attributes:
        rng (Optional[np.random.Generator]): The run's main generator, for draws in
            your own code. Distributions do not draw from it, so adding one does
            not change these draws either. None when nothing is drawn at random.
        seed (Optional[int]): The seed the sequences come from, or None.
    """

    def __init__(
        self, rng: Optional[np.random.Generator] = None, *, seed: Optional[int] = None
    ):
        """
        Initializes the Sampler.

        With neither `rng` nor `seed`, nothing is drawn at random: each sample is
        the distribution's mean (for `truncated_normal`, its mean or `low`, whichever
        is higher).

        Args:
            rng: A seeded NumPy generator, such as `np.random.default_rng(42)`. Its
                seed gives each distribution its sequence, so `Sampler(rng=
                np.random.default_rng(42))` draws the same numbers as
                `Sampler(seed=42)`, and the generator itself stays the run's main
                generator.
            seed: The run's seed, instead of `rng`.

        Raises:
            ValueError: If both `rng` and `seed` are given.
        """
        if rng is not None and seed is not None:
            raise ValueError("give rng or seed, not both")
        if seed is not None:
            rng = np.random.default_rng(seed)
        self.rng = rng
        self._seed_sequence: Optional[np.random.SeedSequence] = None
        if rng is not None:
            sequence = rng.bit_generator.seed_seq
            if isinstance(sequence, np.random.SeedSequence):
                self._seed_sequence = sequence
        self.seed: Optional[int] = (
            None if self._seed_sequence is None else self._seed_sequence.entropy  # type: ignore[assignment]
        )
        self._generators: Dict[str, np.random.Generator] = {}
        # The exponential times drawn ahead, of each sequence that only `sample` reads
        self._gaps: Dict[str, Gaps] = {}
        # The same for a sequence whose first draw was of another family
        self._numbers: Dict[str, Numbers] = {}

    def generator(self, name: str) -> Optional[np.random.Generator]:
        """
        Returns the random sequence called `name`, made from the run's seed.

        Distributions use their registry path without the sim id, and probability
        routing uses `route.<task>`. Your own code can take a sequence of its own
        the same way, so its draws do not shift when the model changes.

        Args:
            name: The sequence's name.

        Returns:
            Optional[np.random.Generator]: The same generator for the same name every
                time; None when the sampler draws nothing at random. A sampler made
                from a generator without a seed sequence returns that generator.
        """
        ahead = self._gaps.pop(name, None) or self._numbers.pop(name, None)
        if ahead is not None:
            ahead.end()  # the caller draws from the generator itself
        return self._generator(name)

    def _generator(self, name: str) -> Optional[np.random.Generator]:
        """The generator of a sequence, wherever its draws ahead have left it."""
        if self._seed_sequence is None:
            return self.rng
        generator = self._generators.get(name)
        if generator is None:
            base = self._seed_sequence
            sequence = np.random.SeedSequence(
                base.entropy,
                spawn_key=tuple(base.spawn_key) + stream_key(name),
                pool_size=base.pool_size,
            )
            generator = np.random.default_rng(sequence)
            self._generators[name] = generator
        return generator

    @property
    def streams(self) -> List[str]:
        """
        The names of the random sequences drawn from so far, sorted.

        Two runs that compare designs with common random numbers should list the
        same names; a name only one lists is a sequence the other never used.
        """
        return sorted(self._generators)

    def sample(
        self, config: DistributionConfig, min_delay: float = MIN_DELAY
    ) -> Union[int, float]:
        """
        Draws a random sample using the current parameters in the provided config.

        A config the registry has registered draws from its own sequence; one built
        by hand and never registered draws from `rng`.

        Args:
            config (DistributionConfig): The live configuration object retrieved from the Registry.
            min_delay (float): The smallest value returned.

        Returns:
            Union[int, float]: A sampled time duration (e.g., arrival gap or service time),
                   an integer when the config holds integers and its draw is one.
                   Returns `min_delay` if the sample is smaller than `min_delay`.
                   A std of 0 gives the mean every time. While an incident
                   multiplies the times of this distribution, the sample is the draw
                   times its factor, so the draws themselves stay the same.

        Raises:
            ValueError: If the `dist` type string is not supported.
        """
        if config.dist == "exponential" and config.factor == 1:
            # The usual gap between arrivals, drawn for every entity. The same draw as
            # below, without the calls around it
            gaps = self._gaps.get(config.stream)  # type: ignore[arg-type]
            if gaps is not None:
                for unit in gaps.ahead:
                    break
                else:
                    unit = gaps.more()
                gap = unit * (1.0 / config.rate)  # type: ignore[operator]
                return gap if gap > min_delay else min_delay
        # The parameters were checked by DistributionConfig and by the registry on
        # every live update, so the ones each family uses are set and in range.
        family = DISTRIBUTIONS.get(config.dist) or get_distribution(config.dist)  # type: ignore[arg-type]
        rng = self.rng
        if rng is None:
            drawn = family.fixed(config)
        elif not family.random:
            drawn = family.draw(config, rng)
        else:
            stream = config.stream
            numbers = self._numbers.get(stream)  # type: ignore[arg-type]
            if stream is not None and numbers is None:
                gaps = self._gaps.get(stream)
                if gaps is not None:
                    gaps.end(for_good=False)
                elif self._seed_sequence is not None and stream not in self._generators:
                    # The first draw, so nobody else has the generator
                    if config.dist == "exponential":
                        self._gaps[stream] = Gaps(self._generator(stream))  # type: ignore[arg-type]
                    elif family.block is not None and config.edges is None:
                        numbers = Numbers(self._generator(stream))  # type: ignore[arg-type]
                        self._numbers[stream] = numbers
                rng = self._generator(stream)
            if numbers is not None:
                drawn = numbers.next(family, config)
            else:
                drawn = family.draw(config, rng)  # type: ignore[arg-type]
        factor = config.factor
        if factor != 1:
            drawn = max(min_delay, drawn) * factor
        return drawn if drawn > min_delay else min_delay
