"""Evaluates the value generators of a run.

One `ValueRuntime` serves a run. It holds what the generators share: the seed their
random sequences come from, the counters of `sequence`, the values a task's
`vars_once` gave to each entity, the values a `unique` generator has given, and the
position in the rows of a `row` generator. `SimulationContext._build` creates it, so
every run starts with fresh state.
"""

import copy
import datetime as dt
import decimal
import logging
from contextlib import contextmanager
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    FrozenSet,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
    Type,
    TypeVar,
    Union,
)

import numpy as np
from simpy.core import StopSimulation

from desflow.config import MIN_DELAY
from desflow.models.distributions import get_distribution
from desflow.core.draws import Integers, Numbers
from desflow.core.expressions import ANY_NAME, Expression, Scope, reads_little
from desflow.core.sampler import stream_key
from desflow.values.models import (
    Aggregate,
    Attr,
    Boolean,
    Entity,
    Expr,
    Fake,
    Format,
    FormatTime,
    Integer,
    Literal_,
    Lookup,
    Lower,
    Normal,
    Now,
    Object,
    OneOf,
    Param,
    Previous,
    Row,
    Sequence,
    Switch,
    Uniform,
    Upper,
    Upstream,
    Uuid,
    ValueGenerationError,
    Var,
    Wave,
    Weighted,
    When,
    Gen,
    _Arithmetic,
    _is_number,
    _small_numbers,
    fake_methods,
    part_of,
)

if TYPE_CHECKING:
    from desflow.builder.flow import LiveScope

logger = logging.getLogger(__name__)

# How many draws a `unique` generator makes before it reports that its values ran out
_UNIQUE_TRIES = 1000

# The generators whose value is fixed by the names, attributes and run state they
# read: they draw nothing, count nothing and read no row
_FIXED_KINDS = (
    Aggregate,
    Attr,
    Entity,
    Expr,
    Format,
    FormatTime,
    Literal_,
    Lower,
    Now,
    Object,
    Param,
    Previous,
    Switch,
    Upper,
    Upstream,
    Var,
    Wave,
    When,
    _Arithmetic,
)

# Added to the INFO line of a dropped start that had already taken its `get` item
_CONSUMED = "; the get item of each of them was consumed"

# How many draws a `distinct` lookup makes before it counts the rows left
_DISTINCT_TRIES = 50

# The rows a task keeps when its `history` is not set
DEFAULT_HISTORY = 1_000_000


# The generators whose value does not depend on the scope they are evaluated in, as
# long as their arguments do not either
_SCOPELESS_KINDS = (
    Boolean,
    Integer,
    Literal_,
    Lookup,
    Normal,
    Now,
    Object,
    OneOf,
    Sequence,
    Uniform,
    Uuid,
    Weighted,
)

# Those, and the generators that read what a task with vars has when it starts
_LITTLE_KINDS = (*_SCOPELESS_KINDS, Attr, Entity, Expr, Var)

# How many generators and templates a run keeps prepared. A model has far fewer, but a
# task function that makes a new `Template` at each call would add to them for ever, so
# past this number the run starts again with none.
_MOST_PREPARED = 10_000

_Ahead = TypeVar("_Ahead", Integers, Numbers)

# The types of a value that is plain already
SCALAR_TYPES = frozenset((str, int, float, bool, type(None)))


def values_read_little(value: Any) -> bool:
    """Whether the generators of a value read nothing of a scope but the vars, the
    attributes and the key of the entity, the registry and the time.

    Args:
        value: Anything that holds generators.
    """
    from desflow.values.check import generators_in

    return all(
        isinstance(node, _LITTLE_KINDS)
        and node.omit_when is None
        and (not isinstance(node, Expr) or reads_little(node.parsed()))
        for _where, node in generators_in(value, (Gen,))
    )


class _Prepared:
    """What a run keeps about one generator or template it has met. It holds the
    object itself, so no other object takes its `id` while the entry is there."""

    __slots__ = (
        "node",
        "value",
        "draw",
        "scopeless",
        "reads_attributes_only",
        "has_unique",
        "unsure",
    )

    def __init__(self, node: Any, value: Any, draw: Any = None):
        self.node = node
        # The function that gives its value, with the modifiers such as `null_rate`
        self.value = value
        # The function of the generator alone
        self.draw = draw
        # For a template: whether it reads nothing of a scope, whether it reads nothing
        # but `attributes`, and whether a generator in it has `unique`
        self.scopeless = False
        self.reads_attributes_only = False
        self.has_unique = False
        # For a template: see `_unsure_fields`
        self.unsure: Optional[Tuple[str, ...]] = None


def _is_exact(value: Any) -> bool:
    """Whether a constant is a JSON value as it is: of exactly a plain type, and finite."""
    if type(value) is float:
        return value - value == 0.0
    return type(value) in SCALAR_TYPES


def gives_exact(node: Gen) -> bool:
    """Whether a generator draws from constants alone, never fails, and gives a value
    that `_is_exact` each time.

    Args:
        node: The generator.
    """
    if node.unique:
        return False
    if isinstance(node, Uniform):
        return _small_numbers(node.low, node.high) and node.low <= node.high
    if isinstance(node, Integer):
        first, last = node.bounds
        return type(first) is int and type(last) is int and first <= last
    if isinstance(node, OneOf):
        return all(_is_exact(choice) for choice in node.choices)
    return isinstance(node, Boolean) and _small_numbers(node.p) and 0 <= node.p <= 1


def _unsure_fields(payload: Any) -> Optional[Tuple[str, ...]]:
    """The fields of a template's payload whose value has to be looked at before it is
    written as it is. None when the whole payload has to be: it is not a flat mapping
    with ASCII names, or a field can be left out.

    Args:
        payload: The template's payload.
    """
    if type(payload) is not dict:
        return None
    unsure = []
    for key, value in payload.items():
        if type(key) is not str or not key.isascii():
            return None
        if isinstance(value, Gen):
            if value.omit_rate is not None or value.omit_when is not None:
                return None
            if not gives_exact(value):
                unsure.append(key)
        elif not _is_exact(value):
            return None
    return tuple(unsure)


def plain_value(value: Any) -> Any:
    """A generator's result as plain Python data, so every sink writes it as YAML or
    JSON does: NumPy numbers as int, float or bool, dates and times as ISO text.

    Args:
        value: What the generator gave.

    Returns:
        Any: The plain value.
    """
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, np.ndarray):
        return [plain_value(v) for v in value.tolist()]
    if isinstance(value, (dt.datetime, dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, dict):
        return {k: plain_value(v) for k, v in value.items()}
    if isinstance(value, set):
        return _sorted_items([plain_value(v) for v in value])
    if isinstance(value, (list, tuple)):
        return [plain_value(v) for v in value]
    return value


def _sorted_items(items: List[Any]) -> List[Any]:
    """The items of a set in an order that does not depend on the process: sorted
    when they compare, as they are when the set holds one kind of value, and by type
    name and then text when they do not. A set's own order follows the string hash
    seed, which differs from one process to the next."""
    try:
        return sorted(items)
    except TypeError:
        return sorted(items, key=lambda item: (type(item).__name__, repr(item)))


class RunStopped(BaseException):
    """A `row` with `on_end: stop` has used its last row: the run is ending, so the
    process that asked for the row ends without a record. It is not an `Exception`, so
    no handler for a failed task or a failed draw takes it."""


class UniqueRepeat(Exception):
    """A `unique` value that reads vars the caller draws again gave a value it has
    given before, so the caller draws those vars again and makes its values again.

    Attributes:
        node: The `unique` generator.
    """

    def __init__(self, node: Gen) -> None:
        super().__init__(node._path)
        self.node = node


class ValueRuntime:
    """The state the generators of one run share, and the means to evaluate them.

    Attributes:
        seed (Optional[int]): The seed every generator's random sequence comes from;
            None gives a different run each time.
        context: The `SimulationContext`, which `call` passes to a function and
            `sample` of a service draws through.
    """

    def __init__(
        self,
        seed: Optional[int],
        env: Any,
        sampler: Any = None,
        context: Any = None,
        live_scope: Optional["LiveScope"] = None,
        stop: Optional[Callable[[], None]] = None,
    ):
        """
        Args:
            seed: The run's seed, or None.
            env: The environment, for the simulation clock, its start and its zone.
            sampler: The run's `Sampler`, for `sample` of a service.
            context: The `SimulationContext`.
            live_scope: The run's `LiveScope`, for the scope a generator reads
                outside a task; None gives a scope of the environment alone.
            stop: Stops the run, for a replay whose rows end with `on_end: stop`;
                None stops the environment.
        """
        self.seed = seed
        self.env = env
        self.sampler = sampler
        self.context = context
        self._live = live_scope
        self._stop = stop
        # With no seed the sequences still differ from node to node
        self._entropy = seed if seed is not None else np.random.SeedSequence().entropy
        self._streams: Dict[str, np.random.Generator] = {}
        # The numbers drawn ahead, of each sequence that `_below` or `_numbers` reads
        self._ahead: Dict[str, Union[Integers, Numbers]] = {}
        self._counters: Dict[str, int] = {}
        self._free = 0
        from desflow.values.template import numbers_of

        # The keys of the unnamed templates, shared by every run of the context
        self._template_numbers = numbers_of(context)
        self._once: Dict[Any, Dict[str, Dict[str, Any]]] = {}
        self._seen: Dict[str, Set[str]] = {}
        self._fakers: Dict[str, Any] = {}
        self._rows: Dict[str, "_RowCursor"] = {}
        self._expressions: Dict[str, Expression] = {}
        # The finished payloads of the tasks that something looks up, by task
        self._kept: Dict[str, "_Rows"] = {}
        # The tasks whose last payload `previous` reads, and that payload by stream
        self._previous_tasks: Set[str] = set()
        self._last: Dict[Tuple[str, Any], Mapping[str, Any]] = {}
        # What each `repeat` being evaluated has drawn with `distinct`, innermost last
        self._frames: List[Dict[str, Set[int]]] = []
        # For each task whose start was refused for want of a row: when the first was
        # and how many there have been
        self._refused: Dict[str, List[Any]] = {}
        # While a task's finish step is tried: the vars it draws again on a repeat,
        # the `unique` values the try has given and the counts before it
        self._redrawn: Optional[FrozenSet[str]] = None
        self._try_seen: List[Tuple[str, str]] = []
        self._try_counters: Dict[str, int] = {}
        # The bare names each `unique` generator reads, and whether its value is fixed
        # by what it reads
        self._unique_reads: Dict[int, Set[str]] = {}
        self._unique_fixed: Dict[int, bool] = {}
        # The generators and templates met so far, by `id`
        self._prepared: Dict[int, _Prepared] = {}

    # ------------------------------------------------------------------ clock

    @property
    def zone(self) -> dt.tzinfo:
        """tzinfo: The run's time zone."""
        return self.env.zone

    def logical_time(self, seconds: float) -> dt.datetime:
        """The logical time `seconds` of simulation time after the start.

        Args:
            seconds: Seconds of simulation time.
        """
        start = self.env.start_datetime.astimezone(dt.timezone.utc)
        return (start + dt.timedelta(seconds=seconds)).astimezone(self.zone)

    def now_time(self) -> dt.datetime:
        """The logical time now."""
        return self.logical_time(self.env.now)

    def time_text(self, moment: dt.datetime) -> str:
        """A time as the text a record's `timestamp` has, in the run's zone.

        Args:
            moment: The time.
        """
        return moment.astimezone(self.zone).isoformat(timespec="milliseconds")

    def iso_time(self, offset: float) -> str:
        """The logical time now plus `offset` seconds, as the text of a timestamp.

        Args:
            offset: Seconds to add to the time now.
        """
        return self.time_text(self.logical_time(self.env.now + offset))

    # ----------------------------------------------------------------- random

    def rng(self, node: Gen, suffix: str = "") -> np.random.Generator:
        """The random sequence of a generator, made from the seed and the place of
        the generator in the file: `SeedSequence(seed, spawn_key=stream_key(place))`,
        the same key a `Sampler` uses for a distribution of that name.
        Adding or removing another field of a mapping leaves it unchanged; inserting a
        list item moves the streams of the items after it.

        Args:
            node: The generator, or the value, to act on.
            suffix: Text added to the place, to make a second stream for the same generator.
        """
        name = self._template_numbers.place(node._path) + suffix
        if name in self._ahead:
            self._ahead[name].end()  # the caller draws from the generator itself
        return self._generator(name)

    def _below(self, node: Gen) -> Callable[[int], int]:
        """The function that gives `int(rng(node).integers(count))` for a count, faster.

        Args:
            node: The generator.
        """
        return self._drawn_ahead(node, Integers).below

    def _numbers(self, node: Gen) -> Numbers:
        """The numbers of a distribution, from the sequence of a generator.

        Args:
            node: The generator.
        """
        return self._drawn_ahead(node, Numbers)

    def _drawn_ahead(self, node: Gen, kind: Type[_Ahead]) -> _Ahead:
        """What draws the sequence of a generator ahead. Only the first kind that reads a
        sequence draws ahead: with another one, or a reader of the generator itself,
        each number is drawn alone."""
        name = self._template_numbers.place(node._path)
        found = self._ahead.get(name)
        if type(found) is kind:
            return found
        if found is not None:
            found.end()
        is_new = name not in self._streams  # which `_generator` puts there
        made = kind(self._generator(name), ahead=is_new)
        self._ahead[name] = made
        return made

    def _generator(self, name: str) -> np.random.Generator:
        """The generator of a sequence, wherever its draws ahead have left it."""
        generator = self._streams.get(name)
        if generator is None:
            sequence = np.random.SeedSequence(self._entropy, spawn_key=stream_key(name))
            generator = np.random.default_rng(sequence)
            self._streams[name] = generator
        return generator

    def count(self, node: Gen) -> int:
        """How many times `node` has been asked for a count; the call counts.

        Args:
            node: The generator, or the value, to act on.
        """
        return self.counter(node)()

    def counter(self, node: Gen) -> Callable[[], int]:
        """The function that counts for `node`: each call gives how many came before it.

        Args:
            node: The generator, or the value, to act on.
        """
        path = node._path

        def count() -> int:
            counters = self._counters  # `unique_tries` replaces it
            done = counters.get(path, 0)
            counters[path] = done + 1
            return done

        return count

    def faker(self, node: Fake, locale: str) -> Any:
        """The Faker of a `fake` generator, seeded from the generator's own sequence.

        Args:
            node: The generator, or the value, to act on.
            locale: The Faker locale.
        """
        name = node._path
        faker = self._fakers.get(name)
        if faker is None:
            try:
                from faker import Faker
            except ImportError:
                raise node.fail(
                    "needs the Faker package; install it with "
                    "pip install 'desflow[fake]'"
                ) from None
            try:
                faker = Faker(locale)
            except (AttributeError, ValueError) as exc:
                raise node.fail(f"locale {locale!r} is not one Faker has: {exc}")
            faker.seed_instance(int(self.rng(node, "#fake").integers(2**32)))
            self._fakers[name] = faker
        return _FakerCall(faker, node)

    # ----------------------------------------------------------- evaluation

    def copy(self, value: Any) -> Any:
        """A mapping or list copied, so a payload never shares a var or an attribute
        with the entity.

        Args:
            value: The value.
        """
        if type(value) is dict and SCALAR_TYPES.issuperset(map(type, value.values())):
            return value.copy()
        return copy.deepcopy(value) if isinstance(value, (dict, list)) else value

    def condition(self, node: Gen, text: str, scope: Scope) -> bool:
        """Whether an expression written in a generator holds.

        Args:
            node: The generator, or the value, to act on.
            text: The expression.
            scope: What the expressions here read.
        """
        expression = self._expressions.get(text)
        if expression is None:
            expression = self._expressions[text] = Expression(text, names=ANY_NAME)
        try:
            return bool(expression.evaluate(scope))
        except ValueError as exc:
            raise node.fail(str(exc)) from None

    def omitted(self, node: Any, scope: Scope) -> bool:
        """Whether a mapping field is left out: its generator's `omit_rate` or
        `omit_when` says so. The field is not evaluated then.

        Args:
            node: The generator, or the value, to act on.
            scope: What the expressions here read.
        """
        if not isinstance(node, Gen):
            return False
        if node.omit_rate is not None:
            if self.rng(node, "#omit").random() < node.omit_rate:
                return True
        if node.omit_when is not None:
            return self.condition(node, node.omit_when, scope)
        return False

    def evaluate(self, node: Any, scope: Scope) -> Any:
        """The value of a node: a generator is evaluated, a mapping, a list and a tuple
        are walked (a tuple gives a list), and anything else is a constant.

        Args:
            node: The generator, or the value, to act on.
            scope: What the expressions here read.

        Raises:
            ValueGenerationError: If a generator cannot give a value. The message
                names the file, the line and the generator.
        """
        if type(node) in SCALAR_TYPES:
            return node
        if isinstance(node, Gen):
            found = self._prepared.get(id(node))
            return (found or self._prepare(node)).value(scope)
        if isinstance(node, dict):
            out: Dict[Any, Any] = {}
            for key, item in node.items():
                if not self.omitted(item, scope):
                    out[key] = self.evaluate(item, scope)
            return out
        if isinstance(node, (list, tuple)):
            return [self.evaluate(item, scope) for item in node]
        return node

    def draw_of(self, value: Any) -> Tuple[Callable[[Any], Any], bool]:
        """The function that gives what `evaluate` gives for a value that does not change
        during the run, and whether it reads nothing of a scope.

        Args:
            value: The generator, or the value that holds one.
        """
        from desflow.values.check import generators_in

        return self.reader(value), all(
            isinstance(node, _SCOPELESS_KINDS) and node.omit_when is None
            for _where, node in generators_in(value, (Gen,))
        )

    def reader(self, value: Any) -> Callable[[Any], Any]:
        """The function that gives the value of an argument or a payload that does not
        change during the run: `evaluate` with the walk over `value` done once.

        Args:
            value: The generator, mapping, list or constant.

        Returns:
            Callable[[Any], Any]: A function of the scope.
        """
        if type(value) in SCALAR_TYPES:
            return lambda _scope: value
        if isinstance(value, Gen):
            return self._prepare(value).value  # type: ignore[no-any-return]
        if isinstance(value, dict):
            return self.mapping(value)
        if isinstance(value, (list, tuple)):
            readers = [self.reader(item) for item in value]
            return lambda scope: [read(scope) for read in readers]
        return lambda _scope: value

    def mapping(self, fields: Mapping[Any, Any]) -> Callable[[Any], Dict[Any, Any]]:
        """The function that makes a mapping of generated values, each time a new one.

        Args:
            fields: The mapping, whose values may be generators.

        Returns:
            Callable[[Any], Dict[Any, Any]]: A function of the scope.
        """
        omitted = self.omitted
        # A constant is None in the third place and stands in the fourth
        parts = [
            (
                key,
                item
                if isinstance(item, Gen)
                and (item.omit_rate is not None or item.omit_when is not None)
                else None,
                None if type(item) in SCALAR_TYPES else self.reader(item),
                item,
            )
            for key, item in fields.items()
        ]
        if all(may_go is None for _, may_go, _, _ in parts):
            return self._filled(parts)

        def make(scope: Any) -> Dict[Any, Any]:
            out: Dict[Any, Any] = {}
            for key, may_go, read, item in parts:
                if may_go is None or not omitted(may_go, scope):
                    out[key] = item if read is None else read(scope)
            return out

        return make

    def _filled(self, parts: List[Tuple[Any, Any, Any, Any]]) -> Callable[[Any], Any]:
        """The function that makes a mapping with every key each time, written as one
        dictionary: `{key: constant, key: draw, ...}`. See `Gen.short`.

        Args:
            parts: The key, None, the function that reads the value, or None for a
                constant, and the item, of each entry.
        """
        entries: List[str] = []
        known: Dict[str, Any] = {}
        for at, (key, _, read, item) in enumerate(parts):
            short = None
            if isinstance(item, Gen) and not item.unique and item.null_rate is None:
                short = item.short(self)
            if short is not None:
                text, values = short
                # A prefix keeps them apart from the names of this function
                names = {name: f"short_{name}_{at}" for name in values}
                known.update((names[name], value) for name, value in values.items())
                text = text.format(**names)
            else:
                known[f"value_{at}"] = item if read is None else read
                text = f"value_{at}" if read is None else f"value_{at}(scope)"
            known[f"key_{at}"] = key
            entries.append(f"key_{at}: {text}")
        return eval(  # type: ignore[no-any-return]
            f"lambda scope: {{{', '.join(entries)}}}", known
        )

    def _keep(self, found: _Prepared) -> _Prepared:
        if len(self._prepared) >= _MOST_PREPARED:
            self._prepared.clear()
            self._unique_reads.clear()
            self._unique_fixed.clear()
        self._prepared[id(found.node)] = found
        return found

    def _prepare(self, node: Gen) -> _Prepared:
        """The functions that give a generator's value, made once for the run."""
        found = self._prepared.get(id(node))
        if found is not None:
            return found
        draw, plain = node.prepare(self)
        if node.unique:
            return self._keep(
                _Prepared(node, lambda scope: self._generate(node, scope), draw)
            )
        null_rate = node.null_rate
        if plain and null_rate is None:
            return self._keep(_Prepared(node, draw, draw))
        null = None if null_rate is None else self.rng(node, "#null").random

        def value(scope: Any) -> Any:
            if null is not None and null() < null_rate:
                return None
            try:
                made = draw(scope)
            except ArithmeticError as exc:
                raise node.fail(f"the result cannot be computed: {exc}") from None
            return made if type(made) in SCALAR_TYPES else plain_value(made)

        return self._keep(_Prepared(node, value, draw))

    def _prepare_template(self, template: Any) -> _Prepared:
        """The function that makes a template's payload, made once for the run."""
        from desflow.values.check import generators_in

        nodes = [
            node
            for place in (template.payload, template.vars, template.vars_once)
            for _where, node in generators_in(place, (Gen,))
        ]
        found = _Prepared(template, self.reader(template.payload))
        found.scopeless = not template.vars_once and all(
            isinstance(node, _SCOPELESS_KINDS) and node.omit_when is None
            for node in nodes
        )
        found.reads_attributes_only = not template.vars_once and all(
            isinstance(node, (*_SCOPELESS_KINDS, Attr)) and node.omit_when is None
            for node in nodes
        )
        found.unsure = _unsure_fields(template.payload)
        found.has_unique = any(
            node.unique for _where, node in generators_in(template.payload, (Gen,))
        )
        return self._keep(found)

    def template(self, template: Any) -> _Prepared:
        """What the run keeps about a template: its payload's function, whether it
        needs no scope and whether a generator in it has `unique`.

        Args:
            template: The `Template`.
        """
        found = self._prepared.get(id(template))
        if found is None:
            self._template_numbers.number(template)
            found = self._prepare_template(template)
        return found

    def has_unique(self, payload: Any) -> bool:
        """Whether a generator in a payload has `unique`.

        Args:
            payload: The payload, a `Template` or anything that holds generators.
        """
        from desflow.values.check import generators_in
        from desflow.values.template import Template

        if isinstance(payload, Template):
            return self.template(payload).has_unique
        return any(node.unique for _where, node in generators_in(payload, (Gen,)))

    def _draw(self, node: Gen, scope: Scope) -> Any:
        try:
            return self._prepare(node).draw(scope)
        except ArithmeticError as exc:
            raise node.fail(f"the result cannot be computed: {exc}") from None

    def _generate(self, node: Gen, scope: Scope) -> Any:
        """The value of a generator with `unique`."""
        if node.null_rate is not None:
            if self.rng(node, "#null").random() < node.null_rate:
                return None
        seen = self._seen.setdefault(node._path, set())
        if (
            self._redrawn is not None
            and self._reads(node) & self._redrawn
            and self._fixed(node)
        ):
            # The value is made from vars that the caller draws again on a repeat, and
            # draws nothing itself, so drawing it again here would give the same value
            value = plain_value(self._draw(node, scope))
            key = repr(value)
            if key in seen:
                raise UniqueRepeat(node)
            seen.add(key)
            self._try_seen.append((node._path, key))
            return value
        for _ in range(_UNIQUE_TRIES):
            value = plain_value(self._draw(node, scope))
            key = repr(value)
            if key not in seen:
                seen.add(key)
                if self._redrawn is not None:
                    self._try_seen.append((node._path, key))
                return value
        raise node.fail(
            f"unique: no new value in {_UNIQUE_TRIES} draws; it has given "
            f"{len(seen)} different values"
        )

    def _reads(self, node: Gen) -> Set[str]:
        """The bare names a `unique` generator reads, worked out once."""
        found = self._unique_reads.get(id(node))
        if found is None:
            from desflow.values.check import names_read

            found = self._unique_reads[id(node)] = names_read(node)
        return found

    def _fixed(self, node: Gen) -> bool:
        """Whether a `unique` generator's value is fixed by the names it reads: it and
        every generator under it draw nothing, count nothing and read no row, and no
        generator under it has a `null_rate` or `omit_rate`. Worked out once."""
        found = self._unique_fixed.get(id(node))
        if found is None:
            from desflow.values.check import generators_in

            found = self._unique_fixed[id(node)] = all(
                isinstance(inner, _FIXED_KINDS)
                and (
                    inner is node
                    or (inner.null_rate is None and inner.omit_rate is None)
                )
                for _where, inner in generators_in(node, (Gen,))
            )
        return found

    def unique_tries(self, names: Iterable[str], make: Callable[[], Any]) -> Any:
        """Calls `make` until no `unique` value that reads one of `names` repeats. A
        task's finish step calls it to draw its vars and make its payload.

        A `unique` generator that reads one of `names` and draws nothing itself raises
        `UniqueRepeat` on a repeat, in place of drawing again itself, which would give
        the same value. The try is then undone: the `unique` values it gave are
        forgotten and the counts of `sequence` are put back, and `make` runs again,
        drawing `names` again. Every other generator draws again. A `unique` generator
        that draws by itself draws again on its own, as outside a try.

        Args:
            names: The vars `make` draws again on each call.
            make: Draws the vars and makes the values.

        Returns:
            Any: What the first call of `make` with no repeat returned.

        Raises:
            ValueGenerationError: If no try in `_UNIQUE_TRIES` gives a new value, as a
                `unique` generator that draws again itself reports.
        """
        redrawn = frozenset(names)
        node: Optional[Gen] = None
        for _ in range(_UNIQUE_TRIES):
            self._redrawn, self._try_seen = redrawn, []
            self._try_counters = dict(self._counters)
            try:
                return make()
            except UniqueRepeat as repeat:
                node = repeat.node
                for path, key in self._try_seen:
                    self._seen[path].discard(key)
                self._counters = self._try_counters
            finally:
                self._redrawn, self._try_seen = None, []
        assert node is not None
        raise node.fail(
            f"unique: no new value in {_UNIQUE_TRIES} draws; it has given "
            f"{len(self._seen.get(node._path, ()))} different values"
        )

    def draw_service(self, node: Gen, service: str) -> Any:
        """One draw from a service's live distribution.

        Args:
            node: The generator, or the value, to act on.
            service: The name of the service.
        """
        if self.context is None or self.sampler is None:
            raise node.fail("there is no running simulation to draw a service from")
        try:
            config = self.env.registry.get_config(
                f"{self.context.sim_id}.service.{service}"
            )
        except KeyError:
            raise node.fail(f"'{service}' is not a service of this model") from None
        # The draw comes from this generator's own sequence, so it leaves the draws of
        # the service itself unchanged
        family = get_distribution(config.dist)
        value = max(MIN_DELAY, self._numbers(node).next(family, config))
        # Without an incident the value keeps its type, such as a whole number
        return value if config.factor == 1 else value * config.factor

    # ------------------------------------------------------------------ vars

    def once(
        self,
        task: str,
        key: Any,
        make: Callable[[], Dict[str, Any]],
    ) -> Dict[str, Any]:
        """The `vars_once` of a task for an entity: made on the first call and the
        same afterwards.

        Args:
            task: The name of the task.
            key: The key of the entity.
            make: Makes the values when none were kept.
        """
        kept = self._once.setdefault(key, {})
        values = kept.get(task)
        if values is None:
            values = make()
            kept[task] = values
        return values

    def forget(self, key: Any) -> None:
        """Drops the `vars_once` kept for an entity whose flow has ended, so a long
        run does not keep one entry for each entity it has seen.

        Args:
            key: The key of the entity.
        """
        self._once.pop(key, None)

    def evaluate_vars(
        self,
        specs: Dict[str, Any],
        scope: Scope,
        known: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Evaluates named values in order, each seeing the ones before it as a bare
        name; returns the new values.

        Args:
            specs: The vars to evaluate, in order, by name.
            scope: What the expressions here read.
            known: The names that already have values.
        """
        names = dict(known or {})
        made: Dict[str, Any] = {}
        inner = scope.with_names(names)
        for name, spec in specs.items():
            value = self.evaluate(spec, inner)
            names[name] = value
            made[name] = value
        return made

    def scope_of(
        self,
        entity: Any = None,
        names: Optional[Dict[str, Any]] = None,
        keyed: bool = False,
    ) -> Scope:
        """The scope generators read outside a task: the registry, the clock, and the
        attributes of `entity` when given.

        Args:
            entity: The entity whose attributes are read, or None.
            names: Bare names to add, by name.
            keyed: Whether `gen: entity` gives the key of `entity`. The places that
                make an entity's key and attributes leave it off.
        """
        attributes = {} if entity is None else entity.attributes
        key = entity.key if keyed and entity is not None else None
        if self._live is not None:
            return self._live.scope(None, attributes, names=names, entity=key)
        return Scope(
            attributes=attributes,
            registry=self.env.registry,
            now=self.env.now,
            names=names or {},
            entity=key,
            peek=self.env.peek,
        )

    def value(self, spec: Any, entity: Any = None) -> Any:
        """Evaluates a generator now, for a low-level script: a typed generator from
        `desflow.values.generator`, or any value that holds one.

        The generator is checked as a `Template` checks its payload, so a `row` file is
        read from the working folder and a generator that cannot work is refused. It
        takes its random stream from the first call, so call `value` with the same
        object each time: a `sequence` counts and a `unique` choice refuses on it.

        Args:
            spec: The generator, a mapping or list that holds one, or a constant.
            entity: The entity whose attributes `attr` reads, or None.

        Raises:
            ValueError: If `spec` is a mapping with a `gen` key, which would make a
                new generator on every call, or the check finds a problem.
        """
        from pathlib import Path

        from desflow.values.check import Place, check_value
        from desflow.values.template import bind

        if isinstance(spec, Mapping) and "gen" in spec:
            raise ValueError(
                "value takes a generator made with generator(...), not a mapping: "
                "make it once with generator({...}) and pass that object on each "
                "call, so a sequence counts and a unique choice refuses across calls"
            )
        self._free += 1
        bind(spec, ("value", self._free), overwrite=False)
        place = Place(in_task=True, base_dir=Path.cwd(), vars_known=False)
        problems = [
            f"{'.'.join(str(p) for p in path)}: {message}"
            for path, message in check_value(
                spec, ("value", self._free), set(), place, mapping_field=False
            )
        ]
        if problems:
            raise ValueError("; ".join(problems))
        return self.evaluate(spec, self.scope_of(entity, keyed=True))

    def render(
        self,
        template: Any,
        entity: Any = None,
        scope: Optional[Scope] = None,
        extras: Optional[Dict[str, Any]] = None,
        attributes: Optional[List[str]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Evaluates a `Template`: its `vars_once` once for the entity, its `vars`,
        then its payload, which must give a mapping or null.

        A null gives an event whose value is null, which a Kafka sink with
        `envelope` off writes as a tombstone.

        Args:
            template: The `Template`.
            entity: The entity whose attributes `attr` reads.
            scope: The scope of a running task, whose bare names the template's vars
                follow; without it a scope outside a task is made.
            extras: Fields written over the result.
            attributes: Names of entity attributes written over the result, read now.

        Returns:
            Optional[Dict[str, Any]]: The mapping, or None when the payload gave null.

        Raises:
            ValueGenerationError: If the payload gives something other than a mapping
                or null, or gives null while `extras` or `attributes` have fields to
                write over it.
        """
        ready = self.template(template)
        if scope is None and not ready.scopeless:
            scope = self.scope_of(entity, keyed=True)
        if template.vars_once or template.vars:
            if scope is None:
                scope = _NOTHING
            seen = scope
            known = dict(seen.names)
            if template.vars_once:
                once = self.once(
                    f"template:{template.key}",
                    getattr(entity, "key", None),
                    lambda: self.evaluate_vars(template.vars_once, seen, known),
                )
                known.update(once)
            if template.vars:
                known.update(self.evaluate_vars(template.vars, scope, known))
            scope = scope.with_names(known)
        result = ready.value(scope)
        if type(result) is dict:
            if extras:
                result.update(extras)
            if attributes:
                held = {} if entity is None else entity.attributes
                for name in attributes:
                    result[name] = held.get(name)
            return result
        located = getattr(template.payload, "_where", "")
        where = located or "the payload"
        if result is None and (extras or attributes):
            names = sorted({*(extras or {}), *(attributes or [])})
            # A blueprint's place has its file and line; a Builder template's place
            # is its name alone, and its fields come from `bind` or `BoundPayload`
            in_file = bool(located) and located != template.payload._path
            needs = (
                "id_field, item_field and attributes need a mapping"
                if in_file
                else "the fields and attributes written over it need a mapping"
            )
            raise ValueGenerationError(
                f"{where}: the payload gave null, so it has no field to write "
                f"{', '.join(names)} into ({needs})"
            )
        if result is None:
            return None
        raise ValueGenerationError(
            f"{where}: a payload must give a mapping or null, got {result!r}"
        )

    # ----------------------------------------------------- relationships

    def keep_rows(self, task: str, size: int, fixed: bool = False) -> None:
        """Has `task` keep the last `size` of its finished payloads, which `lookup` and
        `aggregate` read.

        Args:
            task: The name of the task.
            size: How many rows to keep.
            fixed: Whether nothing can change a payload after it is written, because a
                template makes a new one each time.
        """
        self._kept.setdefault(task, _Rows(size, fixed))

    def cells_of(self, node: Lookup) -> Optional[Tuple["_Rows", List[Any]]]:
        """The rows and the list of values that a plain `lookup` of one field draws
        from, or None when it needs `lookup`.

        Args:
            node: The generator.
        """
        rows, path = self._kept.get(node.task), node.path
        if (
            rows is None
            or not rows.fixed
            or path is None
            or "." in path
            or not _is_plain_lookup(node)
        ):
            return None
        return rows, rows.column(path)

    def keep_previous(self, task: str) -> None:
        """Has `task` keep its last finished payload for each stream, for `previous`.

        Args:
            task: The name of the task.
        """
        self._previous_tasks.add(task)

    def record(self, task: str, payload: Any, entity: Any) -> None:
        """Takes in the finished payload of a task, in the step its record is
        published. Only a mapping is kept, by reference.

        Args:
            task: The name of the task.
            payload: The payload that was published.
            entity: The entity the task ran for, whose stream `previous` follows.
        """
        rows = self._kept.get(task)
        read = task in self._previous_tasks
        if rows is None and not read:
            return
        if type(payload) is not dict and not isinstance(payload, Mapping):
            return
        if rows is not None:
            rows.add(payload)
        if read:
            self._last[(task, stream_of(entity))] = payload

    def keeps(self, task: str) -> bool:
        """Whether `record` keeps anything of a task's payloads.

        Args:
            task: The name of the task.
        """
        return task in self._kept or task in self._previous_tasks

    def ready(self, tasks: Any) -> bool:
        """Whether every task in `tasks` has a row.

        Args:
            tasks: Task names.

        Returns:
            bool: True when each task that keeps rows has at least one.
        """
        for task in tasks:
            rows = self._kept.get(task)
            if rows is not None and not rows:
                return False
        return True

    @property
    def refused(self) -> Mapping[str, Any]:
        """The starts that were refused and not yet noted, by task, as they are at any
        time."""
        return self._refused

    def refuse_start(
        self, task: str, waiting_for: Any, consumed_item: bool = False
    ) -> None:
        """Notes that a start of `task` was refused for want of a row.

        Args:
            task: The task that was not started.
            waiting_for: The tasks it looks up.
            consumed_item: Whether the dropped start had already taken its `get` item,
                which the INFO line then says is lost.
        """
        found = self._refused.get(task)
        if found is None:
            self._refused[task] = [self.env.now, 1, set(waiting_for), consumed_item]
        else:
            found[1] += 1
            found[2].update(waiting_for)
            found[3] = found[3] or consumed_item

    def report_refused(self) -> None:
        """Writes the INFO line for each task whose starts were all refused to the end
        of the run, so an empty task has its reason in the log."""
        for task, (since, dropped, waiting_for, consumed) in sorted(
            self._refused.items()
        ):
            logger.info(
                "task '%s' was not started from time %s to the end of the run at time "
                "%s, a wait of %s seconds of simulation time for a row of %s that "
                "never came; %d starts were dropped%s",
                task,
                since,
                self.env.now,
                self.env.now - since,
                ", ".join(sorted(waiting_for)),
                dropped,
                _CONSUMED if consumed else "",
            )
        self._refused.clear()

    def note_started(self, task: str, waiting_for: Any) -> None:
        """Writes the one INFO line about a task whose starts were refused, once it
        starts.

        Args:
            task: The task that starts.
            waiting_for: The tasks it looks up.
        """
        found = self._refused.pop(task, None)
        if found is not None:
            logger.info(
                "task '%s' was not started from time %s until time %s, a wait of %s "
                "seconds of simulation time for a row of %s; %d starts were dropped%s",
                task,
                found[0],
                self.env.now,
                self.env.now - found[0],
                ", ".join(sorted(waiting_for)),
                found[1],
                _CONSUMED if found[3] else "",
            )

    @contextmanager
    def distinct_frame(self) -> Iterator[None]:
        """Opens what a `repeat` is drawing without replacement: a `lookup` with
        `distinct` inside it does not give the same row twice until the `repeat` ends."""
        self._frames.append({})
        try:
            yield
        finally:
            self._frames.pop()

    def _rows_of(self, node: Any, task: str) -> "_Rows":
        rows = self._kept.get(task)
        if rows is None:
            raise node.fail(
                f"task '{task}' keeps no rows; a blueprint keeps them for a task a "
                "lookup or aggregate names, and a builder task asks for them with "
                "history="
            )
        return rows

    def lookup(self, node: Lookup, scope: Scope) -> Any:
        """The value of a `lookup`.

        Args:
            node: The generator.
            scope: What the expressions here read.

        Returns:
            Any: The value, as a copy.

        Raises:
            ValueError: If the task has no row, `distinct` stands outside a repeat or
                has no row left, or the path is not in the row.
        """
        rows = self._rows_of(node, node.task)
        if not len(rows):
            raise node.fail(f"task '{node.task}' has no finished row yet")
        used: Optional[Set[int]] = None
        if node.distinct:
            if not self._frames:
                raise node.fail(
                    "distinct draws without replacement within one repeat, so the "
                    "lookup stands inside a repeat"
                )
            used = self._frames[-1].setdefault(node._path, set())
        pool: _Pool = rows if node.latest_by is None else rows.latest(node.latest_by)
        if not len(pool):
            raise node.fail(
                f"no row of task '{node.task}' has the field '{node.latest_by}'"
            )
        seq, row = self._choose(node, pool, used)
        if used is not None:
            used.add(seq)
        try:
            return self.copy(part_of(row, node.path))
        except KeyError as exc:
            raise node.fail(f"task '{node.task}': {exc.args[0]}") from None

    def lookup_of(self, node: Lookup) -> Callable[[Any], Any]:
        """The function that gives the values of a `lookup`. A plain lookup, which draws a
        row at random over all the rows kept or over the newest row of each value, takes
        the short way.

        Args:
            node: The generator.

        Returns:
            Callable[[Any], Any]: A function of the scope.
        """
        return self._lookup_and_kind(node)[0]

    def _borrower(self, value: Any) -> Callable[[Any], Any]:
        """`reader` for a var that nothing but generators read. Each of them copies what
        it takes, so a row of the history needs no copy of its own.

        Args:
            value: The value of the var.

        Returns:
            Callable[[Any], Any]: A function of the scope.
        """
        if (
            type(value) is Lookup
            and _is_latest_lookup(value)
            and value.path is None
            and value.null_rate is None
            and not value.unique
        ):
            return self._latest_lookup(value, copies=False)
        return self.reader(value)

    def _lookup_and_kind(self, node: Lookup) -> Tuple[Callable[[Any], Any], bool]:
        """The function that gives the values of a `lookup`, and whether they are plain
        data already.

        Args:
            node: The generator.

        Returns:
            Tuple[Callable[[Any], Any], bool]: A function of the scope, and whether what
                it gives needs no `plain_value`.
        """
        if _is_latest_lookup(node):
            return self._latest_lookup(node), True
        return self._row_lookup(node), False

    def _row_lookup(self, node: Lookup) -> Callable[[Any], Any]:
        """`lookup_of` for any other lookup."""
        if not _is_plain_lookup(node):
            return lambda scope: self.lookup(node, scope)
        below, kept, copied = self._below(node), self._kept, self.copy
        task, path = node.task, node.path

        def draw(scope: Any) -> Any:
            rows = kept.get(task)
            if not rows:
                return self.lookup(node, scope)  # which raises the error
            row = rows.at(below(len(rows)))[1]
            try:
                return copied(part_of(row, path))
            except KeyError as exc:
                raise node.fail(f"task '{task}': {exc.args[0]}") from None

        if path is None or "." in path:
            return draw

        # The rows of a task are one object, and one list, for the whole run
        rows, entries = kept.get(task), []
        if rows is not None:
            entries = rows.entries

        def draw_field(scope: Any) -> Any:
            if not entries or rows is None:
                return self.lookup(node, scope)  # which raises the error
            start = rows.start
            row = entries[start + below(len(entries) - start)][1]
            value = row.get(path, _MISSING)
            if type(value) in SCALAR_TYPES:
                return value
            try:
                return copied(part_of(row, path))
            except KeyError as exc:
                raise node.fail(f"task '{task}': {exc.args[0]}") from None

        return draw_field

    def _latest_lookup(self, node: Lookup, copies: bool = True) -> Callable[[Any], Any]:
        """`lookup_of` for a row at random among the newest row of each value. Without
        `copies`, a row of plain values is the one of the history."""
        below, kept, copied = self._below(node), self._kept, self.copy
        task, path, by = node.task, node.path, node.latest_by
        assert by is not None
        found: List[Any] = []
        entries: Dict[Any, Tuple[int, Mapping[str, Any]]] = {}

        def draw(scope: Any) -> Any:
            nonlocal found, entries
            if not found:
                rows = kept.get(task)
                if not rows or not len(rows.latest(by)):
                    return self.lookup(node, scope)  # which raises the error
                # The same two objects for the whole run
                found, entries = rows.latest(by).held
            row = entries[found[below(len(found))]][1]
            if (
                path is None
                and type(row) is dict
                and SCALAR_TYPES.issuperset(map(type, row.values()))
            ):
                return row.copy() if copies else row
            try:
                return plain_value(copied(row if path is None else part_of(row, path)))
            except KeyError as exc:
                raise node.fail(f"task '{task}': {exc.args[0]}") from None

        return draw

    def _choose(
        self, node: Lookup, pool: "_Pool", used: Optional[Set[int]]
    ) -> Tuple[int, Mapping[str, Any]]:
        size = len(pool)
        at: Callable[[int], Tuple[int, Mapping[str, Any]]] = pool.at
        if isinstance(pool, _Latest) and (
            node.strategy != "random" or node.histogram is not None
        ):
            # The newest row of each value, oldest first by when it was written
            ordered = sorted((pool.at(i) for i in range(size)), key=lambda e: e[0])
            at = ordered.__getitem__
        if node.strategy != "random":
            order = range(size) if node.strategy == "first" else range(size - 1, -1, -1)
            for index in order:
                entry = at(index)
                if used is None or entry[0] not in used:
                    return entry
            raise node.fail(
                f"task '{node.task}' has no row left that this repeat has not drawn"
            )
        rng = self.rng(node)
        for _ in range(_DISTINCT_TRIES if used else 1):
            if node.histogram is not None:
                index = self._histogram_index(node, size, rng)
            else:
                index = int(rng.integers(size))
            entry = at(index)
            if used is None or entry[0] not in used:
                return entry
        left = [i for i in range(size) if at(i)[0] not in used]  # type: ignore[operator]
        if not left:
            raise node.fail(
                f"task '{node.task}' has no row left that this repeat has not drawn"
            )
        return at(left[int(rng.integers(len(left)))])

    @staticmethod
    def _histogram_index(node: Lookup, size: int, rng: np.random.Generator) -> int:
        """The index of a row: a bin by frequency, then a row of the bin.

        Args:
            node: The generator, which holds the bins.
            size: How many rows there are to draw from.
            rng: The generator's random stream.

        Returns:
            int: The index of the row, oldest first.
        """
        bins = node.histogram or []
        total = sum(b.bin for b in bins)
        edges, begin, share = [], 0, 0.0
        for item in bins:
            share += item.bin / total
            end = size if item is bins[-1] else int(round(share * size))
            edges.append((begin, end, item.frequency))
            begin = end
        open_bins = [(b, e, f) for b, e, f in edges if e > b and f > 0]
        if not open_bins:
            # Few rows and the bins that hold them have frequency 0: draw over all
            return int(rng.integers(size))
        weights = np.array([f for _, _, f in open_bins], dtype=float)
        low, high, _ = open_bins[
            int(rng.choice(len(open_bins), p=weights / weights.sum()))
        ]
        return low + int(rng.integers(high - low))

    def previous(self, node: Previous, scope: Scope) -> Any:
        """The value of a `previous`.

        Args:
            node: The generator.
            scope: What the expressions here read.

        Returns:
            Any: The value of the last record on the stream, or the default (null when
                none is written) when the stream has none yet.

        Raises:
            ValueError: If it is read outside a task or the path is not in the record.
        """
        task = scope.process.get("name")
        if task is None or scope.stream is None:
            raise node.fail("previous is read inside a task")
        row = self._last.get((task, scope.stream))
        if row is None:
            return self.evaluate(node.default, scope)
        try:
            return self.copy(part_of(row, node.path))
        except KeyError as exc:
            raise node.fail(
                f"the last record of task '{task}': {exc.args[0]}"
            ) from None

    def aggregate(self, node: Aggregate, scope: Scope) -> Any:
        """The value of an `aggregate`.

        Args:
            node: The generator.
            scope: What the expressions here read.

        Returns:
            Any: The mean, sum, minimum, maximum or count of the rows kept.

        Raises:
            ValueError: If `where` or the path cannot be read from a row, a value is not
                a number, or there is no row for a mean, minimum or maximum.
        """
        rows = self._rows_of(node, node.task)
        path = node.path
        if (
            node.where is None
            and path is not None
            and "." not in path
            and node.function != "count"
        ):
            first = max(
                rows.start, len(rows.entries) - (node.last or len(rows.entries))
            )
            try:
                cells = [row[path] for _, row in rows.entries[first:]]
            except KeyError:
                cells = []  # a field that a row lacks
            if cells and _REAL_TYPES.issuperset(map(type, cells)):
                # Newest first, as below, because the order can change a sum of floats
                cells.reverse()
                return self._reduce(node, cells)
        expression = None
        names: Dict[str, Any] = {}
        loops: Dict[str, Any] = {}
        reading = scope
        if node.where is not None:
            expression = self._expressions.get(node.where)
            if expression is None:
                expression = self._expressions[node.where] = Expression(
                    node.where, names=ANY_NAME
                )
            # A field of the row is read before any reserved name, such as `t`
            reading = scope._with(names=names, loops=loops)
        values: List[Any] = []
        for _, row in rows.newest():
            if expression is not None:
                names.clear()
                names.update(scope.names)
                names.update(row)
                loops.clear()
                loops.update(scope.loops)
                loops.update(row)
                try:
                    if not expression.evaluate(reading):
                        continue
                except ValueError as exc:
                    raise node.fail(f"where: {exc}") from None
            if node.function == "count":
                values.append(1)
            else:
                try:
                    values.append(part_of(row, node.path))
                except KeyError as exc:
                    raise node.fail(f"task '{node.task}': {exc.args[0]}") from None
            if len(values) == node.last:
                break
        return self._reduce(node, values)

    @staticmethod
    def _reduce(node: Aggregate, values: List[Any]) -> Any:
        if node.function == "count":
            return len(values)
        bad = (
            []
            if _REAL_TYPES.issuperset(map(type, values))
            else [v for v in values if not _is_number(v)]
        )
        if bad:
            raise node.fail(
                f"{node.path} must be a number in every row, got {bad[0]!r}"
            )
        if node.function == "sum":
            return sum(values)
        if not values:
            raise node.fail(
                f"{node.function} of no rows: task '{node.task}' has none to read"
            )
        if node.function == "mean":
            return sum(values) / len(values)
        return min(values) if node.function == "min" else max(values)

    # ------------------------------------------------------------------ rows

    def pick_row(self, node: Row, rows: List[Dict[str, Any]]) -> Dict[str, Any]:
        """The next row of a `row` generator.

        Args:
            node: The generator, or the value, to act on.
            rows: The rows of the file.
        """
        cursor = self._rows.get(node._path)
        if cursor is None:
            cursor = _RowCursor(len(rows))
            self._rows[node._path] = cursor
        rng = self.rng(node)
        if node.order == "random":
            if node.weight is None:
                return dict(rows[int(rng.integers(len(rows)))])
            # What `rng.choice(len(rows), p=weights)` does, with the sums made once
            shares = cursor.shares(node, rows)
            return dict(rows[int(shares.searchsorted(rng.random(), side="right"))])
        if cursor.position >= len(rows):
            if node.order != "circular":
                if node.on_end == "error":
                    raise node.fail(
                        f"the {len(rows)} rows of {node.file} ran out; set on_end "
                        "to loop or stop to say what happens then"
                    )
                if node.on_end == "stop":
                    if self._stop is None:
                        raise StopSimulation(None)
                    self._stop()
                    raise RunStopped()
            cursor.position = 0
            cursor.order = None
        if node.order == "shuffle":
            if cursor.order is None:
                cursor.order = [int(i) for i in rng.permutation(len(rows))]
            index = cursor.order[cursor.position]
        else:
            index = cursor.position
        cursor.position += 1
        return dict(rows[index])


def stream_of(entity: Any) -> Tuple[Any, ...]:
    """The stream `previous` follows for an entity.

    Args:
        entity: The entity a task runs for.

    Returns:
        Tuple[Any, ...]: The entity (its arrival and key) when its arrival has `count`
            or `keys`, which is one entity that repeats, otherwise the arrival.
    """
    if entity.loop is not None:
        return ("entity", entity.arrival, entity.key)
    return ("arrival", entity.arrival)


# The scope of a template that reads nothing of one
_NOTHING = Scope()

_MISSING = object()


class _Pool:
    """The rows a `lookup` draws from: a count and the entry (sequence number, row) at
    each index."""

    def __len__(self) -> int:  # pragma: no cover
        raise NotImplementedError

    def at(self, index: int) -> Tuple[int, Mapping[str, Any]]:  # pragma: no cover
        """The entry at an index, oldest first."""
        raise NotImplementedError


_REAL_TYPES = frozenset((int, float))


def _is_plain_lookup(node: Lookup) -> bool:
    """Whether a `lookup` draws a row at random over all the rows kept."""
    return not (
        node.distinct
        or node.latest_by is not None
        or node.histogram is not None
        or node.strategy != "random"
    )


def _is_latest_lookup(node: Lookup) -> bool:
    """Whether a `lookup` draws a row at random over the newest row of each value."""
    return node.latest_by is not None and not (
        node.distinct or node.histogram is not None or node.strategy != "random"
    )


class _Rows(_Pool):
    """The last rows of one task, oldest first, each with a sequence number."""

    def __init__(self, size: int, fixed: bool = False):
        self.size = size
        self.fixed = fixed
        # Per field that a `lookup` reads, its value in each entry of `entries`
        self._columns: Dict[str, List[Any]] = {}
        self.entries: List[Tuple[int, Mapping[str, Any]]] = []
        self.start = 0
        self._written = 0
        self._latest: Dict[str, "_Latest"] = {}

    def __len__(self) -> int:
        return len(self.entries) - self.start

    def at(self, index: int) -> Tuple[int, Mapping[str, Any]]:
        """The entry at an index, oldest first."""
        return self.entries[self.start + index]

    def __bool__(self) -> bool:
        return len(self.entries) > self.start

    def add(self, row: Mapping[str, Any]) -> None:
        """Adds a row as the newest, and drops the oldest past `size`."""
        entry = (self._written, row)
        self._written += 1
        self.entries.append(entry)
        for index in self._latest.values():
            index.add(entry)
        for field, cells in list(self._columns.items()):
            self._add_cell(field, cells, row)
        if len(self) > self.size:
            oldest = self.entries[self.start]
            self.start += 1
            for index in self._latest.values():
                index.drop(oldest)
            # Rows that left stay referenced until the list is cut, which happens when
            # they are an eighth of `size`, so at most 9/8 of `size` rows are held, or
            # one row over for a `size` below 8
            if self.start > max(self.size // 8, 1):
                del self.entries[: self.start]
                for cells in self._columns.values():
                    del cells[: self.start]
                self.start = 0

    def _add_cell(self, field: str, cells: List[Any], row: Mapping[str, Any]) -> None:
        """Adds a row's value to a column. A row without the field, or with a list or a
        mapping in it, ends the column: it stays empty, and `lookup` reads the rows."""
        value = row.get(field, _MISSING)
        if type(value) in SCALAR_TYPES:
            cells.append(value)
        else:
            cells.clear()
            del self._columns[field]

    def column(self, field: str) -> List[Any]:
        """The values of a field, one for each entry of `entries`, kept up to date from
        now on. A draw from it reads one list, and one from the rows reads two objects
        more, which lie far apart in memory. Empty when the rows have to be read.

        Args:
            field: The name of the field.
        """
        cells = self._columns.get(field)
        if cells is None:
            cells = self._columns[field] = []
            for _, row in self.entries:
                self._add_cell(field, cells, row)
                if field not in self._columns:
                    break
        return cells

    def newest(self) -> Iterator[Tuple[int, Mapping[str, Any]]]:
        """The entries, newest first."""
        for index in range(len(self.entries) - 1, self.start - 1, -1):
            yield self.entries[index]

    def latest(self, field: str) -> "_Latest":
        """The newest row for each value of `field`, kept up to date from now on."""
        found = self._latest.get(field)
        if found is None:
            found = self._latest[field] = _Latest(field)
            for index in range(len(self)):
                found.add(self.at(index))
        return found


class _Latest(_Pool):
    """The newest row for each value of a field. The oldest row kept is the only one
    that can leave, so a value goes when its newest row is the one that leaves."""

    def __init__(self, field: str):
        self.field = field
        self._by_value: Dict[Any, Tuple[int, Mapping[str, Any]]] = {}
        self._values: List[Any] = []
        self._position: Dict[Any, int] = {}

    def _key(self, row: Mapping[str, Any]) -> Any:
        value = row.get(self.field, _MISSING)
        if value is _MISSING:
            return _MISSING
        try:
            hash(value)
        except TypeError:
            return repr(value)
        return value

    def __len__(self) -> int:
        return len(self._values)

    @property
    def held(self) -> Tuple[List[Any], Dict[Any, Tuple[int, Mapping[str, Any]]]]:
        """The values, and the entry of each, which change as rows come and go."""
        return self._values, self._by_value

    def at(self, index: int) -> Tuple[int, Mapping[str, Any]]:
        """The entry at an index; the order is the order the values first appeared in,
        with a swap where a value left."""
        return self._by_value[self._values[index]]

    def add(self, entry: Tuple[int, Mapping[str, Any]]) -> None:
        """Takes in a new newest row."""
        key = self._key(entry[1])
        if key is _MISSING:
            return
        if key not in self._by_value:
            self._position[key] = len(self._values)
            self._values.append(key)
        self._by_value[key] = entry

    def drop(self, entry: Tuple[int, Mapping[str, Any]]) -> None:
        """Takes out the oldest row if it is the newest of its value."""
        key = self._key(entry[1])
        found = self._by_value.get(key)
        if found is None or found[0] != entry[0]:
            return
        del self._by_value[key]
        index = self._position.pop(key)
        last = self._values.pop()
        if index < len(self._values):
            self._values[index] = last
            self._position[last] = index


class _RowCursor:
    """Where a `row` generator is in its rows."""

    def __init__(self, size: int):
        self.size = size
        self.position = 0
        self.order: Optional[List[int]] = None
        self._shares: Optional[np.ndarray] = None

    def shares(self, node: Row, rows: List[Dict[str, Any]]) -> np.ndarray:
        """The probability of each row and those before it, from the weight column."""
        if self._shares is None:
            try:
                raw = np.array([float(r[node.weight]) for r in rows])  # type: ignore[index]
            except (KeyError, TypeError, ValueError) as exc:
                raise node.fail(
                    f"the weight column {node.weight!r} is missing or not a number "
                    f"in a row of {node.file}: {exc}"
                ) from None
            with np.errstate(over="ignore", invalid="ignore"):
                total = raw.sum()
            if (raw < 0).any() or not 0 < total < np.inf:
                raise node.fail(
                    f"the weights in {node.weight!r} must be 0 or more with a sum "
                    "above 0 that is not infinite"
                )
            shares = (raw / raw.sum()).cumsum()
            self._shares = shares / shares[-1]
        return self._shares


class _FakerCall:
    """A Faker that checks a method exists and gives plain data."""

    def __init__(self, faker: Any, node: Fake):
        self._faker = faker
        self._node = node

    def __getattr__(self, name: str) -> Callable[..., Any]:
        if name not in fake_methods(self._faker):
            raise self._node.fail(f"Faker has no method '{name}'")
        method = getattr(self._faker, name)

        def call(*args: Any, **kwargs: Any) -> Any:
            try:
                return plain_value(method(*args, **kwargs))
            except (TypeError, ValueError, AttributeError) as exc:
                raise self._node.fail(f"fake '{name}': {exc}") from None

        return call


__all__ = ["ValueRuntime", "ValueGenerationError"]
