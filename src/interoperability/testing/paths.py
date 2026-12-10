"""The matrix's paths and options, importable without the driver stack (test modules parametrize over them).

A path is one direction of one kind between two parties: ``telemetry:SunSpec>DNP3`` carries the SunSpec device's
measurements to a DNP3 master, ``control:OpenFMB>2030.5`` an OpenFMB control profile to the 2030.5 DER client. The
24 paths between the four protocols come first, telemetry before control and each source in turn; with the RTC agent
as a fifth party, the four controls into it and the four telemetry paths out of it follow.
"""
from dataclasses import dataclass, field

from .naming import PROTOCOLS

KINDS = ('telemetry', 'control')
WRITERS = ('direct', 'resource_bridge')
OPENFMB_MODES = ('harness', 'bus')


@dataclass(frozen=True)
class MatrixPath:
    kind: str
    src: str
    dst: str

    @property
    def id(self) -> str:
        return f'{self.kind}:{self.src}>{self.dst}'

    def __str__(self) -> str:
        """The test id: ``telemetry-SunSpec-to-DNP3``, which ``pytest -k`` can select (it cannot take ``>``)."""
        return f'{self.kind}-{self.src}-to-{self.dst}'

    @property
    def rtc(self) -> bool:
        return 'RTC' in (self.src, self.dst)


@dataclass(frozen=True)
class MatrixOptions:
    """Who writes and how OpenFMB travels.

    ``writer``: ``direct``, the matrix resolves each chain (``lookup_scored`` hinted with the message's fields),
    executes it and writes the target interface itself; ``resource_bridge``, a ResourceBridgeAgent with one bridge per
    path does. ``openfmb``: ``harness``, the OpenFMB paths use the matrix's own chain execution and the MQTT proxy's
    codec; ``bus``, OpenFMB on the VOLTTRON bus: a MessageBusAdapter relays between the broker and the local bus and
    the Resource Bridge's bus ends translate (implies the ``resource_bridge`` writer). ``rtc`` adds the real-time
    control agent as a fifth party (needs ``bus``)."""
    writer: str = 'direct'
    openfmb: str = 'harness'
    rtc: bool = False

    def __post_init__(self):
        if self.openfmb not in OPENFMB_MODES:
            raise ValueError(f'openfmb must be one of {OPENFMB_MODES}, not {self.openfmb!r}')
        if self.writer not in WRITERS:
            raise ValueError(f'writer must be one of {WRITERS}, not {self.writer!r}')
        if self.openfmb == 'bus' and self.writer != 'resource_bridge':
            object.__setattr__(self, 'writer', 'resource_bridge')
        if self.rtc and self.openfmb != 'bus':
            raise ValueError('the RTC agent needs openfmb="bus" (the Resource Bridge bus ends carry the hub format)')

    @property
    def id(self) -> str:
        return f'{self.writer}-{self.openfmb}' + ('-rtc' if self.rtc else '')


def device_paths() -> list[MatrixPath]:
    """The 24 paths between the four protocols, in the matrix's order."""
    return [MatrixPath(kind, src, dst) for kind in KINDS for src in PROTOCOLS for dst in PROTOCOLS if src != dst]


def rtc_paths() -> list[MatrixPath]:
    """The eight paths of the RTC agent: a control into it from each protocol, then its telemetry to each."""
    return [MatrixPath('control', p, 'RTC') for p in PROTOCOLS] + [MatrixPath('telemetry', 'RTC', p) for p in PROTOCOLS]


def matrix_paths(rtc: bool = False) -> list[MatrixPath]:
    return device_paths() + (rtc_paths() if rtc else [])


@dataclass
class PathResult:
    """What one path did: whether the external party saw the stimulus, the chain's format path, a description, and the
    Resource Bridge report topic it went through (None when no bridge was involved or none reported)."""
    path: MatrixPath
    ok: bool
    via: list | str = '?'
    detail: str = ''
    report_topic: str | None = None
    seconds: float = 0.0
    error: BaseException | None = field(default=None, repr=False)

    def __bool__(self) -> bool:
        return self.ok

    def line(self) -> str:
        p = self.path
        via = '' if self.via == '?' else f' via {self.via}'
        return f'{"PASS" if self.ok else "FAIL"} {p.kind:9} {p.src:>7} -> {p.dst:<7}{via}  {self.detail}'
