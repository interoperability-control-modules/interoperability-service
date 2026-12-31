"""How the real-platform matrix's paths are grouped into rounds (no driver stack needed: collection uses this).

A target fed by two sources at once holds whichever wrote last, so the paths of each kind run in rounds: a Latin
square over the four protocols pairs every target with a different source per round, and a round's paths run side
by side. Three rounds cover the twelve paths of a kind. ``sequential`` puts every path in a round of its own (with
every matrix bridge active from the start, the pre-2026-10-23 behaviour). The RTC agent's paths each run alone: a
control into it starts from a reset limit.
"""
from dataclasses import dataclass

import pytest

from presentation_service.testing.naming import PROTOCOLS
from presentation_service.testing.paths import KINDS, MatrixPath, rtc_paths

MODES = ('default', 'rtc')
# The (mode, path) pairs left after -k and other deselection (tests/conftest.py records them).
SELECTED = pytest.StashKey[set]()


@dataclass(frozen=True, eq=False)
class Round:
    """One round: its paths run together. Compared by identity, so each round's fixture instance runs it once."""
    mode: str
    index: int
    kind: str                       # telemetry | control | rtc
    paths: tuple[MatrixPath, ...]

    @property
    def id(self) -> str:
        return f'{self.mode}-r{self.index}'


def latin_square(kind: str) -> list[list[MatrixPath]]:
    n = len(PROTOCOLS)
    return [[MatrixPath(kind, PROTOCOLS[(i + shift) % n], PROTOCOLS[i]) for i in range(n)] for shift in range(1, n)]


def plan(mode: str, sequential: bool = False) -> list[Round]:
    """The rounds of a mode, in order: the device paths of each kind, then (rtc mode) the RTC agent's."""
    groups = []
    for kind in KINDS:
        if sequential:
            groups += [(kind, (MatrixPath(kind, s, d),)) for s in PROTOCOLS for d in PROTOCOLS if s != d]
        else:
            groups += [(kind, tuple(paths)) for paths in latin_square(kind)]
    if mode == 'rtc':
        groups += [('rtc', (path,)) for path in rtc_paths()]
    return [Round(mode, i, kind, paths) for i, (kind, paths) in enumerate(groups)]
