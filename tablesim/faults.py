"""Fault injection used by the crash tests.

A hook raises :class:`SimulatedPowerLoss` at a named point.  Tests catch it,
call ``engine.simulate_power_loss()`` to discard unsynced bytes, and reopen.
"""

from __future__ import annotations

from typing import Dict

from .errors import SimulatedPowerLoss


class FaultPlan:
    def __init__(self, points: Dict[str, int] | None = None) -> None:
        # point -> occurrence (1-based) at which to die
        self.points = dict(points or {})
        self.seen: Dict[str, int] = {}

    def check(self, point: str, info=None) -> None:
        self.seen[point] = self.seen.get(point, 0) + 1
        if self.points.get(point) == self.seen[point]:
            raise SimulatedPowerLoss(point)


class NoFaults:
    def check(self, point: str, info=None) -> None:  # noqa: D401
        return None


def once(point: str) -> FaultPlan:
    return FaultPlan({point: 1})
