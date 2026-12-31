"""Blocks the core of ``fieldbus-guard`` does not decode: alarms of Regin controllers. Reading only."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from fieldbus_guard import BLOCK_CODECS, EncodeError, Unknown

NORMAL, BLOCKED, ACKNOWLEDGED, RETURNED, ACTIVE = 1, 2, 3, 5, 7
STATUSES = {BLOCKED: "blocked", ACKNOWLEDGED: "acknowledged", RETURNED: "returned", ACTIVE: "active"}


class ReginAlarms:
    """One status word per alarm; its alarm point is the discrete input ``point_offset`` further.

    A status "active" whose point is 0 is an alarm without a class: the controller lists it and does not raise it.
    """

    name, writable, replaces = "regin-alarms@1", False, "all"
    params: Mapping[str, Any] = {
        "point_offset": lambda v: isinstance(v, int) and not isinstance(v, bool) and 0 <= v <= 65535,
        "states": lambda v: isinstance(v, dict) and set(v) == {"1", "2", "3", "5", "7"},
    }

    def length(self, params: Mapping[str, Any]) -> int | None:
        return None

    def encode(self, params: Mapping[str, Any], content: Any) -> dict[int, tuple[int, ...]]:
        raise EncodeError("alarms are not written")

    def decode(self, params: Mapping[str, Any], offset: int, raw: Sequence[int]) -> Any:
        return Unknown(tuple(raw))

    @staticmethod
    def sort(status: int, point: int | None) -> str | None:
        """List the alarm belongs to; None when there is nothing to say. A point that could not be read leaves the
        alarm among the active ones: hiding one would be worse."""
        if status == ACTIVE and point == 0:
            return "without_class"
        return None if status == NORMAL else STATUSES.get(status, "unknown")


CODECS = {**BLOCK_CODECS, ReginAlarms.name: ReginAlarms()}
