"""Where to resume Sabha's event stream after a reconnect or a gateway restart.

Sabha keeps each app's message, reaction and person events for 3 days. Subscribing with ``after``,
the id of the last one handled, gets everything after it, and anything older that never reached
the app; a laptop shut for the weekend is whole on Monday.

Sabha's socket is also AnyCable, which keeps a short history of each stream (100 events or 5
minutes by default), commands and clicks included. Every event carries its stream's ``epoch`` and ``offset``; after subscribing, a
``history`` request asks for everything after the last handled offset, or, for a stream with none
yet, since a time. A position advances only once Hermes has taken the event, so a replay starts
right after it and nothing is handled twice.

Positions are saved with the last moment the app was connected, so a restarted gateway asks for
what arrived while it was down. Saved state from another Sabha is ignored.
"""

from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path
from typing import Any, Callable, Optional

logger = logging.getLogger(__name__)

# Ask a little before the last known moment, for events in flight then.
OVERLAP_SECONDS = 5


class Replay:
    def __init__(self, path: Optional[Path], server: str, clock: Callable[[], float] = time.time):
        self._path, self._server, self._clock = path, server, clock
        self._positions: dict[str, dict[str, Any]] = {}
        self._since: Optional[int] = None
        self._last_event_id: Optional[str] = None
        self._warned = False
        self._load()

    def history(self) -> Optional[dict[str, Any]]:
        """The ``history`` request to send after subscribing, or None when there's nothing to ask."""
        if not self._positions and self._since is None:
            return None
        request: dict[str, Any] = {"streams": dict(self._positions)}
        if self._since is not None:
            request["since"] = self._since
        return request

    def after(self) -> Optional[str]:
        """The id of the last kept event handled, for the subscription's ``after``."""
        return self._last_event_id

    def subscribed(self) -> None:
        """A later reconnect asks from here for streams with no position yet."""
        self._since = int(self._clock()) - OVERLAP_SECONDS
        self._save()

    def handled(self, stream_id: Any, epoch: Any, offset: Any, event_id: Optional[str] = None) -> None:
        """``event_id`` is set for an event Sabha keeps for the app, never for a command or click."""
        changed = False
        if event_id and event_id != self._last_event_id:
            self._last_event_id, changed = event_id, True
        if isinstance(stream_id, str) and isinstance(epoch, str) and isinstance(offset, int):
            known = self._positions.get(stream_id)
            if known is None or known["epoch"] != epoch or offset > known["offset"]:
                self._positions[stream_id] = {"epoch": epoch, "offset": offset}
                changed = True
        if changed:
            self._save()

    def forget(self) -> None:
        """Sabha refused the positions: a stream's history expired and it started over at offset 1,
        so a saved offset was past its newest entry. Its new offsets count from scratch."""
        self._positions = {}
        self._save()

    def disconnected(self) -> None:
        """Records that the app was connected until now."""
        self._save()

    def _load(self) -> None:
        if self._path is None:
            return
        try:
            saved = json.loads(self._path.read_text())
        except FileNotFoundError:
            return
        except (OSError, ValueError) as exc:
            logger.warning("Sabha: ignoring unreadable replay state %s (%s)", self._path, exc)
            return
        if not isinstance(saved, dict) or saved.get("server") != self._server:
            return
        positions = saved.get("positions")
        if isinstance(positions, dict):
            self._positions = {stream: dict(p) for stream, p in positions.items()
                               if isinstance(p, dict) and isinstance(p.get("epoch"), str)
                               and isinstance(p.get("offset"), int)}
        if isinstance(saved.get("connected_at"), int):
            self._since = saved["connected_at"] - OVERLAP_SECONDS
        if isinstance(saved.get("last_event_id"), str):
            self._last_event_id = saved["last_event_id"]

    def _save(self) -> None:
        if self._path is None:
            return
        state = {"server": self._server, "positions": self._positions, "connected_at": int(self._clock())}
        if self._last_event_id:
            state["last_event_id"] = self._last_event_id
        try:
            tmp = self._path.with_suffix(".tmp")
            tmp.write_text(json.dumps(state))
            os.replace(tmp, self._path)
        except OSError as exc:
            if not self._warned:
                self._warned = True
                logger.warning("Sabha: can't save replay state to %s (%s); a restart may miss events", self._path, exc)
