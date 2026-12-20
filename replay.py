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
what arrived while it was down. Saved state from another Sabha, or another app on it, is ignored:
every app that hears an event gets the same event id, so another app's handled ids would skip events
this one never answered.

A message Hermes answers is handled only once its turn ends, not when the gateway takes it: Hermes
runs a turn in the background, and a restart mid-turn would otherwise lose the message. Until then
``after`` stays before it, and events after it that are done are remembered, so a restart skips
them. A turn the previous process began and never finished comes back as ``interrupted``.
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
# Events past ``after`` waiting on a turn, and done ids it has passed. A turn that never reports
# its end can hold ``after`` back only this far.
MAX_OPEN = 200
MAX_RECENT = 500

BEGUN, DONE, INTERRUPTED = "begun", "done", "interrupted"


class Replay:
    def __init__(self, path: Optional[Path], server: str, clock: Callable[[], float] = time.time, *, app: str = ""):
        self._path, self._server, self._app, self._clock = path, server, app, clock
        self._positions: dict[str, dict[str, Any]] = {}
        self._since: Optional[int] = None
        self._last_event_id: Optional[str] = None
        # In arrival order: [event id, state, Hermes session, sequence it began at].
        self._open: list[list[Any]] = []
        self._recent: list[str] = []
        self._sequence = 0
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

    def state(self, event_id: Optional[str]) -> Optional[str]:
        """``done`` for an event already handled, ``begun`` while its turn runs, ``interrupted`` for a
        turn the previous process never finished; None for one not seen."""
        if not event_id:
            return None
        if event_id == self._last_event_id or event_id in self._recent:
            return DONE
        entry = self._entry(event_id)
        return entry[1] if entry else None

    def sequence(self) -> int:
        """Turns that begin after this point have a higher number."""
        return self._sequence

    def begin(self, event_id: Optional[str]) -> None:
        """Hermes is about to take this event as a turn; it stays unhandled until ``finished``."""
        if not event_id or self.state(event_id) == DONE:
            return
        self._sequence += 1
        entry = self._entry(event_id)
        if entry:
            entry[1:] = [BEGUN, None, self._sequence]
        else:
            self._open.append([event_id, BEGUN, None, self._sequence])
        self._save()

    def place(self, event_id: Optional[str], session: Any) -> None:
        """The Hermes session the turn landed in, known once the gateway has taken it."""
        entry = self._entry(event_id)
        if entry and entry[1] == BEGUN:
            entry[2] = session

    def finished(self, event_id: Optional[str]) -> None:
        entry = self._entry(event_id)
        if entry and entry[1] != DONE:
            entry[1] = DONE
            self._advance()
            self._save()

    def finished_through(self, session: Any, sequence: int) -> None:
        """A turn in ``session`` that started at ``sequence`` ended. Every message taken in that session
        before then ends with it: Hermes merged it into this turn, or dropped it for a newer one. A
        message taken after the turn started waits for a later one."""
        ended = [e for e in self._open if e[1] == BEGUN and e[2] == session and e[3] <= sequence]
        if ended:
            for entry in ended:
                entry[1] = DONE
            self._advance()
            self._save()

    def handled(self, stream_id: Any, epoch: Any, offset: Any, event_id: Optional[str] = None) -> None:
        """``event_id`` is set for an event Sabha keeps for the app, never for a command or click. One
        that ``begin`` took stays unhandled until its turn is ``finished``."""
        changed = False
        state = self.state(event_id)
        if event_id and state in (None, INTERRUPTED):
            # An interrupted turn is never run again: the gateway has told whoever asked.
            if state is None:
                self._open.append([event_id, DONE, None, 0])
            else:
                self._entry(event_id)[1] = DONE
            self._advance()
            changed = True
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

    def _entry(self, event_id: Optional[str]) -> Optional[list[Any]]:
        return next((e for e in self._open if e[0] == event_id), None)

    def _advance(self) -> None:
        """``after`` moves past every done event at the front; past the oldest when too many wait."""
        while self._open and (self._open[0][1] == DONE or len(self._open) > MAX_OPEN):
            event_id = self._open.pop(0)[0]
            if self._last_event_id:
                self._recent.append(self._last_event_id)
            self._last_event_id = event_id
        # Done events behind a running turn are skipped when a restart sends them again.
        del self._recent[:-MAX_RECENT]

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
        if not isinstance(saved, dict) or saved.get("server") != self._server or saved.get("app", "") != self._app:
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
        if isinstance(saved.get("open"), list):
            # A turn this process didn't begin can't end in it.
            self._open = [[e[0], DONE if e[1] == DONE else INTERRUPTED, None, 0] for e in saved["open"]
                          if isinstance(e, list) and len(e) == 2 and isinstance(e[0], str)]
        if isinstance(saved.get("recent"), list):
            self._recent = [i for i in saved["recent"] if isinstance(i, str)][-MAX_RECENT:]

    def _save(self) -> None:
        if self._path is None:
            return
        state = {"server": self._server, "app": self._app, "positions": self._positions,
                 "connected_at": int(self._clock())}
        if self._last_event_id:
            state["last_event_id"] = self._last_event_id
        if self._open:
            state["open"] = [e[:2] for e in self._open]
        if self._recent:
            state["recent"] = self._recent
        try:
            tmp = self._path.with_suffix(".tmp")
            tmp.write_text(json.dumps(state))
            os.replace(tmp, self._path)
        except OSError as exc:
            if not self._warned:
                self._warned = True
                logger.warning("Sabha: can't save replay state to %s (%s); a restart may miss events", self._path, exc)
