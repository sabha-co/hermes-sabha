"""The adapter inside a real Hermes gateway. Skipped where Hermes isn't installed; CI runs it against
several Hermes releases and fails on any skip, so a Hermes change to the hooks it uses shows up there."""

import asyncio
import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("gateway.platforms.base")

from gateway.config import Platform, PlatformConfig  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("hermes_sabha", ROOT / "__init__.py", submodule_search_locations=[str(ROOT)])
package = importlib.util.module_from_spec(spec)
sys.modules["hermes_sabha"] = package
spec.loader.exec_module(package)

from hermes_sabha import adapter as adapter_module  # noqa: E402
from hermes_sabha.replay import Replay  # noqa: E402

if "sabha" not in Platform._value2member_map_:
    Platform._add_pseudo_member("sabha")


class Api:
    """Sabha's API as the adapter calls it, recording what it was asked."""

    def __init__(self, download=b"file"):
        self.posts, self.files, self.downloads, self._download = [], [], [], download

    async def post_message(self, chat_id, html, parent_message_id=None, client_message_id=None):
        self.posts.append((chat_id, parent_message_id, html, client_message_id))
        return SimpleNamespace(id=str(100 + len(self.posts)))

    async def post_file(self, chat_id, path, filename=None, parent_message_id=None, client_message_id=None):
        self.files.append((chat_id, Path(path).name))
        return SimpleNamespace(id=str(200 + len(self.files)))

    async def download(self, url, *, max_bytes):
        self.downloads.append(url)
        if isinstance(self._download, Exception):
            raise self._download
        return self._download


def make_adapter(replay=None, api=None):
    adapter = adapter_module.SabhaAdapter(PlatformConfig(enabled=True, extra={"api_url": "x", "websocket_url": "y", "key": "z"}))
    adapter._replay, adapter._app_user_id, adapter._app_name = replay or Replay(None, "x"), "99", "Hermes"
    adapter._api = api or Api()
    adapter._is_sender_authorized = lambda *args, **kwargs: True

    async def no_context(*_):
        return None

    adapter._thread_context = no_context
    return adapter


def dm(event_id, message_id, text="first", attachment=None):
    return {"event": "message_created", "id": event_id, "reason": "mention", "app": {"user_id": 99},
            "user": {"id": 1, "name": "Alice", "role": "member"},
            "channel": {"id": 7, "type": "Direct", "members": 2},
            "message": {"id": message_id, "body": {"plain": text}, "attachment": attachment}}


def test_a_message_stays_open_until_its_turn_ends_and_a_restart_mid_turn_says_so_once(tmp_path):
    async def run():
        path = tmp_path / "replay.json"
        adapter = make_adapter(Replay(path, "x"))
        gates, seen = [asyncio.Event(), asyncio.Event()], []

        async def turn(event):
            n = len(seen)
            seen.append(event.text)
            await gates[min(n, 1)].wait()

        adapter.set_message_handler(turn)
        await adapter._on_event(dm("evt-1", 10, "first"))
        await asyncio.sleep(0.05)
        await adapter._on_event(dm("evt-2", 11, "second"))
        await asyncio.sleep(0.05)
        assert json.loads(path.read_text())["open"] == [["evt-1", "begun"], ["evt-2", "begun"]]

        restarted = make_adapter(Replay(path, "x"))
        turns = []

        async def never(event):
            turns.append(event.text)

        restarted.set_message_handler(never)
        for event_id, message_id in (("evt-1", 10), ("evt-2", 11)):
            await restarted._on_event(dm(event_id, message_id))
            restarted._replay.handled(None, None, None, event_id)
        await asyncio.sleep(0.1)
        assert turns == []
        assert [post[2] for post in restarted._api.posts] == [f"<p>{adapter_module.INTERRUPTED_NOTICE}</p>"]

        gates[0].set()
        await asyncio.sleep(0.2)
        assert (adapter._replay.state("evt-1"), adapter._replay.after()) == ("done", "evt-1")
        gates[1].set()
        await asyncio.sleep(0.2)
        assert adapter._replay.after() == "evt-2"

    asyncio.run(run())


def test_a_file_too_large_or_failing_to_download_reaches_the_agent_as_a_note():
    async def run(api, attachment):
        adapter, seen = make_adapter(api=api), []

        async def turn(event):
            seen.append(event)

        adapter.set_message_handler(turn)
        await adapter._on_event(dm("evt-1", 10, "@Hermes read this", attachment))
        await asyncio.sleep(0.1)
        return seen[0]

    big = {"url": "https://files.test/a", "filename": "huge.mov", "content_type": "video/mp4",
           "byte_size": adapter_module._inbound_limit() + 1}
    api = Api()
    event = asyncio.run(run(api, big))
    assert api.downloads == []
    assert "huge.mov is attached but is too large to read" in event.text
    assert event.media_urls == []

    small = {"url": "https://files.test/b", "filename": "notes.pdf", "content_type": "application/pdf", "byte_size": 10}
    event = asyncio.run(run(Api(download=OSError("gone")), small))
    assert "notes.pdf is attached but couldn't be downloaded" in event.text


def test_a_file_over_sabha_s_limit_is_refused_before_it_is_read(tmp_path):
    file = tmp_path / "dump.bin"
    with file.open("wb") as handle:
        handle.truncate(adapter_module.MAX_UPLOAD_BYTES + 1)
    adapter = make_adapter()
    result = asyncio.run(adapter.send_document("5", str(file)))
    assert not result.success
    assert "Sabha takes files up to 50 MB" in result.error
    assert adapter._api.files == []


def test_a_remote_image_is_uploaded_and_one_that_can_t_be_fetched_is_posted_as_its_link(tmp_path, monkeypatch):
    image = tmp_path / "chart.png"
    image.write_bytes(b"png")

    async def fetched(url, ext=".jpg", retries=2):
        return str(image)

    monkeypatch.setattr(adapter_module, "cache_image_from_url", fetched)
    adapter = make_adapter()
    assert asyncio.run(adapter.send_image("5", "https://cdn.test/chart.png")).success
    assert (adapter._api.files, adapter._api.posts) == ([("5", "chart.png")], [])

    async def refused(url, ext=".jpg", retries=2):
        raise ValueError("Blocked unsafe URL")

    monkeypatch.setattr(adapter_module, "cache_image_from_url", refused)
    adapter = make_adapter()
    assert asyncio.run(adapter.send_image("5", "http://10.0.0.1/chart.png")).success
    assert adapter._api.files == []
    assert "http://10.0.0.1/chart.png" in adapter._api.posts[0][2]
