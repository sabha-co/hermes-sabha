"""``hermes sabha setup``: connect Hermes to a Sabha app in one line, with the
values the app's page in Sabha (Settings → Apps → API) gives: its URL, its
WebSocket URL and its key. Checks the key with Sabha before saving anything.

``hermes sabha doctor`` checks what would stop the gateway hearing or answering,
changing nothing. ``hermes sabha test`` does too, then waits for a message you
send the agent and for its answer, which shows the running gateway gets events
and replies.

The rules for those values are plain functions, so they're tested without
Hermes; checking the key and saving it only run inside Hermes."""

from __future__ import annotations

import argparse
import asyncio
import os
import re
import secrets
import sys
import time
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Optional
from urllib.parse import urlsplit, urlunsplit

APP_KEY = re.compile(r"\Asabha_app_[0-9a-f]{32}\Z")
USER_IDS = re.compile(r"\A\d+(,\d+)*\Z")
# On sabha.co a workspace is a numeric path prefix for the API, but the cable
# lives at the host's /cable and is told the workspace as `wid`.
SABHA_CO_WORKSPACE = re.compile(r"\A/(\d{7,})\Z")


class SetupError(ValueError):
    pass


def restart_command(system_unit: bool, user_unit: bool) -> str:
    """How to restart the gateway once the values are saved. Installed as a
    system-wide service (and not per user, which Hermes picks first), it only
    restarts as root."""
    return "sudo hermes gateway restart --system" if system_unit and not user_unit else "hermes gateway restart"


def workspace_url(url: str) -> str:
    """The workspace's URL from either it or its API base URL, as the app's
    page shows it. Empty when it isn't an http(s) URL."""
    try:
        parts = urlsplit(url.strip())
    except ValueError:
        return ""
    if parts.scheme not in ("http", "https") or not parts.netloc:
        return ""
    path = parts.path.rstrip("/")
    path = path.removesuffix("/api/v1")
    return urlunsplit((parts.scheme, parts.netloc, path, "", ""))


def cable_url(workspace: str) -> str:
    """The WebSocket URL a workspace's app page shows, when none is given."""
    parts = urlsplit(workspace)
    scheme = "wss" if parts.scheme == "https" else "ws"
    if (sabha_co := SABHA_CO_WORKSPACE.match(parts.path)):
        return urlunsplit((scheme, parts.netloc, "/cable", f"wid={sabha_co[1]}", ""))
    return urlunsplit((scheme, parts.netloc, f"{parts.path}/cable", "", ""))


def settings(url: str, key: str, cable: str | None = None, allowed_users: str | None = None) -> dict[str, str]:
    """What setup writes to Hermes's .env, or a SetupError saying what to fix."""
    workspace = workspace_url(url or "")
    if not workspace:
        raise SetupError(f"Not an http(s) URL: {url}" if url else "Pass --url with the URL from the app's page.")
    key = (key or "").strip()
    if not APP_KEY.match(key):
        raise SetupError("The app key should look like sabha_app_ followed by 32 hex characters.")
    if cable and urlsplit(cable.strip()).scheme not in ("ws", "wss"):
        raise SetupError(f"Not a ws(s) URL: {cable}")

    values = {"SABHA_API_URL": f"{workspace}/api/v1", "SABHA_WEBSOCKET_URL": (cable or "").strip() or cable_url(workspace),
              "SABHA_APP_KEY": key}
    if allowed_users:
        users = allowed_users.replace(" ", "")
        if not USER_IDS.match(users):
            raise SetupError("--allowed-users takes Sabha user ids, comma-separated, like 1,42.")
        values["SABHA_ALLOWED_USERS"] = users
    return values


# What the plugin does with each permission, and whether it can work at all without it.
PERMISSIONS_USED = (
    ("post", True, "it can't reply"),
    ("read_messages", False, "it won't see the thread it's answering in, and `test` can't find your message"),
    ("read_directory", False, "it can't tell a command run in a DM from one run in a channel"),
)


def permission_gaps(permissions: list[str]) -> list[tuple[bool, str]]:
    """Each permission the plugin uses that the key lacks: whether that stops it, and what's lost."""
    return [(stops, f"The key lacks {name}: {lost}. Add it on the app's page in Sabha.")
            for name, stops, lost in PERMISSIONS_USED if name not in permissions]


def catch_up_summary(saved: Any, server: str, app: str) -> str:
    """What the saved catch-up state means for the next start."""
    if not isinstance(saved, dict):
        return "No catch-up state saved yet: the gateway hasn't connected, or saved nothing."
    if saved.get("server") != server or saved.get("app", "") != app:
        return "The saved catch-up state is another app's or another Sabha's; the next start drops it."
    cut_short = sum(1 for entry in saved.get("open") or [] if isinstance(entry, list) and entry[1:2] == ["begun"])
    resume = f"resumes after event {saved['last_event_id']}" if saved.get("last_event_id") else "resumes from when it was last connected"
    return f"Catch-up state is this app's: the next start {resume}" + (
        f"; {cut_short} message(s) a restart cut short will be told to ask again." if cut_short else ".")


def test_token() -> str:
    """A word to send the agent that search finds, and nothing else matches."""
    return f"check{secrets.token_hex(4)}"


async def wait_for_answer(api: Any, token: str, app_id: str, since: str, deadline: float, *,
                          clock: Callable[[], float] = time.monotonic,
                          sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
                          every: float = 4.0) -> tuple[Optional[dict], Optional[dict]]:
    """The message carrying ``token`` sent after ``since``, and the app's first message after it in
    that channel or the message's thread. Either is None if it didn't come before ``deadline``."""
    asked = answer = None
    while clock() < deadline:
        if asked is None:
            found = [m for m in await api.search(token, after=since) if str((m.get("creator") or {}).get("id")) != app_id]
            asked = found[-1] if found else None
        if asked is not None:
            answer = await _answer_to(api, asked, app_id)
            if answer is not None:
                return asked, answer
        await sleep(every)
    return asked, answer


async def _answer_to(api: Any, asked: dict, app_id: str) -> Optional[dict]:
    """Looks the found message up again: a search hit carries no thread, and its thread appears once the
    agent replies in one."""
    message = await api.message(str(asked["id"]))
    places = [str(message["channel_id"])]
    if (message.get("replies") or {}).get("channel_id"):
        places.append(str(message["replies"]["channel_id"]))
    for channel_id in places:
        later = await api.messages(channel_id, limit=20, after=message["created_at"])
        mine = [m for m in later if str((m.get("creator") or {}).get("id")) == app_id and m.get("id") != asked["id"]]
        if mine:
            return mine[-1]
    return None


def refusal(status: int, api_url: str) -> str:
    """Why Sabha said no to the key check, and what to do about it."""
    if status == 401:
        return "Sabha doesn't know this key. Copy it again from the app's page, or fill in a new one there."
    if status == 404:
        return f"Nothing answers at {api_url}. Use the URL from the app's page in Sabha."
    return f"Sabha answered {status} at {api_url}."


def register_cli(parser: argparse.ArgumentParser) -> None:
    subs = parser.add_subparsers(dest="sabha_command")
    setup = subs.add_parser("setup", help="Connect a Sabha app: check its key with Sabha, then save it",
                            description="Takes what the app's API tab in Sabha shows. With no flags on a "
                                        "terminal, asks for each value instead.")
    setup.add_argument("--url", help="API base URL from the app's page (or the workspace URL)")
    setup.add_argument("--cable-url", help="WebSocket URL from the app's page (default: /cable on the same host)")
    setup.add_argument("--key", help="app key (sabha_app_…); defaults to $SABHA_APP_KEY")
    setup.add_argument("--allowed-users", help="Sabha user ids allowed to talk to the agent, comma-separated")
    setup.add_argument("--skip-verify", action="store_true", help="save without checking the key with Sabha")
    subs.add_parser("doctor", help="Check what would stop the gateway hearing or answering, changing nothing")
    test = subs.add_parser("test", help="Check, then wait for a message you send the agent and its answer",
                           description="Run with the gateway started. Changes nothing in Sabha; you send the message.")
    test.add_argument("--wait", type=int, default=120, help="seconds to wait for your message and the answer (default 120)")
    parser.set_defaults(func=dispatch)


def dispatch(args: argparse.Namespace) -> int:
    if args.sabha_command == "setup":
        return _setup(args)
    if args.sabha_command == "doctor":
        return 0 if _doctor() else 1
    if args.sabha_command == "test":
        return _test(args)
    print("Usage: hermes sabha setup|doctor|test", file=sys.stderr)
    return 2


def _doctor() -> Optional[tuple[dict[str, str], dict]]:
    """The saved values and who Sabha says the key is, once every check that stops the gateway passes."""
    try:
        values = settings(os.environ.get("SABHA_API_URL", ""), os.environ.get("SABHA_APP_KEY", ""),
                          os.environ.get("SABHA_WEBSOCKET_URL") or None)
    except SetupError as error:
        _fail(f"{error} Run hermes sabha setup.")
        return None
    print(f"✓ Settings saved for {values['SABHA_API_URL']}")

    me = _check_key(values)
    if me is None:
        return None
    ok = True
    for stops, line in permission_gaps(list(me.get("permissions") or [])):
        print(f"{'✗' if stops else '!'} {line}", file=sys.stderr if stops else sys.stdout)
        ok = ok and not stops

    socket = _socket_check(values["SABHA_WEBSOCKET_URL"], values["SABHA_APP_KEY"])
    if socket:
        _fail(f"The WebSocket at {values['SABHA_WEBSOCKET_URL']} {socket}")
        ok = False
    else:
        print(f"✓ The WebSocket at {values['SABHA_WEBSOCKET_URL']} lets the app in")

    print(f"· {catch_up_summary(_saved_catch_up(), values['SABHA_API_URL'], str(me.get('id', '')))}")
    return (values, me) if ok else None


def _check_key(values: dict[str, str]) -> Optional[dict]:
    """Who Sabha says the key is, or None once it has said why not."""
    import aiohttp

    from .api import SabhaApiError

    try:
        me = _me(values["SABHA_API_URL"], values["SABHA_APP_KEY"])
    except SabhaApiError as error:
        _fail(refusal(error.status, values["SABHA_API_URL"]))
        return None
    except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as error:
        _fail(f"Couldn't reach Sabha at {values['SABHA_API_URL']}: {error}")
        return None
    workspace = (me.get("workspace") or {}).get("name")
    print(f'✓ Sabha knows this key: app "{me.get("name")}" (id {me.get("id")})' + (f" in {workspace}" if workspace else ""))
    return me


def _test(args: argparse.Namespace) -> int:
    checked = _doctor()
    if not checked:
        return 1
    values, me = checked
    token, wait = test_token(), max(10, min(args.wait, 600))
    print(f'\nWith the gateway running, DM "{me.get("name")}" in Sabha, or mention it in a channel it\'s in, '
          f"with:\n\n    {token}\n\nWaiting up to {wait}s for your message and its answer…")
    since = datetime.now(timezone.utc).isoformat(timespec="seconds")
    started = time.monotonic()
    asked, answer = _run_with_api(values, lambda api: wait_for_answer(api, token, str(me.get("id")), since, started + wait))
    if answer:
        print(f"✓ The agent answered in {time.monotonic() - started:.0f}s. Hermes and Sabha are connected.")
        return 0
    if asked:
        return _fail("Sabha has your message, but the agent didn't answer. Is the gateway running "
                     "(hermes gateway status)? Its log says why a turn failed.")
    return _fail(f"No message with {token} reached Sabha in {wait}s. In a channel, mention the app with it.")


def _socket_check(url: str, key: str) -> Optional[str]:
    """Why the socket won't take the app, or None. Stops at the welcome, before subscribing: a
    subscription makes Sabha send recent events again, to the running gateway too."""
    import aiohttp
    from gateway.platforms.base import gateway_trust_env

    from .cable import socket_url

    async def welcome() -> Optional[str]:
        async with aiohttp.ClientSession(trust_env=gateway_trust_env()) as session:
            try:
                async with session.ws_connect(socket_url(url), headers={"Authorization": f"Bearer {key}"},
                                              protocols=("actioncable-v1-ext-json",), timeout=15) as ws:
                    frame = await ws.receive_json(timeout=15)
            except aiohttp.WSServerHandshakeError as error:
                return f"refused the key (HTTP {error.status})" if error.status in (401, 403) else f"answered HTTP {error.status}"
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError, TypeError, ValueError) as error:
                return f"couldn't be reached: {error or type(error).__name__}"
            return None if frame.get("type") == "welcome" else f"closed instead of welcoming the app ({frame})"

    return asyncio.run(welcome())


def _saved_catch_up() -> Any:
    import json

    from .adapter import _replay_path

    path = _replay_path()
    try:
        return json.loads(path.read_text()) if path else None
    except (OSError, ValueError):
        return None


def _run_with_api(values: dict[str, str], use: Callable[[Any], Awaitable[Any]]) -> Any:
    import aiohttp
    from gateway.platforms.base import gateway_trust_env

    from .api import SabhaApi

    async def run() -> Any:
        async with aiohttp.ClientSession(trust_env=gateway_trust_env()) as session:
            return await use(SabhaApi(session, values["SABHA_API_URL"], values["SABHA_APP_KEY"]))

    return asyncio.run(run())


def _setup(args: argparse.Namespace) -> int:
    if not args.url and sys.stdin.isatty():
        from .adapter import interactive_setup

        interactive_setup()
        return 0

    try:
        values = settings(args.url, args.key or os.environ.get("SABHA_APP_KEY", ""), args.cable_url, args.allowed_users)
    except SetupError as error:
        return _fail(str(error))

    if not args.skip_verify and _check_key(values) is None:
        return 1

    from hermes_cli.gateway_setup_wizard import save_env_values

    save_env_values(**values)
    print(f"✓ Saved {', '.join(values)} to Hermes's .env")
    print(f"Then restart the gateway: {_restart_command()}")
    return 0


def _restart_command() -> str:
    if not sys.platform.startswith("linux"):
        return restart_command(False, False)
    from hermes_cli.gateway import get_systemd_unit_path

    return restart_command(get_systemd_unit_path(system=True).exists(), get_systemd_unit_path(system=False).exists())


def _me(api_url: str, key: str) -> dict:
    return _run_with_api({"SABHA_API_URL": api_url, "SABHA_APP_KEY": key}, lambda api: api.me())


def _fail(message: str) -> int:
    print(f"✗ {message}", file=sys.stderr)
    return 1
