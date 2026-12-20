import asyncio
import re

from hermes_sabha.cli import SetupError, catch_up_summary, permission_gaps, restart_command, settings, wait_for_answer
import pytest

KEY = "sabha_app_" + "0123456789abcdef" * 2


def test_the_values_from_the_app_s_page_are_saved_as_given():
    assert settings("https://chat.example.test/api/v1", KEY, "wss://chat.example.test/cable", "1") == {
        "SABHA_API_URL": "https://chat.example.test/api/v1",
        "SABHA_WEBSOCKET_URL": "wss://chat.example.test/cable",
        "SABHA_APP_KEY": KEY,
        "SABHA_ALLOWED_USERS": "1",
    }


@pytest.mark.parametrize("url, api_url, websocket_url", [
    ("https://chat.example.test", "https://chat.example.test/api/v1", "wss://chat.example.test/cable"),
    (" https://chat.example.test/api/v1/ ", "https://chat.example.test/api/v1", "wss://chat.example.test/cable"),
    ("http://localhost:3000/?x=1#y", "http://localhost:3000/api/v1", "ws://localhost:3000/cable"),
    ("https://sabha.co/1000006/api/v1", "https://sabha.co/1000006/api/v1", "wss://sabha.co/cable?wid=1000006"),
])
def test_the_workspace_or_its_api_url_will_do_and_the_websocket_follows_from_it(url, api_url, websocket_url):
    values = settings(url, KEY)
    assert (values["SABHA_API_URL"], values["SABHA_WEBSOCKET_URL"]) == (api_url, websocket_url)
    assert "SABHA_ALLOWED_USERS" not in values


@pytest.mark.parametrize("url, key, cable, allowed, says", [
    ("", KEY, None, None, "Pass --url"),
    ("ftp://chat.example.test", KEY, None, None, "Not an http(s) URL"),
    ("https://chat.example.test", "sabha_app_…", None, None, "should look like sabha_app_"),
    ("https://chat.example.test", KEY, "https://chat.example.test/cable", None, "Not a ws(s) URL"),
    ("https://chat.example.test", KEY, None, "ashwin", "comma-separated"),
])
def test_what_won_t_work_is_refused_before_anything_is_saved(url, key, cable, allowed, says):
    with pytest.raises(SetupError, match=re.escape(says)):
        settings(url, key, cable, allowed)


def test_spaces_in_the_allowlist_are_dropped():
    assert settings("https://chat.example.test", KEY, allowed_users="1, 42")["SABHA_ALLOWED_USERS"] == "1,42"


@pytest.mark.parametrize("system_unit, user_unit, command", [
    (True, False, "sudo hermes gateway restart --system"),
    (True, True, "hermes gateway restart"),
    (False, True, "hermes gateway restart"),
    (False, False, "hermes gateway restart"),
])
def test_a_gateway_run_as_a_system_service_is_restarted_as_root(system_unit, user_unit, command):
    assert restart_command(system_unit, user_unit) == command


def test_a_key_without_post_stops_the_agent_and_one_without_reads_only_limits_it():
    assert permission_gaps(["post", "read_messages", "read_directory"]) == []
    gaps = permission_gaps(["read_directory"])
    assert [stops for stops, _ in gaps] == [True, False]
    assert "lacks post: it can't reply" in gaps[0][1] and "lacks read_messages" in gaps[1][1]


def test_the_saved_catch_up_state_says_whose_it_is_and_what_the_next_start_does():
    server = "https://chat.test/api/v1"
    assert "No catch-up state" in catch_up_summary(None, server, "7")
    assert "another app's" in catch_up_summary({"server": server, "app": "8"}, server, "7")
    assert "another app's" in catch_up_summary({"server": server}, server, "7")
    mine = {"server": server, "app": "7", "last_event_id": "evt-9", "open": [["evt-8", "begun"], ["evt-9", "done"]]}
    assert catch_up_summary(mine, server, "7") == ("Catch-up state is this app's: the next start resumes after event evt-9; "
                                                   "1 message(s) a restart cut short will be told to ask again.")


class Sabha:
    """The apps API as `test` reads it: the message search finds once sent, and replies by then."""

    def __init__(self, sent_at, answered_at, in_thread):
        self.now, self.sent_at, self.answered_at, self.in_thread = 0.0, sent_at, answered_at, in_thread
        self.searches = 0
        self.asked = {"id": 50, "channel_id": 5, "creator": {"id": 1}, "created_at": "2026-12-20T10:00:00+00:00"}
        self.hit = {"id": 50, "channel": {"id": 5, "name": None}, "creator": {"id": 1}, "created_at": self.asked["created_at"]}
        self.answer = {"id": 51, "channel_id": 9 if in_thread else 5, "creator": {"id": 99}}

    async def search(self, query, after):
        self.searches += 1
        return [self.hit] if self.now >= self.sent_at else []

    async def message(self, message_id):
        answered = self.answered_at is not None and self.now >= self.answered_at
        return {**self.asked, "replies": {"channel_id": 9, "count": 1} if answered and self.in_thread else None}

    async def messages(self, channel_id, limit, after):
        answered = self.answered_at is not None and self.now >= self.answered_at
        return [self.answer, self.asked] if answered and int(channel_id) == self.answer["channel_id"] else [self.asked]

    async def sleep(self, seconds):
        self.now += seconds


def wait(sabha):
    return asyncio.run(wait_for_answer(sabha, "checkabcd", "99", "2026-12-20T10:00:00+00:00", 60,
                                       clock=lambda: sabha.now, sleep=sabha.sleep))


@pytest.mark.parametrize("in_thread", [True, False])
def test_the_test_finds_your_message_then_the_agent_s_answer_beside_it_or_in_its_thread(in_thread):
    sabha = Sabha(sent_at=8, answered_at=20, in_thread=in_thread)
    asked, answer = wait(sabha)
    assert (asked["id"], answer["id"]) == (50, 51)
    assert sabha.searches == 3  # it stops searching once your message is found


def test_the_test_says_which_half_never_came():
    assert wait(Sabha(sent_at=8, answered_at=None, in_thread=True))[0]["id"] == 50
    assert wait(Sabha(sent_at=8, answered_at=None, in_thread=True))[1] is None
    assert wait(Sabha(sent_at=999, answered_at=None, in_thread=True)) == (None, None)
