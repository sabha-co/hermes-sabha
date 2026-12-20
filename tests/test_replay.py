import json

from hermes_sabha.cable import identifier, kept_event_id
from hermes_sabha.replay import OVERLAP_SECONDS, Replay

SERVER = "https://chat.example.com/api/v1"


class Clock:
    def __init__(self, now=1_000_000.0):
        self.now = now

    def __call__(self):
        return self.now


def test_a_first_ever_connection_asks_for_nothing(tmp_path):
    assert Replay(tmp_path / "replay.json", SERVER).history() is None


def test_a_restarted_gateway_asks_for_what_came_after_the_last_handled_event(tmp_path):
    path, clock = tmp_path / "replay.json", Clock()
    first = Replay(path, SERVER, clock)
    first.subscribed()
    first.handled("app_events:2", "e1", 4)
    first.handled("app_events:2", "e1", 3)  # an older offset never moves it back
    clock.now += 30
    first.disconnected()

    second = Replay(path, SERVER, clock)
    assert second.history() == {"streams": {"app_events:2": {"epoch": "e1", "offset": 4}},
                                "since": int(clock.now) - OVERLAP_SECONDS}


def test_a_reconnect_asks_since_it_last_subscribed():
    clock = Clock()
    replay = Replay(None, SERVER, clock)
    replay.subscribed()
    assert replay.history() == {"streams": {}, "since": int(clock.now) - OVERLAP_SECONDS}


def test_saved_state_from_another_sabha_or_another_app_on_it_is_ignored(tmp_path):
    path = tmp_path / "replay.json"
    Replay(path, SERVER, app="7").handled("app_events:2", "e1", 4, "evt-1")
    assert Replay(path, SERVER, app="7").state("evt-1") == "done"
    assert Replay(path, "https://other.example.com/api/v1", app="7").history() is None
    other_app = Replay(path, SERVER, app="8")
    assert (other_app.history(), other_app.state("evt-1"), other_app.after()) == (None, None, None)


def test_an_unwritable_or_unreadable_file_leaves_replay_in_memory(tmp_path):
    (tmp_path / "replay.json").write_text("not json")
    replay = Replay(tmp_path / "missing-dir" / "replay.json", SERVER)
    replay.handled("app_events:2", "e1", 4)
    assert replay.history() == {"streams": {"app_events:2": {"epoch": "e1", "offset": 4}}}
    assert Replay(tmp_path / "replay.json", SERVER).history() is None


def test_forgetting_the_positions_lets_a_restarted_stream_count_from_one(tmp_path):
    path = tmp_path / "replay.json"
    replay = Replay(path, SERVER)
    replay.handled("app_events:2", "e1", 4)
    replay.forget()
    replay.handled("app_events:2", "e1", 1)
    assert Replay(path, SERVER).history()["streams"] == {"app_events:2": {"epoch": "e1", "offset": 1}}


def test_a_restarted_gateway_subscribes_after_the_last_kept_event_it_handled_never_a_command(tmp_path):
    path = tmp_path / "replay.json"
    first = Replay(path, SERVER)
    assert identifier(first.after()) == json.dumps({"channel": "AppEventsChannel"})
    mention = {"event": "message_created", "id": "evt-1", "message": {"id": 5}}
    command = {"event": "command", "id": "cmd-1"}
    first.handled("app_events:2", "e1", 1, kept_event_id(mention))
    first.handled("app_events:2", "e1", 2, kept_event_id(command))

    assert json.loads(identifier(Replay(path, SERVER).after())) == {"channel": "AppEventsChannel", "after": "evt-1"}


def test_a_message_stays_unhandled_until_its_turn_ends_and_a_restart_mid_turn_says_so(tmp_path):
    path = tmp_path / "replay.json"
    first = Replay(path, SERVER)
    first.handled("app_events:2", "e1", 1, "evt-0")
    first.begin("evt-1")
    first.place("evt-1", "session-a")
    first.handled("app_events:2", "e1", 2, "evt-1")
    first.handled("app_events:2", "e1", 3, "evt-2")  # a reaction, done as it arrives
    assert first.after() == "evt-0"

    second = Replay(path, SERVER)  # the gateway restarted mid-turn
    assert second.after() == "evt-0"
    assert second.state("evt-1") == "interrupted"
    assert second.state("evt-2") == "done"
    second.handled("app_events:2", "e1", 2, "evt-1")  # resent; the gateway said so instead of answering
    assert second.after() == "evt-2"


def test_a_turn_ends_the_messages_taken_before_it_started_not_after():
    replay = Replay(None, SERVER)
    replay.begin("evt-1")
    replay.place("evt-1", "session-a")
    started = replay.sequence()
    replay.begin("evt-2")  # arrived while the turn ran, so Hermes queued it
    replay.place("evt-2", "session-a")
    replay.begin("evt-3")
    replay.place("evt-3", "session-b")

    replay.finished_through("session-a", started)
    assert (replay.after(), replay.state("evt-2"), replay.state("evt-3")) == ("evt-1", "begun", "begun")
    replay.finished_through("session-a", replay.sequence())
    replay.finished("evt-3")
    assert replay.after() == "evt-3"


def test_an_event_sent_again_never_moves_after_back(tmp_path):
    path = tmp_path / "replay.json"
    replay = Replay(path, SERVER)
    for event_id in ("evt-1", "evt-2", "evt-1"):
        replay.handled("app_events:2", "e1", 1, event_id)
    assert (replay.after(), replay.state("evt-1")) == ("evt-2", "done")
    assert Replay(path, SERVER).state("evt-1") == "done"


def test_a_turn_that_never_reports_its_end_holds_after_back_only_so_far(monkeypatch):
    from hermes_sabha import replay as module
    monkeypatch.setattr(module, "MAX_OPEN", 2)
    replay = Replay(None, SERVER)
    replay.begin("evt-1")
    replay.handled("app_events:2", "e1", 2, "evt-2")
    assert replay.after() is None
    replay.handled("app_events:2", "e1", 3, "evt-3")
    assert replay.after() == "evt-3"
