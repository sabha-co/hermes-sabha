# hermes-sabha

Run a [Hermes Agent](https://github.com/NousResearch/hermes-agent) in a [Sabha](https://sabha.co) workspace.

Hermes joins Sabha as an **app**. It hears events over the app WebSocket and answers through the
apps API, so it needs no public URL and can run on a laptop behind NAT. It brings its own model
and tools; Sabha is where people talk to it.

## Install

Needs Hermes 0.23.0 or newer, before 2.0.

```bash
hermes plugins install sabha-co/hermes-sabha --force
hermes plugins enable sabha-platform
hermes sabha setup --url https://chat.example.com/api/v1 --cable-url wss://chat.example.com/cable \
  --key sabha_app_… --allowed-users 1
hermes gateway restart
```

`--force` is needed because Hermes' install scan blocks plugins from outside its catalog that it
rates "caution", as it does this one.

Sabha's app page gives these lines with the values filled in: on its **API** tab, pick Hermes under
**Set up with**. `hermes sabha setup` checks the key with Sabha before it saves anything, and
running it again replaces the values rather than adding to them. It ends by saying how to restart
the gateway here: `sudo hermes gateway restart --system` when Hermes runs as a system service. Run
it with no flags to be asked for each one, or use `hermes gateway setup` and pick Sabha.

Then run `hermes sabha test`. It checks the saved values, the key's permissions and the WebSocket,
gives you a word to send the agent in Sabha, and waits for your message and the agent's answer: setup
is done once that answer comes back. `hermes sabha doctor` runs the same checks without waiting.
Neither changes anything in Sabha.

## Create the app in Sabha

1. As an admin: **Settings → Apps → New**.
2. From the app's page, copy the **API base URL**, the **WebSocket URL** and the **key**. The key is
   shown once.
3. Add the app to the channels it should work in. DMs work without that.

A new app's key can post and read, which is all Hermes needs: it answers in DMs people open with
it, and never opens one itself. Leave **Start direct messages** and **Create and join channels** off
under "What its key can do" on the app's page.

## Configure

`hermes sabha setup` (or `hermes gateway setup`) writes these to `~/.hermes/.env`:

| Variable | Required | |
|---|---|---|
| `SABHA_API_URL` | yes | API base URL, e.g. `https://chat.example.com/api/v1` |
| `SABHA_WEBSOCKET_URL` | yes | WebSocket URL, e.g. `wss://chat.example.com/cable`. Paste it as shown; the key is sent as a header and dropped from the URL |
| `SABHA_APP_KEY` | yes | The app's key, `sabha_app_…` |
| `SABHA_ALLOWED_USERS` | recommended | Comma-separated Sabha user ids allowed to talk to the agent (the number in `/users/42`) |
| `SABHA_ALLOW_ALL_USERS` | | `true` lets anyone in the workspace use it |
| `SABHA_HOME_CHANNEL` | | Channel id for cron results (the number in `/channels/12`) |
| `SABHA_REPLY_MODE` | | `thread` (default) answers a channel mention in a thread; `off` answers in the channel |

With no allowlist, someone new gets a pairing code to approve with `hermes pairing approve sabha <code>`.

The same settings can live in `config.yaml`:

```yaml
platforms:
  sabha:
    enabled: true
    extra:
      api_url: https://chat.example.com/api/v1
      websocket_url: wss://chat.example.com/cable
      reply_mode: thread
```

## How it behaves

- **Who it hears.** Sabha sends an app a channel message only when it's mentioned. In a DM, or a
  thread the app is in, it gets every message. An edit that adds its name counts as a mention, unless
  it already answered that message. It never hears its own messages, and hears another app only when
  that app mentions it by name.
- **Threads.** A channel mention is answered in a thread on that message, and the thread is its own
  Hermes session. Follow-ups in the thread need no mention. DMs never thread.
- **Formatting.** The agent writes Markdown, which is rendered to the rich text Sabha stores. Raw
  HTML is escaped. Tables don't render. `@{42}` mentions user 42 if they're in the channel.
- **Working.** While the agent works, a shell with a status line shows where its reply will land:
  "Thinking…", then Hermes' live phrases as it runs tools. The reply replaces it. A sender outside
  the allowlist sees nothing.
- **Streaming.** With Hermes' streaming on (`streaming.enabled: true` in `config.yaml`; it's off
  by default), answers stream in by editing the reply in place. Otherwise each reply lands whole.
- **Files.** Attachments people send are downloaded for the agent, up to Hermes's
  `gateway.max_inbound_media_bytes` (128 MB unless set). One too large, or that won't download, reaches
  the agent as a note saying so, so it can tell the person. Files the agent sends are posted as
  attachments, with any caption as a message just before; Sabha takes up to 50 MB, and a bigger one is
  refused before it's read. An image the agent links is uploaded, or posted as its link when Hermes
  won't fetch it (a private address, say).
- **Commands.** On connect, Hermes declares its commands, so they show in Sabha's `/` menu in
  channels, DMs and threads the app is in. That's the first 25 of the list Hermes gives Slack, minus
  names Sabha keeps (`/help`) or another app already holds. Every command, those included, also
  runs as `/hermes <name>`. The answer goes privately to whoever ran it. `/hermes <question>` is
  answered in the open, like a mention. A message whose text
  starts with `/` (`@Hermes /new` in a channel) still reaches Hermes as a command and is answered in
  the open.
- **Approvals and questions.** When Hermes needs an OK to run a command, or asks a question with
  choices, it posts a card with buttons where it's working. Only someone on the allowlist can
  press them; anyone else is told so privately. Once answered, the card shows who chose what and
  loses its buttons, as it does when the wait runs out. `/approve` and `/deny` still work, and
  typing an answer still answers a question. Cards are kept in memory, so after a restart a card
  says it has expired, as do Hermes's own pending prompts.
- **Retries.** Every post carries an id of its own. When a post times out or fails with a 5xx,
  Hermes retries it, and Sabha answers a post it already saved with that message instead of
  posting it twice. On a Sabha too old to take the id, the plugin posts without it, and a
  retried post can then land twice.
- **Cron.** `deliver=sabha` posts to `SABHA_HOME_CHANNEL`, from the gateway or from a separate
  `hermes cron` process.

Messages sent while the socket is down, or while the gateway restarts, are replayed when it
reconnects, each once. The plugin subscribes naming the last message it handled, and Sabha sends
everything after it from the last 3 days, so a laptop shut for the weekend catches up on Monday;
commands and clicks replay only from the last 5 minutes. A message counts as handled once Hermes
has finished its turn, not when the turn starts. If the gateway stops mid-turn, the message comes
back after the restart. Hermes doesn't run that turn again, because its tools may already have acted.
Instead it posts one line saying so. Hermes pauses that conversation until the sender sends
/discard (carry on without the lost turn) or /reset (start over), and the line names both. The
plugin keeps its place in `~/.hermes/plugin-data/sabha-platform/replay.json`.

## Not yet

- Webhook delivery instead of the WebSocket.

## Development

```bash
uv run --no-project --with pytest --with markdown-it-py --with aiohttp python -m pytest
```

Without Hermes, the adapter's tests skip. To run them too, install this plugin's dependencies into a
Hermes checkout's environment and run pytest with it:

```bash
uv pip install --python ~/hermes-agent/.venv -r pyproject.toml --extra dev
~/hermes-agent/.venv/bin/python -m pytest
```

CI runs every test against the oldest Hermes `requires_hermes` allows and the newest release, and
fails on any skip. The full API reference is `GET /skill` on any Sabha workspace.
