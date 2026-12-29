# pipecat-klyvo

Give your [Pipecat](https://github.com/pipecat-ai/pipecat) voice bot a face.
[Klyvo](https://klyvo-ai.com) talking avatars follow the bot's own voice, with lip sync,
blinking and emotions. Use one of the ready-made avatars or create your own from a
single photo.

Your bot keeps its own speech-to-text, LLM, voice and transport. `KlyvoAvatarProcessor`
answers the page's `klyvo-session` RTVI request with a Klyvo session, opened with your
API key on your server, and ends that session when the conversation ends. If the avatar's
session ends first (a long silence or the maximum duration), the page gets a new one as
soon as someone speaks again.

> This integration is built and maintained by Klyvo, the company behind the Klyvo
> avatar API.

## Installation

```bash
uv add pipecat-klyvo
# or: pip install pipecat-klyvo
```

## Prerequisites

1. Create an account at [app.klyvo-ai.com](https://app.klyvo-ai.com) (free plan
   available) and create an API key in **API keys**.
2. Pick an avatar in **Avatars** and copy its ID (or create your own on a paid plan).
3. Keep RTVI enabled in your bot (Pipecat's default for `PipelineWorker`).

Environment variables:

| Variable | Required | What it is |
|---|---|---|
| `KLYVO_API_KEY` | yes | Your Klyvo API key (server only, never sent to the page) |
| `KLYVO_AVATAR_ID` | no | The avatar ID, if you don't pass `avatar_id` |

## Usage

### Bot

Place the processor after your TTS service (or after a speech-to-speech service such as
Gemini Live or OpenAI Realtime), right before `transport.output()`:

```python
from pipecat.pipeline.pipeline import Pipeline
from pipecat_klyvo import KlyvoAvatarProcessor

avatar = KlyvoAvatarProcessor(avatar_id="AVATAR_ID")   # reads KLYVO_API_KEY

pipeline = Pipeline([
    transport.input(),
    stt,
    user_aggregator,
    llm,
    tts,
    avatar,              # Klyvo avatar session
    transport.output(),
    assistant_aggregator,
])
```

Constructor parameters (all keyword arguments):

| Parameter | Default | What it does |
|---|---|---|
| `avatar_id` | `KLYVO_AVATAR_ID` | One of your avatars or a ready-made one |
| `api_key` | `KLYVO_API_KEY` | Your Klyvo API key |
| `client` | `None` | A `klyvo.Klyvo` client to use instead of creating one |
| `max_duration_s` | `3600` (Klyvo) | The conversation ends after this many seconds |
| `max_idle_s` | `300` (Klyvo) | The conversation ends after this much silence |
| `mood` | the avatar's | `"receptive"`, `"neutral"` or `"irritated"` |
| `max_sessions` | `10` | Most session requests per connection, refusals included (1 to 50) |

Event handlers:

```python
@avatar.event_handler("on_session_created")
async def on_session_created(processor, session):
    ...

@avatar.event_handler("on_session_error")
async def on_session_error(processor, error):    # klyvo.KlyvoError: the bot keeps talking
    ...
```

If Klyvo refuses a session (for example, no minutes left on the free plan), the page
gets an error response and the processor pushes a non-fatal `ErrorFrame`. The bot keeps
talking; only the avatar is missing.

### Page

Load the Klyvo player and connector, add the `<klyvo-avatar>` element and connect it to
your `PipecatClient` **before** calling `connect()`. Leave your bot audio as
it is: the avatar plays the bot's voice in sync with its mouth and mutes the page's copy
(pass `{ play: false }` as a third argument to keep the page playing it).

```html
<script src="https://api.klyvo-ai.com/v1/player/klyvo-avatar.js"></script>
<script src="https://api.klyvo-ai.com/v1/player/klyvo-connect.js"></script>

<klyvo-avatar id="avatar" style="width: 360px; height: 360px"></klyvo-avatar>
<audio id="bot-audio" autoplay></audio>

<script type="module">
  import { PipecatClient } from "https://cdn.jsdelivr.net/npm/@pipecat-ai/client-js@1.16.0/+esm";
  import { SmallWebRTCTransport } from "https://cdn.jsdelivr.net/npm/@pipecat-ai/small-webrtc-transport@1.11.2/+esm";

  const client = new PipecatClient({
    transport: new SmallWebRTCTransport(),
    enableMic: true,
    callbacks: {
      onTrackStarted: (track, participant) => {
        if (track.kind === "audio" && !participant?.local)
          document.getElementById("bot-audio").srcObject = new MediaStream([track]);
      },
    },
  });
  KlyvoConnect.pipecat(client, "#avatar");   // asks the bot for the session when it is ready
  await client.connect({ webrtcUrl: "/api/offer" });
</script>
```

`KlyvoConnect.pipecat` returns a function that disconnects it. The avatar sends
`klyvo-ready`, `klyvo-speaking`, `klyvo-silence`, `klyvo-error` and `klyvo-end` events.
If your page has a Content-Security-Policy, allow
`script-src https://api.klyvo-ai.com 'wasm-unsafe-eval' blob:` and
`connect-src https://api.klyvo-ai.com`.

## Example

A complete bot you can run as is: [`examples/bot.py`](examples/bot.py) talks with Gemini Live
over SmallWebRTC as Ethan, a ready-made avatar (voice Umbriel), and serves its page at `/`, with
the avatar, the conversation as text and a microphone button. You need two keys: Google AI
Studio and Klyvo.

```bash
cp examples/env.example .env      # set GOOGLE_API_KEY and KLYVO_API_KEY
uv sync --extra example
uv run examples/bot.py            # then open http://localhost:7860
```

Talk to the avatar, and interrupt it while it speaks: it stops with the bot's voice. To use
another avatar, set `KLYVO_AVATAR_ID` (and `GEMINI_VOICE` for its voice).

## Compatibility

Tested with Pipecat v1.18.0 (Python 3.12) on SmallWebRTC, with `@pipecat-ai/client-js`
1.16.0 and `klyvo` 0.1.2.

## Links

- Klyvo: [klyvo-ai.com](https://klyvo-ai.com)
- Dashboard and API keys: [app.klyvo-ai.com](https://app.klyvo-ai.com)
- Python SDK: [`klyvo` on PyPI](https://pypi.org/project/klyvo/)

## License

BSD 2-Clause. See [LICENSE](LICENSE).
