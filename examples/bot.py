#
# Copyright (c) 2026 Klyvo
#
# SPDX-License-Identifier: BSD-2-Clause
#
"""A Pipecat voice bot with a Klyvo talking avatar, in one file.

The bot is a standard Pipecat pipeline: Gemini Live (speech-to-speech) over SmallWebRTC.
`KlyvoAvatarProcessor` gives the page its Klyvo session over RTVI; the page connects the
`<klyvo-avatar>` element to the PipecatClient (`KlyvoConnect.pipecat(client, "#avatar")`).

Needs GOOGLE_API_KEY and KLYVO_API_KEY (see env.example). Without KLYVO_AVATAR_ID it uses
Ethan, a ready-made avatar, with the Gemini voice Umbriel.

Run:

    uv run examples/bot.py      # then open http://localhost:7860
"""

import asyncio
import json
import os

from dotenv import load_dotenv
from fastapi.responses import HTMLResponse
from klyvo import Klyvo, KlyvoError
from loguru import logger
from pipecat.frames.frames import LLMRunFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair
from pipecat.runner.run import app
from pipecat.runner.types import RunnerArguments
from pipecat.runner.utils import create_transport
from pipecat.services.google.gemini_live.llm import GeminiLiveLLMService
from pipecat.transports.base_transport import BaseTransport, TransportParams
from pipecat.workers.runner import WorkerRunner

from pipecat_klyvo import KlyvoAvatarProcessor

load_dotenv(override=True)

KLYVO_API = os.getenv("KLYVO_BASE_URL", "https://api.klyvo-ai.com").rstrip("/")

transport_params = {
    "webrtc": lambda: TransportParams(audio_in_enabled=True, audio_out_enabled=True),
}

SYSTEM_INSTRUCTION = (
    "You are a friendly assistant with a face, talking with a visitor by voice. Your "
    "replies are spoken aloud: no emojis, lists or formatting. Answer in one to three "
    "short sentences unless the visitor asks for more. If the visitor interrupts you, "
    "stop and answer the new question."
)
DEFAULT_AVATAR = "Ethan"  # a ready-made avatar; its voice is Umbriel
_picked: tuple[str, str] | None = None


def pick_avatar() -> tuple[str | None, str]:
    """KLYVO_AVATAR_ID, or the ready-made Ethan. Returns (avatar ID or None, name).

    Looked up once per process; on failure the conversation goes on without the avatar.
    """
    global _picked
    avatar_id = os.getenv("KLYVO_AVATAR_ID", "").strip()
    if avatar_id:
        return avatar_id, ""
    if _picked is None:
        try:
            for avatar in Klyvo(timeout=10, retries=1).ready_made_avatars():
                if avatar.name.lower() == DEFAULT_AVATAR.lower():
                    _picked = (avatar.id, avatar.name)
                    break
        except KlyvoError as error:
            print(
                f"Klyvo: could not list the ready-made avatars ({error.code or error}); "
                "check KLYVO_API_KEY, or set KLYVO_AVATAR_ID"
            )
            return None, ""
        if _picked is None:
            print("Klyvo: no ready-made Ethan found; set KLYVO_AVATAR_ID")
            return None, ""
    return _picked


async def run_bot(transport: BaseTransport, runner_args: RunnerArguments):
    """Build and run the pipeline for one visitor."""
    avatar_id, name = await asyncio.to_thread(pick_avatar)
    llm = GeminiLiveLLMService(
        api_key=os.environ["GOOGLE_API_KEY"],
        settings=GeminiLiveLLMService.Settings(
            voice=os.getenv("GEMINI_VOICE", "Umbriel"),
            system_instruction=SYSTEM_INSTRUCTION + (f" Your name is {name}." if name else ""),
        ),
    )

    # The Klyvo avatar: answers the page's "klyvo-session" request. KLYVO_API_KEY stays on
    # this server; the page only gets a short-lived session. Without an avatar the bot still talks.
    avatar = KlyvoAvatarProcessor(avatar_id=avatar_id) if avatar_id else None

    context = LLMContext()
    user_aggregator, assistant_aggregator = LLMContextAggregatorPair(context)

    pipeline = Pipeline(
        [
            transport.input(),
            user_aggregator,
            llm,
            *([avatar] if avatar else []),
            transport.output(),
            assistant_aggregator,
        ]
    )

    worker = PipelineWorker(
        pipeline,
        params=PipelineParams(enable_metrics=True, enable_usage_metrics=True),
        idle_timeout_secs=runner_args.pipeline_idle_timeout_secs,
    )
    runner = WorkerRunner(handle_sigint=runner_args.handle_sigint)
    await runner.add_workers(worker)

    if avatar:

        @avatar.event_handler("on_session_created")
        async def on_session_created(_avatar, session):
            logger.info(f"Klyvo session opened for avatar {session.avatar_id}")

        @avatar.event_handler("on_session_error")
        async def on_session_error(_avatar, error):
            logger.warning(f"Klyvo session refused: {error.code} {error.message}")

    # Greet once the page shows the avatar (it sends "avatar-ready"), so the first words
    # come with the face; after 8 s the bot greets anyway.
    greeted = False

    async def greet():
        nonlocal greeted
        if greeted:
            return
        greeted = True
        context.add_message({"role": "user", "content": "Greet the visitor in one short sentence."})
        await worker.queue_frames([LLMRunFrame()])

    @worker.rtvi.event_handler("on_client_message")
    async def on_client_message(_rtvi, message):
        if message.type == "avatar-ready":
            await greet()

    @transport.event_handler("on_client_connected")
    async def on_client_connected(_transport, _client):
        logger.info("Visitor connected")

        async def fallback():
            await asyncio.sleep(8)
            await greet()

        asyncio.create_task(fallback())

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(_transport, _client):
        nonlocal greeted
        logger.info("Visitor left")
        greeted = True  # the 8 s fallback must not greet a bot that is shutting down
        await runner.cancel()

    await runner.run()


async def bot(runner_args: RunnerArguments):
    """Bot entry point for the Pipecat runner and Pipecat Cloud."""
    transport = await create_transport(runner_args, transport_params)
    await run_bot(transport, runner_args)


# The visitor page. Registered before the runner starts, so it takes "/" (the runner's
# own voice-only page stays at /client).
PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Pipecat bot with a Klyvo avatar</title>
<style>
  :root { color-scheme: dark; --bg: #050608; --panel: #101114; --line: #24262c; --text: #f2f2f4; --muted: #a3a5ad;
          --accent: #fdbddc; --on-accent: #050608; }
  * { box-sizing: border-box; }
  body { margin: 0; min-height: 100vh; background: var(--bg); color: var(--text);
         font: 16px/1.45 system-ui, -apple-system, "Segoe UI", sans-serif; display: grid; place-items: center; }
  .app { width: min(1040px, 100% - 32px); padding: 24px 0; display: grid; gap: 16px; }
  header { display: flex; align-items: center; justify-content: space-between; gap: 12px; }
  h1 { margin: 0; font-size: 17px; font-weight: 600; }
  .status { display: inline-flex; align-items: center; gap: 8px; color: var(--muted); font-size: 14px; }
  .status::before { content: ""; width: 8px; height: 8px; border-radius: 50%; background: #55575f; }
  .status[data-state="live"]::before { background: #6fd39b; }
  .status[data-state="speaking"]::before { background: var(--accent); }
  .status[data-state="error"]::before { background: #ff6b6b; }
  .stage { display: grid; gap: 16px; grid-template-columns: 1fr; }
  @media (min-width: 820px) { .stage { grid-template-columns: minmax(0, 1fr) minmax(0, 1fr); } }
  klyvo-avatar { display: block; width: 100%; aspect-ratio: 1; border-radius: 16px; overflow: hidden; background: var(--panel); }
  .chat { position: relative; min-height: 240px; max-height: min(520px, 60vh); background: var(--panel);
          border: 1px solid var(--line); border-radius: 16px; overflow-y: auto; padding: 16px; }
  @media (min-width: 820px) { .chat { max-height: none; aspect-ratio: 1; } }
  .chat ol { list-style: none; margin: 0; padding: 0; display: grid; gap: 10px; }
  .chat .empty { margin: 0; color: var(--muted); }
  .chat ol:not(:empty) + .empty { display: none; }
  .msg { max-width: 85%; padding: 8px 12px; border-radius: 14px; background: #1c1d22; white-space: pre-wrap; }
  .msg.you { justify-self: end; background: var(--accent); color: var(--on-accent); }
  .msg.draft { opacity: .6; }
  .bar { display: flex; flex-wrap: wrap; gap: 10px; }
  button { font: inherit; padding: 10px 18px; border-radius: 999px; cursor: pointer; border: 1px solid var(--line);
           background: transparent; color: var(--text); }
  button.primary { background: var(--accent); color: var(--on-accent); border-color: var(--accent); }
  button:disabled { opacity: .4; cursor: default; }
  button:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }
</style>
<script src="__API__/v1/player/klyvo-avatar.js"></script>
<script src="__API__/v1/player/klyvo-connect.js"></script>
</head>
<body><main class="app">
  <header><h1>Pipecat bot with a Klyvo avatar</h1><span id="status" class="status" role="status">Ready</span></header>
  <section class="stage">
    <klyvo-avatar id="avatar"></klyvo-avatar>
    <div class="chat" id="chat"><ol id="log"></ol><p class="empty">Press Start and allow the microphone. The conversation appears here.</p></div>
  </section>
  <div class="bar">
    <button id="start" class="primary">Start conversation</button>
    <button id="mic" disabled>Mute microphone</button>
    <button id="end" disabled>End</button>
  </div>
  <audio id="bot-audio" autoplay></audio>
</main>
<script type="module">
  import { PipecatClient } from "https://cdn.jsdelivr.net/npm/@pipecat-ai/client-js@1.16.0/+esm";
  import { SmallWebRTCTransport } from "https://cdn.jsdelivr.net/npm/@pipecat-ai/small-webrtc-transport@1.11.2/+esm";

  const $ = (id) => document.getElementById(id);
  const avatarEl = $("avatar");
  let client, unlink, micOn = true;

  function status(text, state = "") { $("status").textContent = text; $("status").dataset.state = state; }

  function bubble(who) {
    const li = document.createElement("li");
    li.className = `msg ${who}`;
    $("log").append(li);
    return li;
  }
  function scroll() { $("chat").scrollTop = $("chat").scrollHeight; }

  // The visitor's words, grey until the transcript is final. The transcript can arrive just after
  // the bot started answering: then it goes above that answer.
  let you = null;
  function onUser({ text, final }) {
    if (!text?.trim()) return;
    if (!you) {
      you = bubble("you");
      if (bot && Date.now() - bot.t < 3000) bot.li.before(you);
    }
    you.textContent = text.trim();
    you.classList.toggle("draft", !final);
    if (final) you = null;
    scroll();
  }
  // The bot's words arrive in pieces (with their own spaces, sometimes in the middle of a word),
  // one segment each; each time the bot starts speaking again, a new answer starts.
  let bot = null;
  function join(parts) {
    return parts.reduce((all, p) => all + (/[.!?,;:]$/.test(all) && /^[^\\s.!?,;:]/.test(p) ? " " : "") + p, "").trim();
  }
  function onBot(data) {
    const kind = data?.aggregated_by || data?.output_type;
    if (!data?.text || kind === "word" || kind === "token" || data.spoken_status === "in-progress") return;
    bot ??= { li: bubble("bot"), parts: new Map(), t: Date.now() };
    bot.parts.set(data.segment_id ?? `n${bot.parts.size}`, data.text);
    bot.li.textContent = join([...bot.parts.values()]);
    scroll();
  }

  avatarEl.addEventListener("klyvo-ready", () => {
    status("Say hello. You can interrupt at any time.", "live");
    client?.sendClientMessage("avatar-ready", {});   // the bot greets once the face is on screen
  });
  avatarEl.addEventListener("klyvo-speaking", () => status("Speaking", "speaking"));
  avatarEl.addEventListener("klyvo-silence", () => client && status("Listening", "live"));
  avatarEl.addEventListener("klyvo-error", (e) => status(`Avatar unavailable (${e.detail.code}). The voice continues.`, "error"));
  avatarEl.addEventListener("klyvo-sound-blocked", () => status("Tap the page to turn the sound on.", "error"));

  async function start() {
    $("start").disabled = true;
    status("Connecting");
    avatarEl.enableSound();
    client = new PipecatClient({
      transport: new SmallWebRTCTransport(), enableMic: true, enableCam: false,
      callbacks: {
        onTrackStarted: (track, participant) => {
          if (track.kind === "audio" && !participant?.local) $("bot-audio").srcObject = new MediaStream([track]);
        },
        onUserStartedSpeaking: () => { bot = null; },
        onBotStartedSpeaking: () => { if (bot && Date.now() - bot.t > 1000) bot = null; },
        onUserTranscript: onUser,
        onBotOutput: onBot,
        onBotDisconnected: () => end("The bot left."),
      },
    });
    unlink = KlyvoConnect.pipecat(client, avatarEl);   // before connect: asks the bot for the session when it is ready
    try {
      await client.connect({ webrtcUrl: "/api/offer" });
      micOn = true;
      $("mic").disabled = $("end").disabled = false;
      status("Waiting for the bot");
    } catch (error) { end(`Could not start: ${error.message || error}`); }
  }

  function toggleMic() {
    if (!client) return;
    micOn = !micOn;
    client.enableMic(micOn);
    $("mic").textContent = micOn ? "Mute microphone" : "Unmute microphone";
  }

  async function end(message) {
    const c = client; client = null;
    try { await c?.disconnect(); } catch {}
    try { unlink?.(); } catch {}
    try { avatarEl.end(); } catch {}
    unlink = null; you = null; bot = null;
    $("bot-audio").srcObject = null;
    $("mic").textContent = "Mute microphone";
    $("mic").disabled = $("end").disabled = true; $("start").disabled = false;
    if (message) status(message);
  }

  $("start").addEventListener("click", start);
  $("mic").addEventListener("click", toggleMic);
  $("end").addEventListener("click", () => end("Conversation ended."));
</script></body></html>"""


@app.get("/", include_in_schema=False)
async def page():
    """Serve the visitor page with the Klyvo player."""
    return HTMLResponse(
        PAGE.replace("__API__", json.dumps(KLYVO_API)[1:-1]),
        headers={"Cache-Control": "no-store"},
    )


if __name__ == "__main__":
    from pipecat.runner.run import main

    main()
