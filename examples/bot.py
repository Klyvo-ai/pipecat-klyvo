#
# Copyright (c) 2026 Klyvo
#
# SPDX-License-Identifier: BSD-2-Clause
#
"""A Pipecat voice bot with a Klyvo talking avatar, in one file.

The bot is a standard Pipecat pipeline: Gemini Live (speech-to-speech) over SmallWebRTC.
`KlyvoAvatarProcessor` gives the page its Klyvo session over RTVI; the page connects the
`<klyvo-avatar>` element to the PipecatClient (`KlyvoConnect.pipecat(client, "#avatar")`).

Run:

    uv run examples/bot.py      # then open http://localhost:7860
"""

import asyncio
import json
import os

from dotenv import load_dotenv
from fastapi.responses import HTMLResponse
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


async def run_bot(transport: BaseTransport, runner_args: RunnerArguments):
    """Build and run the pipeline for one visitor."""
    llm = GeminiLiveLLMService(
        api_key=os.environ["GOOGLE_API_KEY"],
        settings=GeminiLiveLLMService.Settings(
            voice=os.getenv("GEMINI_VOICE", "Charon"),
            system_instruction=SYSTEM_INSTRUCTION,
        ),
    )

    # The Klyvo avatar: answers the page's "klyvo-session" request. KLYVO_API_KEY stays on
    # this server; the page only gets a short-lived session.
    avatar = KlyvoAvatarProcessor(avatar_id=os.environ["KLYVO_AVATAR_ID"])

    context = LLMContext()
    user_aggregator, assistant_aggregator = LLMContextAggregatorPair(context)

    pipeline = Pipeline(
        [
            transport.input(),
            user_aggregator,
            llm,
            avatar,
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
        logger.info("Visitor left")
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
  body { margin: 0; min-height: 100vh; display: grid; place-items: center; background: #050608;
         color: #f2f2f2; font: 16px/1.4 system-ui, sans-serif; }
  main { width: min(420px, 100% - 32px); text-align: center; }
  klyvo-avatar { display: block; width: 100%; aspect-ratio: 1; border-radius: 16px; overflow: hidden; background: #15161a; }
  #status { min-height: 2.8em; margin: 12px 0; color: #c9c9cf; }
  button { font: inherit; padding: 10px 18px; border: 0; border-radius: 999px; cursor: pointer;
           background: #fdbddc; color: #050608; }
  button:disabled { opacity: .45; cursor: default; }
</style>
<script src="__API__/v1/player/klyvo-avatar.js"></script>
<script src="__API__/v1/player/klyvo-connect.js"></script>
</head>
<body><main>
  <klyvo-avatar id="avatar"></klyvo-avatar>
  <p id="status">Press Start and allow the microphone.</p>
  <button id="start">Start</button> <button id="end" disabled>End</button>
  <audio id="bot-audio" autoplay></audio>
</main>
<script type="module">
  import { PipecatClient } from "https://cdn.jsdelivr.net/npm/@pipecat-ai/client-js@1.16.0/+esm";
  import { SmallWebRTCTransport } from "https://cdn.jsdelivr.net/npm/@pipecat-ai/small-webrtc-transport@1.11.2/+esm";

  const $ = (id) => document.getElementById(id);
  const say = (text) => { $("status").textContent = text; };
  const avatarEl = $("avatar");
  let client, unlink;

  avatarEl.addEventListener("klyvo-ready", () => {
    say("Say hello! You can interrupt the bot at any time.");
    client?.sendClientMessage("avatar-ready", {});   // the bot greets once the face is on screen
  });
  avatarEl.addEventListener("klyvo-error", (e) => say(`Avatar unavailable (${e.detail.code}): the voice continues.`));
  avatarEl.addEventListener("klyvo-sound-blocked", () => say("Tap the page to turn the sound on."));

  async function start() {
    $("start").disabled = true;
    say("Connecting...");
    avatarEl.enableSound();
    client = new PipecatClient({
      transport: new SmallWebRTCTransport(), enableMic: true, enableCam: false,
      callbacks: {
        onTrackStarted: (track, participant) => {
          if (track.kind === "audio" && !participant?.local) $("bot-audio").srcObject = new MediaStream([track]);
        },
        onBotDisconnected: () => end("The bot left."),
      },
    });
    unlink = KlyvoConnect.pipecat(client, avatarEl);   // before connect: asks the bot for the session when it is ready
    try {
      await client.connect({ webrtcUrl: "/api/offer" });
      $("end").disabled = false;
    } catch (error) { end(`Could not start: ${error.message || error}`); }
  }

  async function end(message) {
    try { await client?.disconnect(); } catch {}
    try { unlink?.(); } catch {}
    try { avatarEl.end(); } catch {}
    client = unlink = null;
    $("bot-audio").srcObject = null;
    $("end").disabled = true; $("start").disabled = false;
    if (message) say(message);
  }

  $("start").addEventListener("click", start);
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
