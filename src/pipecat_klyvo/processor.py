#
# Copyright (c) 2026 Klyvo
#
# SPDX-License-Identifier: BSD-2-Clause
#
"""Pipeline processor that gives a Pipecat bot's client page its Klyvo avatar session.

The page shows the avatar with the ``<klyvo-avatar>`` element, connected to the
PipecatClient with ``KlyvoConnect.pipecat(client, "#avatar")``. The bot keeps its own
speech-to-text, LLM, voice and transport.
"""

from __future__ import annotations

import asyncio
import os
from typing import Any

from klyvo import Klyvo, KlyvoError, Session
from loguru import logger
from pipecat.frames.frames import Frame
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.processors.frameworks.rtvi import RTVIClientMessageFrame, RTVIServerResponseFrame
from pipecat.utils.errors import ErrorCategory

SESSION_REQUEST = "klyvo-session"
"""RTVI client request type the page sends to get its Klyvo session."""

_END_WAIT_S = 3.0
_OPEN_WAIT_S = 10.0


class KlyvoAvatarProcessor(FrameProcessor):
    """Opens the Klyvo avatar session for the bot's client page.

    Place it after the TTS service (or after a speech-to-speech service), for example
    right before ``transport.output()``. Every frame passes through unchanged, except the
    page's ``klyvo-session`` requests, which it answers.

    1. **Session over RTVI.** The page asks with
       ``client.sendClientRequest("klyvo-session", {})`` (``KlyvoConnect.pipecat`` does it
       for you when the bot is ready). The processor opens a Klyvo session with your API
       key, which stays on this server, and answers with ``{session, avatar, api}``. The
       page needs no endpoint of its own, and a session exists only while a bot is
       connected. The same session is reused if the page asks again (a reload of the
       avatar element).
    2. **A new session when one is over.** After a long silence or the maximum duration
       the session ends. The page then asks again with ``{"session": <the one that
       ended>}`` as soon as someone speaks, and the processor opens another one. At most
       ``max_sessions`` sessions are requested per connection, refusals included.
    3. **Session end.** When the pipeline ends, the session is closed at once, which frees
       the concurrent session in your plan.

    If Klyvo refuses a session, the page gets an error response
    (``klyvo_session_refused:<code>``, final, or ``klyvo_session_unavailable:<code>`` for
    a network error, a plan limit or a server error, worth another try) and the processor
    pushes a non-fatal ``ErrorFrame``: the bot keeps talking without the avatar.

    Event handlers:

    - ``on_session_created(processor, session)``: a session was opened for the page
      (:class:`klyvo.Session`).
    - ``on_session_error(processor, error)``: Klyvo refused or could not be reached
      (:class:`klyvo.KlyvoError`).

    Example::

        avatar = KlyvoAvatarProcessor(avatar_id="AVATAR_ID")   # uses KLYVO_API_KEY
        pipeline = Pipeline([transport.input(), stt, user_agg, llm, tts, avatar,
                             transport.output(), assistant_agg])
    """

    def __init__(
        self,
        *,
        avatar_id: str | None = None,
        api_key: str | None = None,
        client: Klyvo | None = None,
        max_duration_s: int | None = None,
        max_idle_s: int | None = None,
        mood: str | None = None,
        max_sessions: int = 10,
        **kwargs: Any,
    ):
        """Initialize the processor.

        Args:
            avatar_id: One of your avatars or a ready-made one. Defaults to the
                ``KLYVO_AVATAR_ID`` environment variable.
            api_key: Your Klyvo API key. Defaults to ``KLYVO_API_KEY``. Ignored when
                ``client`` is given.
            client: A :class:`klyvo.Klyvo` client to use instead of creating one.
            max_duration_s: The conversation ends after this many seconds (Klyvo's
                default: 3600).
            max_idle_s: The conversation ends after this much silence (Klyvo's
                default: 300).
            mood: Mood for the session (``"receptive"``, ``"neutral"`` or
                ``"irritated"``). Defaults to the avatar's mood.
            max_sessions: Most session requests sent to Klyvo for one connection,
                refusals included (1 to 50).
            **kwargs: Passed to :class:`~pipecat.processors.frame_processor.FrameProcessor`.

        Raises:
            ValueError: If no avatar id is given, or ``max_sessions`` is out of range.
            klyvo.AuthenticationError: If no API key is given or set.
        """
        super().__init__(**kwargs)
        avatar_id = avatar_id or os.environ.get("KLYVO_AVATAR_ID", "")
        if not avatar_id:
            raise ValueError("Pass avatar_id or set KLYVO_AVATAR_ID.")
        if not 1 <= max_sessions <= 50:
            raise ValueError("max_sessions must be between 1 and 50.")
        self._avatar_id = avatar_id
        self._client = client or Klyvo(api_key=api_key)
        self._options: dict[str, Any] = {"ttl_s": 600}
        if max_duration_s is not None:
            self._options["max_duration_s"] = int(max_duration_s)
        if max_idle_s is not None:
            self._options["max_idle_s"] = int(max_idle_s)
        if mood:
            self._options["mood"] = str(mood)
        self._max_sessions = max_sessions
        self._attempts = 0
        self._session: Session | None = None
        self._opening: asyncio.Future | None = None
        self._ended = False
        self._lock = asyncio.Lock()
        self._tasks: set = set()
        self._register_event_handler("on_session_created")
        self._register_event_handler("on_session_error")

    @property
    def avatar_id(self) -> str:
        """The avatar shown by the page."""
        return self._avatar_id

    @property
    def session(self) -> Session | None:
        """The open Klyvo session, if any."""
        return self._session

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        """Answer Klyvo session requests and pass every other frame through.

        Args:
            frame: The frame to process.
            direction: The direction of the frame.
        """
        await super().process_frame(frame, direction)

        if isinstance(frame, RTVIClientMessageFrame) and frame.type == SESSION_REQUEST:
            # Answer in a task: the Klyvo request must not hold up the bot's frames.
            task = self.create_task(self._answer(frame), "klyvo_session")
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
            return

        await self.push_frame(frame, direction)

    async def cleanup(self):
        """Cancel pending session requests and end the Klyvo session."""
        await super().cleanup()
        for task in list(self._tasks):
            await self.cancel_task(task)
        self._tasks.clear()
        if self._opening is not None:
            # The pipeline ended while Klyvo was opening a session: end that one too.
            done, _ = await asyncio.wait({self._opening}, timeout=_OPEN_WAIT_S)
            if done and not self._opening.cancelled() and self._opening.exception() is None:
                self._session = self._opening.result()
            self._opening = None
        await self.end_session()

    async def end_session(self) -> None:
        """End the avatar for this connection (also done when the pipeline ends).

        The page keeps the bot's voice and gets no other session. Safe to call twice.
        """
        self._ended = True
        session, self._session = self._session, None
        if session is not None:
            await self._end(session)

    async def _end(self, session: Session, timeout: float | None = None) -> None:
        try:
            await asyncio.wait_for(asyncio.to_thread(self._client.end_session, session), timeout)
        except Exception as error:  # the session also ends by itself when the page goes quiet
            logger.debug(f"{self}: could not end the Klyvo session: {error!r}")

    async def _answer(self, request: RTVIClientMessageFrame):
        # The page names the session that is over. Only the current one can be replaced: a
        # late request about an older session gets the current one.
        over = request.data.get("session") if isinstance(request.data, dict) else None
        async with self._lock:
            if self._ended:
                await self._over(request)
                return
            if self._session is not None and over and over == self._session.token:
                if self._attempts < self._max_sessions:
                    old, self._session = self._session, None
                    # Usually over already; ending it frees the concurrent session.
                    await self._end(old, timeout=_END_WAIT_S)
                    if self._ended:
                        await self._over(request)
                        return
                else:
                    await self._limit(request)
                    return
            if self._session is None:
                if self._attempts >= self._max_sessions:
                    await self._limit(request)
                    return
                # Refusals count too: a page that keeps asking cannot send Klyvo more
                # than max_sessions requests per connection.
                self._attempts += 1
                try:
                    self._opening = asyncio.ensure_future(
                        self._client.create_session_async(self._avatar_id, **self._options)
                    )
                    opened = await asyncio.shield(self._opening)
                    self._opening = None
                except KlyvoError as error:
                    self._opening = None
                    await self._refused(request, error)
                    return
                if self._ended:  # end_session() was called while Klyvo was opening it
                    await self._end(opened)
                    await self._over(request)
                    return
                self._session = opened
                await self._call_event_handler("on_session_created", opened)
            session = self._session
            if session is None:  # ended by the on_session_created handler
                await self._over(request)
                return
            await self.push_frame(
                RTVIServerResponseFrame(client_msg=request, data=session.to_page())
            )

    async def _over(self, request: RTVIClientMessageFrame):
        await self.push_frame(
            RTVIServerResponseFrame(client_msg=request, error="klyvo_session_refused:ended")
        )

    async def _limit(self, request: RTVIClientMessageFrame):
        logger.warning(f"{self}: Klyvo session limit reached ({self._max_sessions}).")
        await self.push_frame(
            RTVIServerResponseFrame(client_msg=request, error="klyvo_session_limit")
        )

    async def _refused(self, request: RTVIClientMessageFrame, error: KlyvoError):
        code = error.code or "error"
        kind = "unavailable" if self._retryable(error) else "refused"
        await self.push_frame(
            RTVIServerResponseFrame(client_msg=request, error=f"klyvo_session_{kind}:{code}")
        )
        await self._call_event_handler("on_session_error", error)
        # Never a permanent category: Pipecat would mark this processor unusable and a
        # worker with ProcessorUnusablePolicy.END would end the call. A missing avatar
        # must not end the conversation; the page keeps playing the bot's voice.
        await self.push_error(
            f"{self} Klyvo session refused: {code}", exception=error, category=self._category(error)
        )

    @staticmethod
    def _retryable(error: KlyvoError) -> bool:
        return error.status in (0, 429) or error.status >= 500

    @staticmethod
    def _category(error: KlyvoError) -> ErrorCategory:
        if error.status == 0:
            return ErrorCategory.CONNECTIVITY
        if error.status == 429:
            return ErrorCategory.RATE_LIMIT
        if error.status == 402:
            return ErrorCategory.QUOTA
        if error.status >= 500:
            return ErrorCategory.SERVER
        return ErrorCategory.APPLICATION
