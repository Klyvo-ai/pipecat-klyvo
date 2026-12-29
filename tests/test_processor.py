import asyncio

import pytest
from klyvo import KlyvoError, LimitExceeded, NetworkError, NotFound, Session
from pipecat.frames.frames import ErrorFrame, TextFrame
from pipecat.processors.frameworks.rtvi import RTVIClientMessageFrame, RTVIServerResponseFrame
from pipecat.tests.utils import SleepFrame, run_test
from pipecat.utils.errors import ErrorCategory

from pipecat_klyvo import KlyvoAvatarProcessor


class FakeKlyvo:
    """Stands in for klyvo.Klyvo: no network."""

    def __init__(self, errors=None, delay=0.0):
        self.errors = list(errors or [])
        self.delay = delay
        self.created = []
        self.ended = []

    async def create_session_async(self, avatar_id, **options):
        await asyncio.sleep(self.delay)
        if self.errors:
            raise self.errors.pop(0)
        session = Session(
            token=f"tok-{len(self.created) + 1}",
            avatar_id=avatar_id,
            expires_at=2_000_000_000,
            api_url="https://api.klyvo-ai.com",
        )
        self.created.append((avatar_id, options))
        return session

    def end_session(self, session):
        self.ended.append(session.token)


def request(msg_id="1", type_="klyvo-session", **data):
    return RTVIClientMessageFrame(msg_id=msg_id, type=type_, data=data)


async def test_answers_the_session_request():
    fake = FakeKlyvo()
    processor = KlyvoAvatarProcessor(avatar_id="av-1", client=fake, max_idle_s=120)
    created = []

    @processor.event_handler("on_session_created")
    async def on_created(_processor, session):
        created.append(session)

    down, _ = await run_test(
        processor,
        frames_to_send=[request(), SleepFrame(0.3)],
        expected_down_frames=[RTVIServerResponseFrame],
    )
    response = down[0]
    assert response.client_msg.msg_id == "1"
    assert response.error is None
    assert response.data == {
        "session": "tok-1",
        "avatar": "av-1",
        "api": "https://api.klyvo-ai.com",
    }
    assert fake.created == [("av-1", {"ttl_s": 600, "max_idle_s": 120})]
    assert [s.token for s in created] == ["tok-1"]
    # the pipeline ended: the session is closed, which frees the concurrent session
    assert fake.ended == ["tok-1"]


async def test_reuses_the_open_session():
    fake = FakeKlyvo(delay=0.05)
    processor = KlyvoAvatarProcessor(avatar_id="av-1", client=fake)
    down, _ = await run_test(
        processor,
        frames_to_send=[request("1"), request("2"), SleepFrame(0.4)],
        expected_down_frames=[RTVIServerResponseFrame, RTVIServerResponseFrame],
    )
    assert [f.data["session"] for f in down] == ["tok-1", "tok-1"]
    assert len(fake.created) == 1
    assert fake.ended == ["tok-1"]


async def test_other_frames_pass_through():
    fake = FakeKlyvo()
    processor = KlyvoAvatarProcessor(avatar_id="av-1", client=fake)
    down, _ = await run_test(
        processor,
        frames_to_send=[request("1", "something-else"), SleepFrame(0.1), TextFrame("hello")],
        expected_down_frames=[RTVIClientMessageFrame, TextFrame],
    )
    assert down[0].type == "something-else"
    assert down[1].text == "hello"
    assert fake.created == [] and fake.ended == []


@pytest.mark.parametrize(
    ("error", "kind", "category"),
    [
        (NotFound("no such avatar", "avatar_not_found", 404), "refused", ErrorCategory.APPLICATION),
        (
            LimitExceeded("all sessions in use", "session_limit", 429),
            "unavailable",
            ErrorCategory.RATE_LIMIT,
        ),
        (NetworkError("no answer", "network", 0), "unavailable", ErrorCategory.CONNECTIVITY),
        (KlyvoError("down", "server_error", 503), "unavailable", ErrorCategory.SERVER),
        (KlyvoError("no minutes", "minutes_exhausted", 402), "refused", ErrorCategory.QUOTA),
    ],
)
async def test_refusal_does_not_end_the_bot(error, kind, category):
    fake = FakeKlyvo(errors=[error])
    processor = KlyvoAvatarProcessor(avatar_id="av-1", client=fake)
    errors = []

    @processor.event_handler("on_session_error")
    async def on_error(_processor, e):
        errors.append(e)

    down, up = await run_test(
        processor,
        frames_to_send=[request(), SleepFrame(0.3)],
        expected_down_frames=[RTVIServerResponseFrame],
        expected_up_frames=[ErrorFrame],
    )
    assert down[0].error == f"klyvo_session_{kind}:{error.code}"
    assert down[0].data is None
    assert up[0].fatal is False
    assert up[0].category == category
    assert errors == [error]
    assert fake.ended == []


async def test_session_requests_are_capped():
    fake = FakeKlyvo(errors=[NetworkError("no answer", "network", 0)] * 5)
    processor = KlyvoAvatarProcessor(avatar_id="av-1", client=fake, max_sessions=2)
    down, _ = await run_test(
        processor,
        frames_to_send=[
            request("1"),
            SleepFrame(0.1),
            request("2"),
            SleepFrame(0.1),
            request("3"),
            SleepFrame(0.2),
        ],
        expected_down_frames=[RTVIServerResponseFrame] * 3,
        expected_up_frames=[ErrorFrame, ErrorFrame],
    )
    assert [f.error for f in down] == [
        "klyvo_session_unavailable:network",
        "klyvo_session_unavailable:network",
        "klyvo_session_limit",
    ]
    assert len(fake.errors) == 3  # only two requests reached Klyvo


async def test_opens_a_new_session_when_the_page_says_it_is_over():
    fake = FakeKlyvo(delay=0.02)
    processor = KlyvoAvatarProcessor(avatar_id="av-1", client=fake)
    down, _ = await run_test(
        processor,
        frames_to_send=[
            request("1"),
            SleepFrame(0.2),
            request("2", session="tok-1"),
            SleepFrame(0.2),
            request("3", session="tok-1"),  # late request about the old one: gets the current
            SleepFrame(0.2),
        ],
        expected_down_frames=[RTVIServerResponseFrame] * 3,
    )
    assert [f.data["session"] for f in down] == ["tok-1", "tok-2", "tok-2"]
    assert len(fake.created) == 2
    assert fake.ended == ["tok-1", "tok-2"]


async def test_new_session_after_a_failed_renewal():
    fake = FakeKlyvo()
    processor = KlyvoAvatarProcessor(avatar_id="av-1", client=fake)

    @processor.event_handler("on_session_created")
    async def on_created(_processor, session):
        if session.token == "tok-1":
            fake.errors.append(NetworkError("no answer", "network", 0))

    down, _ = await run_test(
        processor,
        frames_to_send=[
            request("1"),
            SleepFrame(0.2),
            request("2", session="tok-1"),
            SleepFrame(0.2),
            request("3", session="tok-1"),
            SleepFrame(0.2),
        ],
        expected_down_frames=[RTVIServerResponseFrame] * 3,
        expected_up_frames=[ErrorFrame],
    )
    assert down[1].error == "klyvo_session_unavailable:network"
    assert down[2].data["session"] == "tok-2"


async def test_ended_on_purpose_stays_ended():
    fake = FakeKlyvo()
    processor = KlyvoAvatarProcessor(avatar_id="av-1", client=fake)

    @processor.event_handler("on_session_created")
    async def on_created(_processor, _session):
        asyncio.get_running_loop().call_later(
            0.1, lambda: asyncio.ensure_future(processor.end_session())
        )

    down, _ = await run_test(
        processor,
        frames_to_send=[
            request("1"),
            SleepFrame(0.4),
            request("2", session="tok-1"),
            SleepFrame(0.2),
        ],
        expected_down_frames=[RTVIServerResponseFrame] * 2,
    )
    assert down[1].error == "klyvo_session_refused:ended"
    assert len(fake.created) == 1
    assert fake.ended == ["tok-1"]


async def test_ended_while_the_session_is_opening():
    fake = FakeKlyvo(delay=0.4)
    processor = KlyvoAvatarProcessor(avatar_id="av-1", client=fake)
    asyncio.get_running_loop().call_later(
        0.2, lambda: asyncio.ensure_future(processor.end_session())
    )
    down, _ = await run_test(
        processor,
        frames_to_send=[request("1"), SleepFrame(0.9)],
        expected_down_frames=[RTVIServerResponseFrame],
    )
    assert down[0].error == "klyvo_session_refused:ended"
    assert fake.ended == ["tok-1"]
    assert processor.session is None


async def test_ended_by_the_created_handler():
    fake = FakeKlyvo()
    processor = KlyvoAvatarProcessor(avatar_id="av-1", client=fake)
    processor._event_handlers["on_session_created"].is_sync = True

    @processor.event_handler("on_session_created")
    async def on_created(_processor, _session):
        await processor.end_session()

    down, _ = await run_test(
        processor,
        frames_to_send=[request("1"), SleepFrame(0.3)],
        expected_down_frames=[RTVIServerResponseFrame],
    )
    assert down[0].error == "klyvo_session_refused:ended"
    assert fake.ended == ["tok-1"]


async def test_pipeline_that_ends_while_opening_leaves_no_session():
    fake = FakeKlyvo(delay=0.6)
    processor = KlyvoAvatarProcessor(avatar_id="av-1", client=fake)
    await run_test(
        processor, frames_to_send=[request("1"), SleepFrame(0.1)], expected_down_frames=[]
    )
    assert len(fake.created) == 1
    assert fake.ended == ["tok-1"]


async def test_renewals_are_capped():
    fake = FakeKlyvo()
    processor = KlyvoAvatarProcessor(avatar_id="av-1", client=fake, max_sessions=2)
    down, _ = await run_test(
        processor,
        frames_to_send=[
            request("1"),
            SleepFrame(0.2),
            request("2", session="tok-1"),
            SleepFrame(0.2),
            request("3", session="tok-2"),
            SleepFrame(0.2),
        ],
        expected_down_frames=[RTVIServerResponseFrame] * 3,
    )
    assert down[2].error == "klyvo_session_limit"
    assert len(fake.created) == 2
    assert fake.ended == ["tok-1", "tok-2"]


def test_needs_an_avatar(monkeypatch):
    monkeypatch.delenv("KLYVO_AVATAR_ID", raising=False)
    with pytest.raises(ValueError):
        KlyvoAvatarProcessor(client=FakeKlyvo())
    with pytest.raises(ValueError):
        KlyvoAvatarProcessor(avatar_id="av-1", client=FakeKlyvo(), max_sessions=0)


def test_avatar_from_the_environment(monkeypatch):
    monkeypatch.setenv("KLYVO_AVATAR_ID", "av-env")
    assert KlyvoAvatarProcessor(client=FakeKlyvo()).avatar_id == "av-env"
