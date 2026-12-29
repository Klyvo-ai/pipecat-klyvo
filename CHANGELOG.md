# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [0.2.0] - 2026-12-29

### Fixed

- The avatar comes back after its session is over (a long silence or the maximum
  duration): the page asks for a new session as soon as someone speaks, and the processor
  opens it. Before, the page got the session that had already ended and only the voice
  continued.

### Changed

- `max_sessions` defaults to 10 (was 3) and accepts 1 to 50.

## [0.1.0] - 2026-12-12

### Added

- `KlyvoAvatarProcessor`: a pass-through processor that answers the page's
  `klyvo-session` RTVI request with a Klyvo avatar session and ends the session when
  the pipeline ends.
- `on_session_created` and `on_session_error` event handlers.
- One-file example bot (Gemini Live over SmallWebRTC) with its page.
