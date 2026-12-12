# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [0.1.0] - 2026-12-12

### Added

- `KlyvoAvatarProcessor`: a pass-through processor that answers the page's
  `klyvo-session` RTVI request with a Klyvo avatar session and ends the session when
  the pipeline ends.
- `on_session_created` and `on_session_error` event handlers.
- One-file example bot (Gemini Live over SmallWebRTC) with its page.
