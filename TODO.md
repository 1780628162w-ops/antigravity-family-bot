# Antigravity Family Bot (`antigravity-family-bot`) — Goal, Done & To Do

## Goal

Split one shared Google Antigravity plan among family members using a dedicated Telegram bot, real `agy usage --json` quota readings, a lightweight per-computer token counter (`counter/family-counter.js` via `ntfy.sh`), and a sandboxed Hermes agent (`agent/SOUL.md`).

## Done

- [x] **Core bot & quota split engine (`family_limit.py`)**: Reads live `agy usage --json` readings, splits quota drops across family members using per-computer token counters, alerts on quota milestones, flags uncounted usage, and sends pre-reset weekly summaries.
- [x] **Atomic plan-file safety & share conservation (`7f10e64`, `a996147`, `8595fbc`)**: Ensured all family shares together equal actual usage, prevented reading the plan file while it is being written, and added tests verifying that a half-written plan file changes nothing.
- [x] **Weekly quota calculation, counter concurrency & Contributors (PR #3 — `9686b2e`, `8439b14`, `1fa16d2`)**: Fixed weekly quota calculation and counter accuracy, hardened counter concurrency, resolved quota edge cases, trimmed dead code, and added Contributors documentation.
- [x] **Group chat @mention gating with context buffer (PR #4 — `cc3374a`, `380b6c5`)**: Required `@mention` for group replies while quietly buffering recent group context so replies stay relevant without spamming the chat.
- [x] **Per-computer counter (`counter/family-counter.js`) & Hermes agent (`agent/SOUL.md`)**: Reports model + token counts (never prompt text) via `ntfy.sh`, pauses exhausted models at 100%, and supports natural-language family Q&A plus owner-verified plan updates.
- [x] **Unit test suite (`test/test_family_limit.py`)**: Automated tests with stand-ins for Hermes, Antigravity, Telegram, and `ntfy.sh`.

## To Do

- [ ] **Verify Windows counter one-liner on a real Windows PC**: Test the PowerShell install/remove flow, token reporting, 100% pause behavior, and cleanup on a live Windows machine.
- [ ] **Verify full family onboarding & first weekly reset**: Confirm every family computer has `family-counter.js` running with no persistent uncounted usage, and verify the pre-reset summary + clean weekly reset in live operation.
