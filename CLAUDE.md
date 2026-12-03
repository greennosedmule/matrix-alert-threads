# CLAUDE.md

Guidance for Claude Code when working in this repository.

matrix-alert-threads is a small self-hosted service that posts Prometheus
Alertmanager notifications into a Matrix room as one thread per alert-group
episode, and optionally relays Grafana Cloud IRM state into the same threads.
It is written in Rust and licensed Apache-2.0.

`PLAN.md` is the design and the milestone order; read it before starting work.
`docs/reference.md` holds the payload shapes and API facts the code depends
on, with unconfirmed ones marked CHECK. When you confirm or disprove one,
update that file.

## This repository is public

- Nothing here may name a real host, domain, user, room, cluster or
  organisation. That covers code, tests, fixtures, docs, examples, commit
  messages and branch names. Use `example.com`, `@bot:example.com`,
  `!room:example.com`.
- Fixtures are synthetic. A payload captured from a real system has every
  label value, URL and hostname replaced before it is saved here.
- Deployment specifics belong in the deployer's private repository. If
  `CLAUDE.local.md` exists it holds private context for this checkout; it is
  git-ignored, and nothing from it may be copied into a tracked file.
- Before the first push, and before any release, search the tree and the
  commit log for identifying strings.

## Rules for the code

- Alert content is untrusted input. Escape it before it enters
  `formatted_body`, never emit remote images or raw HTML from it, and always
  set `m.mentions` explicitly so alert text cannot ping anyone.
- The service only sends to Matrix. It never calls `/sync`. A feature that
  needs to receive events is a new design, not an addition.
- It never creates or administers rooms, and refuses to start if a configured
  room is encrypted.
- It makes no writes to Alertmanager or IRM.
- `src/episodes.rs` is pure: no I/O, no clock, no logging side effects that
  matter. It takes state and a notification and returns state and actions.
  Keep every behaviour decision there, so it can be tested without a network.
- Sends are idempotent: check the store for the content hash before sending,
  and record the event ID after.
- Tokens never appear in logs, error messages, metrics labels or `Debug`
  output. Wrap them in a type whose `Debug` prints a placeholder.
- Secrets come from environment variables or files, never from the config
  file or the command line.
- No Matrix SDK. The handful of calls and event shapes are in
  `docs/reference.md`.
- The structured field's prefix lives in one constant. Do not change its value
  without being asked: consumers match on it.
- Copy no code from GPL or AGPL projects (see "Prior art" in
  `docs/reference.md`).

## Working here

- `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings` and
  `cargo test` must pass before a change is called done.
- A behaviour change starts with a test of the state machine: a sequence of
  synthetic notifications and the actions expected from each.
- Comments explain why, and name the failure a choice prevents.
- New dependencies need a reason. Prefer the standard library and the crates
  already listed in `PLAN.md`.
- Commit or push only when asked.
