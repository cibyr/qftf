# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

`qftf` ("QR code File TransFer") is a single-binary Rust CLI that sends a file p2p between two computers over [iroh](https://www.iroh.computer/). A third device (a phone running the companion web app, [qftf-web](https://github.com/cibyr/qftf-web/)) brokers the connection by scanning QR codes shown by each computer — no codes are typed by hand.

## Commands

- Build: `cargo build` (or `cargo build --release`)
- Run as receiver: `cargo run` (no args)
- Run as sender: `cargo run -- path/to/file`
- Lint: `cargo clippy`
- Format: `cargo fmt`
- Tests: `cargo test` (the protocol tests run whole transfers between local endpoints; no GUI or network needed)
- Protocol library only, as qftf-web builds it: `cargo check --lib --no-default-features`

FLTK needs system GUI/graphics libraries to build and run. The exact apt packages are listed under `[dist.dependencies.apt]` in `dist-workspace.toml` (cairo, fontconfig, GL, pango, X11/Xcursor/Xft, libpng).

Set `QFTF_URL_PREFIX` to point QR codes at a different web-app base URL (e.g. a local qftf-web dev server) instead of the default `https://cibyr.github.io/qftf-web/`.

## Architecture

Two source files, and one Cargo feature that separates them:

- `src/lib.rs` — the protocol, shared with qftf-web (which depends on this crate with `default-features = false`). It has the wire constants (`ALPN`, `TX_PREFIX`/`RX_PREFIX`, `MAX_QR_BYTES`, `TRANSFER_OK`), the `FileTransfer` struct, the QR-code URL builders (`tx_url`, `rx_url`), and each party's side of the handshake: `initiate` for the web app, `wait_for_receiver` + `Upload::send` for the sender, `wait_for_transfer` + `Download::receive` for the receiver. It must keep building for `wasm32-unknown-unknown`, so no filesystem, no GUI, and timers only via `n0_future::time`. **Changing the constants, the `FileTransfer` JSON, or the order of events on the wire is a breaking protocol change**, and released versions of qftf and qftf-web are in use.
- `src/main.rs` — the desktop app, behind the default `gui` feature (FLTK, QR rendering, files, tokio runtime). `main` dispatches on argc: 0 args → `receive_file`, 1 arg → `send_file`.

### Post-quantum key exchange

Connections prefer the X25519MLKEM768 hybrid key exchange, so traffic a relay records today can't be decrypted later with a quantum computer. This is iroh's own support (1.7+), chosen by which TLS backend feature is on, and the library enables neither: the `gui` feature turns on `iroh/tls-aws-lc-rs` (no ring in the desktop build), and qftf-web turns on `iroh/tls-ring-ml-kem`, because aws-lc-rs doesn't build for wasm. Don't call `Builder::crypto_provider`; the presets pick the right one. Classical groups are still offered, so peers up to 1.0.0 connect without post-quantum protection, and only the key exchange is post-quantum — authentication is still Ed25519 endpoint keys. The library tests cover both the hybrid and the fallback.

### The three-party handshake

There is no direct sender↔receiver discovery; the phone web app wires them together:

1. **Sender** binds an iroh `Endpoint`, stats the file, generates a random 8-byte `token`, and serializes a `FileTransfer` struct (its `EndpointAddr`, file name, size, token) into the QR-code URL as `<prefix>#qftf-tx:<json>`.
2. **Receiver** binds an `Endpoint` and shows `<prefix>#qftf-rx:<EndpointAddr json>`.
3. The phone scans both QR codes, connects to the **receiver**, and pushes it the sender's `FileTransfer` JSON over a uni stream.
4. The receiver connects directly to the sender, opens a bi stream, and writes back the `token`. The sender verifies `token` matches before streaming the file (a connection with the wrong token is dropped and the sender keeps waiting). The token is the only authorization — it proves the connecting peer learned the details via the QR brokering.
5. The sender waits until the receiver has acknowledged the whole stream, then closes the connection with `TRANSFER_OK`. The receiver checks it got exactly `size` bytes, waits briefly for that close, and closes with `TRANSFER_OK` itself. Versions up to 1.0.0 just exit at this point, which both sides tolerate.

### UI / async structure

The GUI is FLTK (`UI` struct in `main.rs`): a window showing the QR code as an SVG image, swapped for a text progress display once transfer starts. The app is `#[tokio::main]`; `run` spawns the network work as a task that reports back to the FLTK event loop via an `app::channel::<Event>()` (`Started`, `Progress`, `Finished(Result)`), and `UI::display_progress` drives `app.wait()` and drains those events. The task's result becomes the exit status; closing the window early is an error. `run` always finishes with `endpoint.close().await` so the peer is told we're going. The receiver writes through `PartialFile`, which deletes the file again unless the transfer completed.

## Releases

Releases are built by [cargo-dist](https://axodotdev.github.io/cargo-dist) (`dist-workspace.toml`, `.github/workflows/release.yml`) and triggered by pushing a version git tag (e.g. `v0.2.0`). It produces shell/powershell/msi installers for macOS (arm64/x64), Linux x64 (gnu), and Windows x64. `.github/workflows/release.yml` and `wix/` are generated by cargo-dist — regenerate them with `dist` rather than hand-editing.


<!-- BEGIN BEADS INTEGRATION v:1 profile:minimal hash:1105d646 -->
## Beads Issue Tracker

This project uses **bd (beads)** for issue tracking. Run `bd prime` to see full workflow context and commands.

### Quick Reference

```bash
bd ready              # Find available work
bd show <id>          # View issue details
bd update <id> --claim  # Claim work
bd close <id>         # Complete work
```

### Rules

- Use `bd` for ALL task tracking — do NOT use TodoWrite, TaskCreate, or markdown TODO lists
- Run `bd prime` for detailed command reference and session close protocol
- Use `bd remember` for persistent knowledge — do NOT use MEMORY.md files

**Architecture in one line:** issues live in a local Dolt DB; sync uses `refs/dolt/data` on your git remote; `.beads/issues.jsonl` is a passive export. See https://github.com/gastownhall/beads/blob/main/docs/core-concepts/sync-concepts.md for details and anti-patterns.

## Agent Context Profiles

The managed Beads block is task-tracking guidance, not permission to override repository, user, or orchestrator instructions.

- **Conservative (default)**: Use `bd` for task tracking. Do not run git commits, git pushes, or Dolt remote sync unless explicitly asked. At handoff, report changed files, validation, and suggested next commands.
- **Minimal**: Keep tool instruction files as pointers to `bd prime`; use the same conservative git policy unless active instructions say otherwise.
- **Team-maintainer**: Only when the repository explicitly opts in, agents may close beads, run quality gates, commit, and push as part of session close. A current "do not commit" or "do not push" instruction still wins.

## Session Completion

This protocol applies when ending a Beads implementation workflow. It is subordinate to explicit user, repository, and orchestrator instructions.

1. **File issues for remaining work** - Create beads for anything that needs follow-up
2. **Run quality gates** (if code changed) - Tests, linters, builds
3. **Update issue status** - Close finished work, update in-progress items
4. **Handle git/sync by active profile**:
   ```bash
   # Conservative/minimal/default: report status and proposed commands; wait for approval.
   git status

   # Team-maintainer opt-in only, unless current instructions forbid it:
   git pull --rebase
   git push
   git status
   ```
5. **Hand off** - Summarize changes, validation, issue status, and any blocked sync/commit/push step

**Critical rules:**
- Explicit user or orchestrator instructions override this Beads block.
- Do not commit or push without clear authority from the active profile or the current user request.
- If a required sync or push is blocked, stop and report the exact command and error.
<!-- END BEADS INTEGRATION -->
