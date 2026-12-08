<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-12-08T00:00:00Z | Updated: 2026-12-08T00:00:00Z -->

# scripts/lib

## Purpose
The supervisor behind the banker init-dir service scripts in `../` (`start.sh`, `stop.sh`,
`status.sh`, `restart.sh` and their `.cmd` twins). Copied from the init-dir template; nothing in
`src/` imports it.

## Key Files

| File | Description |
|------|-------------|
| `service.mjs` | Reads `../service.conf`, starts its `command=` from the repo root under a detached supervisor, writes stdout and stderr to `logs/<name>.out.log` and `logs/<name>.err.log` with 100 MB rotation (7 files per stream), keeps `logs/<name>.pid`, and stops, reports or restarts the service. Needs Node 18+ |

## For AI Agents

### Working In This Directory
- The root `.gitignore` ignores every `lib/` directory (a Python packaging rule) and re-includes
  this one with `!/scripts/lib/`; keep that negation, or a clone loses `service.mjs` and
  `./scripts/start.sh` stops working.
- The behavior and the tuning variables (`SERVICE_LOG_ROTATE_BYTES`, `SERVICE_STOP_GRACE_MS`,
  `SERVICE_START_CHECK_MS`) are described in `../README.md`.

### Testing Requirements
No test in this repository covers it. `./scripts/status.sh` exits 1 when nothing runs, and
`./scripts/start.sh` exits 2 while `command=` in `../service.conf` is empty.

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
