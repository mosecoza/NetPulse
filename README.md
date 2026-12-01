# NetPulse Local

NetPulse Local is a local network diagnostics daemon and web dashboard.
The requirements and phased acceptance gates are in [SPEC.md](SPEC.md).

Stack: Python 3.11+, FastAPI on Uvicorn, SQLite (WAL), and a vanilla JavaScript
dashboard with Chart.js (planned, Phase 3).

## Status

Phase 1 (core engine, state machine and persistence) is in progress. Implemented:

| Area | Module | Gate coverage |
| --- | --- | --- |
| Loopback hardening: Host/Origin/token checks for HTTP and WebSocket, per-boot token file | `api/middleware.py`, `core/security.py` | Gate 4: `tests/test_localhost_security.py` |
| ULID trace IDs, structured JSON logs, standard error envelope | `core/trace.py`, `core/ids.py`, `core/errors.py` | Gate 5: `tests/test_trace.py`, `tests/test_idempotency.py` |
| Dual clock (UTC wall clock, monotonic durations) with step and regression guards | `core/clock.py` | Gate 6: `tests/test_clock.py` |
| SQLite WAL schema, 3,600-sample ring buffer, minute and daily rollups, retention | `storage/` | `tests/test_storage_db.py`, `tests/test_rollups_and_metrics.py` |
| Quota pruning with batched `incremental_vacuum` | `storage/quota.py` | Gate 3: `tests/test_quota_and_workers.py` (timing remains close to the limit on this host) |
| Persistent idempotency, startup reconciliation, job service with a fake runner | `storage/idempotency.py`, `core/jobs.py` | Gate 2: `tests/test_idempotency.py` |
| Graceful shutdown (10 s deadline, `SERVER_SHUTDOWN`, child reaping) | `runtime.py`, `core/lifecycle.py` | Gate 7: `tests/test_shutdown.py`, `tests/test_shutdown_process.py` |
| Module A state machines, gateway discovery, ICMP/TCP/DNS probes and collector | `diagnostics/` | Gate 1: simulated probe faults, ring samples and persisted event lifecycle in `tests/test_collector.py` |

The daemon probes the detected IPv4 gateway, 1.1.1.1 and 9.9.9.9, with TCP fallback
and DNS/DoH checks. It rechecks the gateway every 30 seconds; if discovery or
unprivileged ICMP is unavailable, collection pauses and retries. The Phase 2 ARP/UDP
fallback is not implemented. Windows loopback ICMP was tested; live external probes
and Linux/macOS drivers have not been verified here. On Windows, system resolver
errors may not distinguish NXDOMAIN from an unreachable DNS server, potentially
missing a DNS failure. Faults still open at restart remain recorded with unknown end
times and durations; startup logs their count rather than inventing elapsed times.

Not implemented yet: real speedtest and ISP-probe endpoints (Phases 3 and 4), Wi-Fi
collection, the capability endpoint (Phase 2), and the dashboard. There is no
production job runner.

Gate 7 is verified on Windows (`CTRL_BREAK` stop and forced kill). The POSIX `SIGTERM`
path uses the same Uvicorn mechanism but has not been run here.

## Project layout

- `src/netpulse/` — Python daemon package:
  - `api/` — REST and WebSocket interfaces and middleware.
  - `core/` — configuration, security, clocks, tracing, jobs, lifecycle.
  - `diagnostics/` — probes and diagnostic state machines.
  - `storage/` — SQLite persistence, rollups and retention.
  - `runtime.py` — composition, startup reconciliation, graceful shutdown.
  - `main.py` — loopback-only server entry point.
- `frontend/` — browser dashboard assets.
- `tests/` — automated tests; `shutdown_server.py` is a test-only server.

## Development setup

Requires Python 3.11 or later. From the project root:

```powershell
py -3 -m venv .venv
.\.venv\Scripts\python -m pip install -e ".[dev]"
.\.venv\Scripts\python -m ruff check src tests
.\.venv\Scripts\python -m unittest discover -s tests
.\.venv\Scripts\python -m build
.\.venv\Scripts\python -m twine check --strict "dist/*"
```

On macOS or Linux, use `python3 -m venv .venv` and
`.venv/bin/python` in place of `.\.venv\Scripts\python`. The suite seeds a 460 MB
database for the quota gate and starts real
server processes for the shutdown gate.

Run the daemon with `netpulse` (or `python -m netpulse.main`). It binds to
`127.0.0.1:8080` only; set `NETPULSE_PORT` or `NETPULSE_DATA_DIR` to change the port
or data directory. Each boot writes a new session token to `session.token` in the data
directory (`%LOCALAPPDATA%\NetPulse` on Windows, `~/.config/netpulse` elsewhere),
readable only by the current user. `/api/*` requests need the `X-NetPulse-Token`
header and `/ws/*` handshakes need `?token=`. There are no application endpoints yet
beyond `/api/openapi.json`.

## Automation and releases

Pull requests and pushes to `master` run Ruff, Python compilation, the full
unittest suite, and package build validation in GitHub Actions. Python
3.12 and 3.13 also receive installed-package smoke tests. CodeQL scans Python on
pull requests, pushes, and weekly.

Publishing starts from a **published** GitHub Release, not from a tag alone.
Create a stable `vX.Y.Z` tag whose version exactly matches `project.version` in
`pyproject.toml`. The workflow validates the match, builds the wheel and source
distribution, publishes `netpulse-local` to PyPI, builds multi-platform images for
`ghcr.io/mosecoza/netpulse`, and attaches the Python distributions to that
GitHub Release. Drafts and GitHub pre-releases do not publish.

Before the first PyPI release, configure a PyPI trusted publisher for:

- owner and repository: `mosecoza/NetPulse`;
- workflow: `release.yml`;
- GitHub environment: `pypi`.

No PyPI token belongs in this repository. Create the `pypi` GitHub environment
with appropriate required reviewers if desired. GHCR uses the workflow's
short-lived `GITHUB_TOKEN`; repository Actions settings must allow package write
access.

To build and run the container locally:

```powershell
docker build -t netpulse-local .
docker run --rm --name netpulse --network host `
  -v netpulse-data:/var/lib/netpulse `
  netpulse-local
```

NetPulse deliberately binds to `127.0.0.1`, not `0.0.0.0`. The example therefore
uses host networking, which is supported on Linux hosts and some Docker Desktop
configurations; ordinary bridge networking cannot reach the container's loopback
listener or give it the host's network interfaces. The data volume keeps SQLite
and the per-boot token under `/var/lib/netpulse`.

Agent and parallel-work rules: [.github/copilot-instructions.md](.github/copilot-instructions.md).
