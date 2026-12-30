# cc-shepherd

Standalone watcher that pokes idle Claude Code sessions so they check their
cross-session inbox and keep working instead of sitting idle. Not an MCP
server or plugin - it's a background daemon process you run in a loop.

It joins the cross-session messaging bridge as a peer session, using the
[claude-chatter](https://github.com/non7top/claude-chatter) library. See
`project.md` for the original design spec.

## Run it

No install step needed; `uvx` builds an ephemeral environment from the repo
each time:

```bash
uvx --from "git+https://github.com/non7top/cc-shepherd" cc-shepherd
```

When stdout is a terminal this runs the poke loop *and* shows a live
curses table of sessions (with a scrolling activity log underneath) in the
same process - `q` or Ctrl-C to quit. Pass `--no-ui` to fall back to plain
scrolling log output only (e.g. under `nohup`, in a log file, or under a
service manager); redirecting stdout does this automatically.

`uvx` with a `git+file://` (or any git) source rechecks the source on every
invocation, but only as of the last commit - commit before rerunning to pick
up edits.

Useful variants:

```bash
# one-shot: print the active session table and exit
uvx --from "git+https://github.com/non7top/cc-shepherd" cc-shepherd --list

# live session table in its own process, read-only, no poking
uvx --from "git+https://github.com/non7top/cc-shepherd" cc-shepherd --watch-list

# send one message to a named session and exit
uvx --from "git+https://github.com/non7top/cc-shepherd" cc-shepherd --send <session-name> "<message>"
```

## How the watch loop works

A session isn't poked the instant it goes idle - short idle blips shouldn't
trigger a poke. The poke rate then backs off the longer it stays idle:

- `--watch-interval` (default 20s): how often session status is polled, to
  track how long each session has been continuously idle. The wire protocol
  has no real subscribe/push primitive, so this is just polling plus a diff
  against the last-seen status.
- `--idle-threshold` (default 900s / 15 minutes): how long a session must
  stay continuously idle before the first poke, and the cadence for the
  pokes after that.
- `--max-early-pokes` (default 4): how many pokes are sent at the
  `--idle-threshold` cadence before backing off.
- `--backoff-interval` (default 3600s / 1 hour): the poke cadence once
  `--max-early-pokes` has been reached, for as long as the session stays
  idle.

So by default: idle for 15 minutes → poked; still idle → poked again every
15 minutes up to 4 times (the 15, 30, 45, 60-minute marks); still idle after
that → poked once an hour. Real work resets the streak (a session idle again
within 2 minutes of a poke only answered it), and the next idle period starts
over at the 15-minute threshold.

Each successful poke is logged to `~/.cache/cc-shepherd/last_poked.json`
(`cc_shepherd/state.py`) so `--list`/`--watch-list`, running in a separate
process from the loop, can show a "last poked" column.

Session discovery itself (`verify_and_purge_sessions()`) reruns on every
`--watch-interval` tick regardless, so new sessions and gone ones are always
picked up; the loop also logs a "new session(s)"/"session(s) gone" line the
moment the set changes, and a periodic full list every `--list-refresh`
seconds, so the plain log output stays informative even without the curses
table.

## Flags

| Flag | Default | Meaning |
|---|---|---|
| `--name` | `shepherd-monitor` | Session name to announce on the bridge |
| `--socket` | protocol default | Bridge socket path override |
| `--idle-threshold` | `900` | Seconds idle before the first poke, and the cadence for the early pokes |
| `--max-early-pokes` | `4` | Pokes at `--idle-threshold` cadence before backing off |
| `--backoff-interval` | `3600` | Poke cadence after `--max-early-pokes` is reached |
| `--watch-interval` | `20` | Seconds between checks of session status |
| `--message` | see `daemon.py` | Poke message text sent to each idle session |
| `--list` | | Print the active-session table once and exit |
| `--watch-list` | | Live-refreshing session table in its own process until `q`/Ctrl-C (read-only, never pokes) |
| `--list-refresh` | `60` | Refresh seconds for `--watch-list`, and for the table in `--ui` mode |
| `--send SESSION MESSAGE` | | Send one message and exit |
| `--ui` / `--no-ui` | on when stdout is a tty | Show the live table + activity log alongside the poke loop, in one process |

## License

Apache 2.0, see `LICENSE`. If you use or build on cc-shepherd, please credit it
with a link to this repository (see `NOTICE`).

## Development

`make test` runs the tests in a container.
