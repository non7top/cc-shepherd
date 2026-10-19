# cc-shepherd

Standalone watcher that pokes idle Claude Code sessions so they check their
cross-session inbox and keep working instead of sitting idle. Not an MCP
server or plugin — it's a background daemon process you run in a loop.

It joins the [claude-chatter-mcp](https://github.com/non7top/claude-chatter-mcp)
cross-session messaging bridge as a peer session, using that project's wire
protocol (see `cc_shepherd/protocol.py`), but never reads another session's
`.key` file to act as it — it only sends pokes under its own identity. See
`project.md` for the original design spec.

## Run it

No install step needed; `uvx` builds an ephemeral environment from the repo
each time:

```bash
uvx --from "git+file:///home/hmh/scm/cc-shepherd" cc-shepherd
```

When stdout is a terminal this runs the poke loop *and* shows a live
curses table of sessions (with a scrolling activity log underneath) in the
same process — `q` or Ctrl-C to quit. Pass `--no-ui` to fall back to plain
scrolling log output only (e.g. under `nohup`, in a log file, or under a
service manager); redirecting stdout does this automatically.

`uvx` with a `git+file://` (or any git) source rechecks the source on every
invocation, but only as of the last commit — commit before rerunning to pick
up edits.

Useful variants:

```bash
# one-shot: print the active session table and exit
uvx --from "git+file:///home/hmh/scm/cc-shepherd" cc-shepherd --list

# live session table in its own process, read-only, no poking
uvx --from "git+file:///home/hmh/scm/cc-shepherd" cc-shepherd --watch-list

# send one message to a named session and exit
uvx --from "git+file:///home/hmh/scm/cc-shepherd" cc-shepherd --send <session-name> "<message>"
```

## How the watch loop works

Two independent intervals, both configurable:

- `--watch-interval` (default 20s): how often it polls session status. The
  moment a session's status flips to `idle`, it's poked immediately — this is
  the "subscribe to got-to-idle" behavior from `project.md`. The wire
  protocol itself has no real subscribe/push primitive, so this is
  implemented as polling plus a diff against the last-seen status.
- `--interval` (default 600s / 10 minutes): a session that is *still* idle
  gets re-poked on this cadence, regardless of the watch-interval polling.

Each poke's outcome is logged to `~/.cache/cc-shepherd/last_poked.json`
(`cc_shepherd/state.py`) so `--list`/`--watch-list`, running in a separate
process from the loop, can show a "last poked" column.

Session discovery itself (`protocol.discover_sessions()`) reruns on every
`--watch-interval` tick regardless, so new sessions and gone ones are always
picked up; the loop also logs a "new session(s)"/"session(s) gone" line the
moment the set changes, and a periodic full list every `--list-refresh`
seconds, so the plain log output stays informative even without the curses
table.

## Flags

| Flag | Default | Meaning |
|---|---|---|
| `--name` | derived from cwd | Session name to announce on the bridge |
| `--socket` | protocol default | Bridge socket path override |
| `--interval` | `600` | Seconds between periodic re-pokes of a still-idle session |
| `--watch-interval` | `20` | Seconds between checks for got-to-idle transitions |
| `--message` | see `daemon.py` | Poke message text sent to each idle session |
| `--list` | | Print the active-session table once and exit |
| `--watch-list` | | Live-refreshing session table in its own process until `q`/Ctrl-C (read-only, never pokes) |
| `--list-refresh` | `60` | Refresh seconds for `--watch-list`, and for the table in `--ui` mode |
| `--send SESSION MESSAGE` | | Send one message and exit |
| `--ui` / `--no-ui` | on when stdout is a tty | Show the live table + activity log alongside the poke loop, in one process |
