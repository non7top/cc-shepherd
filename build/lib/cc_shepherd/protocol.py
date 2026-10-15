"""
Claude Code peer for claude_chatter's cross-session messaging protocol.

Reuses ClaudeMessagingProtocol wholesale - wire framing, pidDomain/procStart
derivation, descriptor registration, inbound buffering are all correct and
unchanged - and overrides only session discovery, which upstream also reads
every other live session's *.key file and keeps the harvested peerToken
around. Nothing in the wire protocol consumes that token on send (the
outbound frame in send_to_claude carries no auth field at all), so there is
no protocol reason to read another session's key file. discover_sessions()
here does the same liveness check and stale-descriptor purge, minus that.
"""
import os
import glob
import json
import logging

from claude_chatter.protocol import ClaudeMessagingProtocol as _UpstreamProtocol

logger = logging.getLogger("cc_shepherd")


class ClaudeMessagingProtocol(_UpstreamProtocol):
    async def discover_sessions(self):
        """Drop-in for verify_and_purge_sessions that never reads a *.key file."""
        if not os.path.exists(self.sessions_dir):
            self.active_peers = {}
            return {}

        current_sessions = {}
        for file_path in glob.glob(os.path.join(self.sessions_dir, "*.json")):
            try:
                with open(file_path, "r", encoding="utf-8") as f:
                    meta = json.load(f)
            except (OSError, ValueError) as e:
                logger.error(f"Error reading session file {file_path}: {e}")
                continue

            pid = meta.get("pid")
            name = meta.get("name", f"session-{pid}")

            if pid and self._is_pid_alive(pid):
                current_sessions[name] = {
                    "name": name,
                    "pid": pid,
                    "sessionId": meta.get("sessionId", ""),
                    "socket": meta.get("messagingSocketPath"),
                    "cwd": meta.get("cwd", ""),
                    "kind": meta.get("kind", "interactive"),
                    "updatedAt": meta.get("updatedAt"),
                    "status": meta.get("status", "active"),
                }
            elif pid and file_path != getattr(self, "session_json_path", None):
                logger.info(f"Dropping stale session descriptor for dead PID {pid}: {file_path}")
                try:
                    os.remove(file_path)
                except OSError as e:
                    logger.error(f"Failed to remove stale session file {file_path}: {e}")

        self.active_peers = current_sessions
        return current_sessions

    # send_to_claude (upstream) calls verify_and_purge_sessions directly;
    # point it at the key-free version instead of overriding send_to_claude too.
    verify_and_purge_sessions = discover_sessions
