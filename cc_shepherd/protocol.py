"""
cc-shepherd's peer on top of the claude-chatter library.

The library reads other sessions' *.key files to send their token. cc-shepherd
never does: discovery and inbound handling, the two paths that reach those
reads, are replaced here.
"""
import os
import glob
import json
import logging

from claude_chatter import ClaudeClient, ClaudeWire

logger = logging.getLogger("cc_shepherd")

AGENT = "cc-shepherd"


class ClaudeMessagingProtocol(ClaudeClient):
    def __init__(self, bridge_socket_path=None, session_name=None):
        # No storage: the shared chatter database is not ours to write.
        super().__init__(
            bridge_socket_path=bridge_socket_path, session_name=session_name, enable_storage=False
        )

    async def discover_sessions(self):
        """Live sessions, purging descriptors of dead ones."""
        live = {}
        local_domain = ClaudeWire.local_pid_domain()
        for file_path in sorted(glob.glob(os.path.join(self.sessions_dir, "*.json"))):
            try:
                with open(file_path, "r", encoding="utf-8") as f:
                    meta = json.load(f)
                if ClaudeWire.in_foreign_pid_domain(meta, local_domain):
                    continue
                pid = meta.get("pid")
                if not pid or pid in live:
                    continue
                if ClaudeWire.is_pid_alive(pid, meta.get("procStart")):
                    live[pid] = {
                        "name": meta.get("name", f"session-{pid}"),
                        "pid": pid,
                        "sessionId": meta.get("sessionId", ""),
                        "socket": meta.get("messagingSocketPath"),
                        "status": meta.get("status", "active"),
                        **ClaudeWire.descriptor_identity(meta),
                    }
                elif file_path != self.session_json_path:
                    logger.info(f"Dropping stale session descriptor for dead PID {pid}: {file_path}")
                    os.remove(file_path)
            except (OSError, ValueError) as e:
                logger.error(f"Error handling session file {file_path}: {e}")

        self.active_peers = ClaudeWire.index_peers(live.values())
        return self.active_peers

    # The library's send path calls this name.
    verify_and_purge_sessions = discover_sessions

    async def handle_inbound_client(self, reader, writer):
        """Replies are discarded; the library's handler would read every key file."""
        try:
            while await reader.readline():
                logger.info("Discarded an inbound message.")
        except (OSError, ValueError) as e:
            logger.info(f"Inbound connection dropped: {e}")
        finally:
            writer.close()
