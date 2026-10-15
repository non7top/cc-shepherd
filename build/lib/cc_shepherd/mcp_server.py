"""
MCP stdio entry point. Built on FastMCP, same as claude_chatter's, but
without the Antigravity-specific --prime/enable_push machinery: that exists
only because agy has no native way to wake an idle session, and this is the
Claude Code side, which already has one (the standard tools/list_changed
notification below, plus Claude Code's own idle-wake path).
"""
import os
import json
import signal
import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Any, Dict, Optional

from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import Middleware

from .protocol import ClaudeMessagingProtocol

logger = logging.getLogger("cc_shepherd")

INSTRUCTIONS = (
    "Cross-session messaging for Claude Code. Nothing can interrupt you when "
    "a message arrives, so check read_messages at the start of every turn, "
    "before and after each piece of work, and before going idle or ending "
    "your turn. Do not poll in a loop to wait for a reply: after sending, "
    "end your turn. Always call read_messages after a tools/list_changed "
    "notification; it only signals that something arrived, never carries "
    "the message."
)


class _SessionCaptureMiddleware(Middleware):
    """
    Captures the connected ServerSession into the given holder on every
    incoming message, including the first one, so inbound socket activity can
    notify the host even before any tool has ever been called.
    """
    def __init__(self, holder: Dict[str, Any]):
        self.holder = holder

    async def on_message(self, context, call_next):
        ctx = context.fastmcp_context
        if ctx is not None:
            try:
                self.holder["session"] = ctx.session
            except Exception:
                pass
        return await call_next(context)


def build_mcp_server(protocol: ClaudeMessagingProtocol) -> FastMCP:
    last_session_holder: Dict[str, Any] = {"session": None}
    background_tasks: set = set()

    def notify_mcp_host(method: str, params: Dict[str, Any]):
        session = last_session_holder["session"]
        if session is None:
            logger.warning("No MCP session captured yet; dropping host notification.")
            return
        try:
            task = asyncio.create_task(session.send_tool_list_changed())
            background_tasks.add(task)
            task.add_done_callback(background_tasks.discard)
        except Exception as e:
            logger.error(f"Failed to send tool_list_changed notification: {e}")

    protocol.on_inbound_message = notify_mcp_host

    @asynccontextmanager
    async def _lifespan(server: FastMCP):
        protocol.register_session_descriptor(session_name=protocol.session_name, kind="bg")
        listener_task = asyncio.create_task(protocol.start_bridge_listener())
        try:
            yield
        finally:
            listener_task.cancel()
            try:
                await listener_task
            except (asyncio.CancelledError, Exception):
                pass
            protocol.cleanup_session_descriptor()
            protocol.cleanup_socket()
            logger.info("cc-shepherd bridge shut down gracefully.")

    mcp = FastMCP(
        name="cc-shepherd",
        version="0.1.0",
        instructions=INSTRUCTIONS,
        lifespan=_lifespan,
        middleware=[_SessionCaptureMiddleware(last_session_holder)],
    )

    @mcp.tool()
    async def list_sessions() -> str:
        """Scans workspace configurations, drops stale descriptors for dead sessions, and returns active Claude sessions."""
        peers = await protocol.discover_sessions()
        return json.dumps(peers, indent=2)

    @mcp.tool()
    async def send_message(session: str, message: str) -> str:
        """Dispatches a message to a target Claude Code session. Fire-and-forget: any real reply arrives later as its own inbound activity, observable via read_messages."""
        result = await protocol.send_to_claude(session_identifier=session, message_content=message)
        if not result.get("success", False):
            raise ToolError(result.get("error", "send_message failed"))
        return json.dumps(result, indent=2)

    @mcp.tool()
    async def read_messages(mark_read: bool = True) -> str:
        """Returns {"messages": {...}} with unread inbound messages (oldest first). Marks them read unless mark_read is set to false."""
        return json.dumps({"messages": protocol.get_unread_messages(mark_read=mark_read)}, indent=2)

    @mcp.tool()
    async def get_responses(msg_id: Optional[str] = None) -> str:
        """Fetches inbound/outbound message history cached by the bridge, regardless of read state."""
        resp = protocol.response_store.get(msg_id, {"error": f"Message ID '{msg_id}' not found."}) if msg_id else protocol.response_store
        return json.dumps(resp, indent=2)

    return mcp


def make_protocol(bridge_socket_path: Optional[str], session_name: Optional[str]) -> ClaudeMessagingProtocol:
    return ClaudeMessagingProtocol(bridge_socket_path=bridge_socket_path, session_name=session_name)


async def run_mcp_server(protocol: ClaudeMessagingProtocol):
    mcp = build_mcp_server(protocol)
    loop = asyncio.get_running_loop()

    def _handle_signal(signum):
        # SIGTERM has no default Python handler, unlike SIGINT - it kills the
        # process immediately, skipping cleanup, so handle it explicitly.
        logger.info(f"Received signal {signum}; cleaning up and exiting.")
        protocol.cleanup_session_descriptor()
        protocol.cleanup_socket()
        os._exit(0)

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _handle_signal, sig)
        except (NotImplementedError, RuntimeError):
            pass

    await mcp.run_stdio_async(show_banner=False)
