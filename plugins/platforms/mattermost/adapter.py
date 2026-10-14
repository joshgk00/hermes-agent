"""Mattermost gateway adapter — REST API v4 + WebSocket via aiohttp (no Mattermost SDK).

Environment variables:
    MATTERMOST_URL              Server URL (e.g. https://mm.example.com)
    MATTERMOST_TOKEN            Bot token or personal-access token
    MATTERMOST_ALLOWED_USERS    Comma-separated user IDs
    MATTERMOST_HOME_CHANNEL     Channel ID for cron/notification delivery
"""

from __future__ import annotations

import asyncio
import json
import logging
import mimetypes
import os
import re
import time
from pathlib import Path
from urllib.parse import unquote as _unquote
from typing import Any, Dict, List, Optional, Tuple

from gateway.config import Platform, PlatformConfig
from gateway.platforms.helpers import MessageDeduplicator
from gateway.platforms.helpers import cancel_task
from gateway.platforms.base import gateway_trust_env, BasePlatformAdapter, ExecApprovalPrompt, SendResult
from gateway.platforms.event import MessageEvent, MessageType
from gateway.platforms._shared import (
    apply_yaml_bridge as _apply_yaml_bridge, env_is_connected as _env_is_connected,
    extra_or_secret as _extra_or_secret, get_scoped_secret as _get_scoped_secret,
    send_error
)

logger = logging.getLogger(__name__)

_Metadata = Optional[dict[str, Any]]

# Server default is 16383, but 4000 is the practical limit for readable messages.
MAX_POST_LENGTH = 4000

# Channel type codes returned by the Mattermost API ("P" private → treat as group).
_CHANNEL_TYPE_MAP = {"D": "dm", "G": "group", "P": "group", "O": "channel"}

_MATTERMOST_DISABLE_MENTIONS_PROPS = {"disable_mentions": True}

_RECONNECT_BASE_DELAY, _RECONNECT_MAX_DELAY, _RECONNECT_JITTER = 2.0, 60.0, 0.2  # exponential backoff
_APPROVAL_REACTION_TTL_SECONDS = 300.0
_APPROVAL_REACTION_MAX_PROMPTS = 256

_POST_WITH_FILE_ERROR = "Failed to post with file"
_MEDIA_MSG_TYPES = (("image/", MessageType.PHOTO), ("audio/", MessageType.VOICE))  # first match wins
_INBOUND_CACHE_EXT = {"image/": ".png", "audio/": ".ogg"}  # mime prefix → default extension for cached media


def _with_mentions_disabled(payload: dict[str, Any]) -> dict[str, Any]:
    """Return a post payload that prevents Mattermost from firing mentions."""
    props, disable = payload.get("props"), _MATTERMOST_DISABLE_MENTIONS_PROPS
    payload["props"] = {**props, **disable} if isinstance(props, dict) else dict(disable)
    return payload


def _channel_id_set(raw: Any) -> set:
    """Parse a list or comma-separated string of channel IDs into a stripped set."""
    items = raw if isinstance(raw, list) else str(raw).split(",")
    return {str(c).strip() for c in items if str(c).strip()}


def _post_result(data: dict[str, Any], error: str) -> SendResult:
    if not data or "id" not in data:
        return SendResult(success=False, error=error)
    return SendResult(success=True, message_id=data["id"])


def _url_filename(url: str, fallback: str) -> str:
    return url.rsplit("/", 1)[-1].split("?")[0] or fallback


def _url_and_token(config) -> tuple[str, str]:
    """(server URL, token): ``config`` first, MATTERMOST_URL / MATTERMOST_TOKEN env fallback."""
    extra = getattr(config, "extra", {}) or {}
    return (extra.get("url") or _get_scoped_secret("MATTERMOST_URL", ""),
            getattr(config, "token", None) or _get_scoped_secret("MATTERMOST_TOKEN", ""))


def check_mattermost_requirements() -> bool:
    """Return True if the Mattermost adapter runtime dependency is available."""
    try:
        import aiohttp
        return True
    except ImportError:
        logger.warning("Mattermost: aiohttp not installed")
        return False


def validate_mattermost_config(config: PlatformConfig) -> bool:
    """Return True when Mattermost has enough config to connect."""
    url, token = _url_and_token(config)
    if not token.strip():
        logger.debug("Mattermost: MATTERMOST_TOKEN not set")
        return False
    if not url.strip():
        logger.warning("Mattermost: MATTERMOST_URL not set")
        return False
    return True


class MattermostAdapter(BasePlatformAdapter):
    """Gateway adapter for Mattermost (self-hosted or cloud)."""

    splits_long_messages = True  # send() chunks via truncate_message(MAX_POST_LENGTH)
    serial_receive_loop = True  # the WebSocket loop awaits each event before reading the next

    def __init__(self, config: PlatformConfig):
        super().__init__(config, Platform.MATTERMOST)
        self._base_url, self._token = _url_and_token(config)
        self._base_url = self._base_url.rstrip("/")
        self._bot_user_id = self._bot_username = ""
        self._session: Any = None  # aiohttp.ClientSession
        self._ws: Any = None  # aiohttp.ClientWebSocketResponse
        self._ws_task: Optional[asyncio.Task] = None
        self._reconnect_task: Optional[asyncio.Task] = None
        self._closing = False
        # Reply mode: "thread" always nests, while follow_thread/smart only
        # preserve a thread that the inbound message already belonged to.
        self._reply_mode: str = (
            config.extra.get("reply_mode", "") or _get_scoped_secret("MATTERMOST_REPLY_MODE", "off")).lower()
        self._last_post_status: Optional[int] = None  # POST-only, read by the broken-thread-root fallback
        self._last_post_error: str = ""
        self._dedup = MessageDeduplicator()
        # Reaction controls are process-local and bounded to one live prompt per session.
        self._approval_reaction_state: dict[str, dict[str, Any]] = {}
        self._approval_post_by_session: dict[str, str] = {}

    def _is_configured_bot_user(self, user_id: str) -> bool:
        """Whether an inbound Mattermost sender is an explicitly configured peer bot.

        Mattermost's posted WebSocket event contains only a sender ID, not a bot flag.  Keep the
        classification opt-in: an unknown account stays a human rather than silently changing its
        authorization or delivery behavior. ``bot_users`` in config.yaml is read by the base
        ``build_source``; ``MATTERMOST_BOT_USERS`` is its env spelling.
        """
        return str(user_id) in _channel_id_set(_get_scoped_secret("MATTERMOST_BOT_USERS", ""))

    # --- HTTP helpers ---

    def _headers(self) -> dict[str, str]:
        return {**self._auth_header(), "Content-Type": "application/json"}

    def _auth_header(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._token}"}

    async def _api(self, method: str, path: str, payload: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        """{method} /api/v4/{path}; POST also records _last_post_status/_last_post_error."""
        import aiohttp
        if ".." in path:
            logger.error("MM API path traversal blocked: %s", path)
            return {}
        url = f"{self._base_url}/api/v4/{path.lstrip('/')}"
        is_post = method == "POST"
        if is_post:
            self._last_post_status, self._last_post_error = None, ""
        kwargs: dict[str, Any] = {"headers": self._headers()}
        if payload is not None:
            kwargs["json"] = payload
        if method != "PUT":  # PUT relies on the session default timeout
            kwargs["timeout"] = aiohttp.ClientTimeout(total=30)
        try:
            async with getattr(self._session, method.lower())(url, **kwargs) as resp:
                if is_post:
                    self._last_post_status = resp.status
                if resp.status >= 400:
                    body = await resp.text()
                    if is_post:
                        self._last_post_error = body or ""
                    logger.error("MM API %s %s → %s: %s", method, path, resp.status, body[:200])  # health: allow HX017 -- server error body, not a message
                    return {}
                return await resp.json()
        except aiohttp.ClientError as exc:
            if is_post:
                self._last_post_error = str(exc)
            logger.error("MM API %s %s network error: %s", method, path, exc)
            return {}

    async def _api_get(self, path: str) -> dict[str, Any]:
        return await self._api("GET", path)

    async def _api_post(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._api("POST", path, payload)

    def _last_post_failure_is_broken_thread_root(self) -> bool:
        """Return True only for clear invalid/missing Mattermost thread roots."""
        body = (self._last_post_error or "").lower()
        if self._last_post_status not in {400, 404} or not body:
            return False
        return (any(marker in body for marker in ("root_id", "rootid", "root id", "thread", "post"))
                and any(marker in body for marker in ("invalid", "not found", "does not exist", "missing")))

    async def _post_preserving_thread(
        self, chat_id: str, payload: dict[str, Any], metadata: _Metadata) -> dict[str, Any]:
        """Post once, optionally falling back flat for final notify content."""
        data = await self._api_post("posts", payload)
        if (data or "root_id" not in payload or not (isinstance(metadata, dict) and metadata.get("notify"))
                or not self._last_post_failure_is_broken_thread_root()):
            return data
        flat_payload = {k: v for k, v in payload.items() if k != "root_id"}
        body = str(flat_payload.get("message") or "")
        flat_payload["message"] = self.warning_text(
            ("⚠️ Mattermost thread delivery failed; posting final reply in channel.\n\n" + body).strip(), body)
        logger.warning("Mattermost: falling back to flat channel delivery for notify-worthy post in %s", chat_id)
        return await self._api_post("posts", flat_payload)

    async def _post_message(self, chat_id: str, message: str, reply_to: Optional[str], metadata: _Metadata,
                            file_ids: Optional[list[str]] = None) -> dict[str, Any]:
        """Build a mentions-disabled post payload (+ optional root_id) and post it."""
        base: dict[str, Any] = {"channel_id": chat_id, "message": message}
        if file_ids is not None:
            base["file_ids"] = file_ids
        payload = _with_mentions_disabled(base)
        if self._reply_mode in {"follow_thread", "smart"}:
            thread_id = metadata.get("thread_id") if isinstance(metadata, dict) else None
            if thread_id:
                payload["root_id"] = str(thread_id)
        elif self._reply_mode == "thread":
            # root_id from reply_to, else metadata["thread_id"]/["root_id"], resolved to the true thread root.
            candidate = reply_to or (
                isinstance(metadata, dict) and (metadata.get("thread_id") or metadata.get("root_id")))
            if candidate:
                payload["root_id"] = await self._resolve_root_id(str(candidate))
        return await self._post_preserving_thread(chat_id, payload, metadata)

    async def _post_with_file(self, chat_id: str, file_id: str, caption: Optional[str], reply_to: Optional[str],
                              metadata: _Metadata) -> SendResult:
        return _post_result(await self._post_message(chat_id, caption or "", reply_to, metadata, [file_id]),
                            _POST_WITH_FILE_ERROR)

    async def _upload_file(self, channel_id: str, file_data: bytes, filename: str,
                           content_type: str = "application/octet-stream") -> Optional[str]:
        """Upload a file and return its file ID, or None on failure."""
        import aiohttp
        form = aiohttp.FormData()
        form.add_field("channel_id", channel_id)
        form.add_field("files", file_data, filename=filename, content_type=content_type)
        async with self._session.post(f"{self._base_url}/api/v4/files", headers=self._auth_header(), data=form,
                                      timeout=aiohttp.ClientTimeout(total=60)) as resp:
            if resp.status >= 400:
                body = await resp.text()
                logger.error("MM file upload → %s: %s", resp.status, body[:200])  # health: allow HX017 -- server error body, not a message
                return None
            infos = (await resp.json()).get("file_infos", [])
            return infos[0]["id"] if infos else None

    # --- Required overrides ---

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        """Connect to Mattermost and start the WebSocket listener."""
        import aiohttp
        if not self._base_url or not self._token:
            logger.error("Mattermost: URL or token not configured")
            return False
        self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30), trust_env=gateway_trust_env())
        self._closing = False
        me = await self._api_get("users/me")
        if not me or "id" not in me:
            logger.error("Mattermost: failed to authenticate — check MATTERMOST_TOKEN and MATTERMOST_URL")
            await self._session.close()
            return False
        self._bot_user_id, self._bot_username = me["id"], me.get("username", "")
        logger.info(
            "Mattermost: authenticated as @%s (%s) on %s", self._bot_username, self._bot_user_id, self._base_url)
        self._ws_task = asyncio.create_task(self._ws_loop())
        self._mark_connected()
        self._wire_plugin_handlers(None)  # plugin-registered native handlers
        if is_reconnect and getattr(self, "gateway_runner", None) is not None:
            from gateway.run import _multiplex_profile_homes
            from hermes_constants import get_hermes_home
            runner = self.gateway_runner
            homes = {get_hermes_home()}
            if getattr(getattr(runner, "config", None), "multiplex_profiles", False):
                homes.update(home for _, home in _multiplex_profile_homes(runner.config))
            try:
                await self.replay_pending_choice_answers(homes)
            except Exception:
                logger.exception("Mattermost pending choice recovery failed after reconnect")
        return True

    async def disconnect(self) -> None:
        self._closing = True
        self._approval_reaction_state.clear()
        self._approval_post_by_session.clear()
        await cancel_task(self._ws_task)
        if self._reconnect_task and not self._reconnect_task.done():
            self._reconnect_task.cancel()
        if self._ws:
            await self._ws.close()
            self._ws = None
        if self._session and not self._session.closed:
            await self._session.close()
        logger.info("Mattermost: disconnected")

    async def _resolve_root_id(self, post_id: str) -> str:
        """Resolve a post_id to its thread root_id (a reply's own ID causes "Invalid RootId parameter")."""
        if not post_id:
            return post_id
        data = await self._api_get(f"posts/{post_id}")
        return data["root_id"] if data and data.get("root_id") else post_id

    async def send(
        self, chat_id: str, content: str, reply_to: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        """Send a message (or multiple chunks) to a channel; reply_to / metadata["thread_id"] is the root post."""
        if not content:
            return SendResult(success=True)
        result = SendResult(success=True)
        for chunk in self.truncate_message(self.format_message(content), MAX_POST_LENGTH):
            result = _post_result(await self._post_message(chat_id, chunk, reply_to, metadata), "Failed to create post")
            if not result.success:
                break
        return result

    async def send_choice_card(self, *, chat_id: str, question: str, choices: list[str],
                               session_key: str, session_id: str, user_id: str, home: str,
                               thread_id: Optional[str] = None, profile: Optional[str] = None,
                               clarify_id: Optional[str] = None, multi_select: bool = False,
                               origin_post_id: Optional[str] = None,
                               origin_owner: Optional[str] = None,
                               route_incarnation: Optional[str] = None) -> SendResult:
        """Explicit registered card emission; ordinary final answers never auto-become cards."""
        from plugins.platforms.mattermost.choice_cards import card_text, register_card
        import uuid
        if not (chat_id and question and choices and session_key and session_id and user_id and home):
            return SendResult(success=False, error="Choice card requires a verified owner and origin")
        session_store = getattr(getattr(self, "gateway_runner", None), "session_store", None)
        if session_store is not None:
            binding = session_store.route_binding(session_key)
            if (binding is None or binding[0] != session_id
                    or (route_incarnation is not None and binding[1] != route_incarnation)):
                return SendResult(success=False, error="Choice card route changed before delivery")
            route_incarnation = binding[1]
        card_id = "Q-" + uuid.uuid4().hex[:10]
        body = card_text(question, choices, card_id=card_id)
        if len(body) > MAX_POST_LENGTH or len(choices) > 4:
            return SendResult(success=False, error="Choice card must fit in one post")
        # A flat DM card is its own reply root. An existing thread stays in that thread;
        # never use the synthetic progress thread on an originally flat message.
        # This is a routing invariant, not a reply-mode preference: even the
        # default flat mode must keep a card issued in a thread in that thread.
        payload = _with_mentions_disabled({"channel_id": chat_id, "message": body,
                                           **({"root_id": thread_id} if thread_id else {})})
        data = await self._api_post("posts", payload)
        result = _post_result(data, "Failed to create choice card")
        if result.success and result.message_id:
            try:
                def register():
                    register_card(home=home, message_id=str(result.message_id), room_id=chat_id,
                                  question=question, choices=choices, user_id=user_id,
                                  session_key=session_key, session_id=session_id,
                                  thread_id=thread_id, profile=profile, clarify_id=clarify_id,
                                  multi_select=multi_select, card_id=card_id, origin_post_id=origin_post_id,
                                  origin_owner=origin_owner,
                                  route_incarnation=route_incarnation)
                if (session_store is not None and not session_store.register_on_route(
                        session_key, (session_id, route_incarnation), register)):
                    # The POST escaped during a route transition. A remote stale card is
                    # not authority; retract it before reporting the failed delivery.
                    await self._api("DELETE", f"posts/{result.message_id}")
                    return SendResult(success=False, error="Choice card route changed during delivery")
                if session_store is None:
                    register()
            except Exception:
                logger.exception("Mattermost: posted choice card could not be registered (post=%s)", result.message_id)
                return SendResult(success=False, error="Choice card registration failed")
        return result

    async def send_clarify(self, chat_id: str, question: str, choices: Optional[list],
                           clarify_id: str, session_key: str, metadata: _Metadata = None) -> SendResult:
        binding = (metadata or {}).get("_mattermost_choice")
        if not choices or not isinstance(binding, dict):
            return await super().send_clarify(chat_id, question, choices, clarify_id, session_key, metadata)
        return await self.send_choice_card(
            chat_id=chat_id, question=question, choices=choices, session_key=session_key,
            clarify_id=clarify_id, **binding)

    async def get_chat_info(self, chat_id: str) -> dict[str, Any]:
        data = await self._api_get(f"channels/{chat_id}")
        if not data:
            return {"name": chat_id, "type": "channel"}
        return {"name": data.get("display_name") or data.get("name") or chat_id,
                "type": _CHANNEL_TYPE_MAP.get(data.get("type", "O"), "channel")}

    # --- Optional overrides ---

    async def send_typing(self, chat_id: str, metadata: _Metadata = None) -> None:
        await self._api_post(f"users/{self._bot_user_id}/typing", {"channel_id": chat_id})

    async def edit_message(self, chat_id: str, message_id: str, content: str, *, finalize: bool = False) -> SendResult:
        payload = _with_mentions_disabled({"message": self.format_message(content)})
        return _post_result(await self._api("PUT", f"posts/{message_id}/patch", payload), "Failed to edit post")

    _EA_REACTIONS = {
        "once": ("✅", "white_check_mark"),
        "session": ("🟦", "large_blue_square"),
        "always": ("♾️", "infinity"),
        "deny": ("❌", "x"),
    }
    _EA_LEGEND = {
        "once": "✅ approve once",
        "session": "🟦 approve for this session",
        "always": "♾️ always allow",
        "deny": "❌ deny",
    }

    def _prune_approval_reaction_state(self) -> None:
        """Remove expired prompts and cap abandoned state even while the adapter stays connected."""
        now = time.monotonic()
        expired = [
            post_id for post_id, state in self._approval_reaction_state.items()
            if float(state.get("expires_at", 0)) <= now]
        for post_id in expired:
            state = self._approval_reaction_state.pop(post_id, None)
            if state:
                self._approval_post_by_session.pop(str(state["session_key"]), None)
        while len(self._approval_reaction_state) >= _APPROVAL_REACTION_MAX_PROMPTS:
            post_id = next(iter(self._approval_reaction_state))
            state = self._approval_reaction_state.pop(post_id)
            self._approval_post_by_session.pop(str(state["session_key"]), None)

    async def _send_exec_approval_prompt(self, prompt: ExecApprovalPrompt) -> SendResult:
        """Render a dangerous-command prompt with Mattermost reaction controls and text fallback."""
        choices = prompt.choices
        message = (
            f"{prompt.text}\n\nReact to choose:\n"
            + "\n".join(self._EA_LEGEND[choice] for choice in choices)
            + "\n\nText fallback: `/approve` or `/deny`."
        )
        result = await self.send(prompt.chat_id, message, metadata=prompt.metadata)
        if not result.success or not result.message_id:
            return result

        self._prune_approval_reaction_state()
        post_id = str(result.message_id)
        chat_type = (await self.get_chat_info(prompt.chat_id)).get("type", "channel")
        old_post_id = self._approval_post_by_session.get(prompt.session_key)
        if old_post_id:
            self._approval_reaction_state.pop(old_post_id, None)
        self._approval_post_by_session[prompt.session_key] = post_id
        self._approval_reaction_state[post_id] = {
            "session_key": prompt.session_key,
            "chat_id": prompt.chat_id,
            "chat_type": chat_type,
            "allowed_choices": set(choices),
            "request_id": prompt.request_id,
            "expires_at": time.monotonic() + _APPROVAL_REACTION_TTL_SECONDS,
        }
        for choice in choices:
            try:
                await self._api_post("reactions", {
                    "user_id": self._bot_user_id,
                    "post_id": post_id,
                    "emoji_name": self._EA_REACTIONS[choice][1],
                })
            except Exception as exc:  # text fallback remains available
                logger.debug("Mattermost: failed to seed approval reaction %s: %s", choice, exc)
        return result

    async def send_image(self, chat_id: str, image_url: str, caption: Optional[str] = None,
                         reply_to: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        return await self._send_url_as_file(chat_id, image_url, caption, reply_to, "image", metadata)

    async def send_image_file(self, chat_id: str, image_path: str, caption: Optional[str] = None,
                              reply_to: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        return await self._send_local_file(chat_id, image_path, caption, reply_to, metadata=metadata)

    async def send_document(
        self, chat_id: str, file_path: str, caption: Optional[str] = None, file_name: Optional[str] = None,
        reply_to: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        return await self._send_local_file(chat_id, file_path, caption, reply_to, file_name, metadata)

    async def send_voice(self, chat_id: str, audio_path: str, caption: Optional[str] = None,
                         reply_to: Optional[str] = None, metadata: _Metadata = None, **kwargs: Any) -> SendResult:
        return await self._send_local_file(chat_id, audio_path, caption, reply_to, metadata=metadata)

    async def send_video(self, chat_id: str, video_path: str, caption: Optional[str] = None,
                         reply_to: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        return await self._send_local_file(chat_id, video_path, caption, reply_to, metadata=metadata)

    def format_message(self, content: str) -> str:
        """Mattermost renders standard Markdown; reduce ![alt](url) to the bare URL (inline preview)."""
        return re.sub(r"!\[([^\]]*)\]\(([^)]+)\)", r"\2", content)

    # --- File helpers ---

    async def _send_url_as_file(self, chat_id: str, url: str, caption: Optional[str], reply_to: Optional[str],
                                kind: str = "file", metadata: _Metadata = None) -> SendResult:
        """Download a URL and upload it as a file attachment (text fallback with the URL on failure)."""
        from gateway.platforms.base import read_httpx_body_with_limit
        from gateway.platforms.helpers import ssrf_checked_aiohttp_get
        from utils.url_safety import is_safe_url

        async def fallback() -> SendResult:  # the URL as text is not the media (#160210)
            sent = await self.send(chat_id, f"{caption or ''}\n{url}".strip(), reply_to, metadata=metadata)
            sent.link_fallback = True
            return sent

        if not is_safe_url(url):
            logger.warning("Mattermost: blocked unsafe URL (SSRF protection)")
            return await fallback()
        import aiohttp
        for attempt in range(3):  # retry 5xx/429 and network errors twice with linear backoff
            try:
                async with ssrf_checked_aiohttp_get(self._session, url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                    if (resp.status >= 500 or resp.status == 429) and attempt < 2:
                        logger.debug("Mattermost download retry %d/2 for %s (status %d)",
                                     attempt + 1, url[:80], resp.status)
                    elif resp.status >= 400:
                        file_data = None  # fall back outside the download's timeout scope
                        break
                    else:
                        file_data = await read_httpx_body_with_limit(
                            resp, media_type="image", body=resp.content.iter_chunked(65536))
                        ct = resp.content_type or "application/octet-stream"
                        break
            except ValueError as exc:  # over the media cap or an SSRF-blocked redirect hop; a retry would repeat it
                logger.warning("Mattermost: refusing %s: %s", url[:80], exc)
                return await fallback()
            except (TimeoutError, aiohttp.ClientError) as exc:
                if attempt == 2:
                    logger.warning("Mattermost: failed to download %s after %d attempts: %s", url, attempt + 1, exc)
                    return await fallback()
            await asyncio.sleep(1.5 * (attempt + 1))
        if file_data is None:
            return await fallback()
        file_id = await self._upload_file(chat_id, file_data, _url_filename(url, f"{kind}.png"), ct)
        return await self._post_with_file(chat_id, file_id, caption, reply_to, metadata) if file_id else await fallback()

    async def _send_local_file(
        self, chat_id: str, file_path: str, caption: Optional[str], reply_to: Optional[str],
        file_name: Optional[str] = None, metadata: _Metadata = None) -> SendResult:
        """Upload a local file and attach it to a post."""
        p = Path(file_path)
        if not p.exists():
            logger.warning("Mattermost: local file not found, skipping: %s", file_path)
            return SendResult(success=True, message_id=None)
        fname = file_name or p.name
        file_id = await self._upload_file(chat_id, p.read_bytes(), fname,
                                          mimetypes.guess_type(fname)[0] or "application/octet-stream")
        if not file_id:
            return SendResult(success=False, error="File upload failed")
        return await self._post_with_file(chat_id, file_id, caption, reply_to, metadata)

    async def _load_batch_image(self, image_url: str, index: int) -> Optional[tuple[bytes, str, str]]:
        """Read a file:// or remote image for a batch post → (data, filename, content_type), or None to skip."""
        import aiohttp
        if image_url.startswith("file://"):
            local_path = _unquote(image_url[7:])
            p = Path(local_path)
            if not p.exists():
                logger.warning("Mattermost: skipping missing image %s", local_path)
                return None
            return p.read_bytes(), p.name, mimetypes.guess_type(p.name)[0] or "image/png"
        from gateway.platforms.base import read_httpx_body_with_limit
        from gateway.platforms.helpers import ssrf_checked_aiohttp_get
        from utils.url_safety import is_safe_url
        if not is_safe_url(image_url):
            logger.warning("Mattermost: blocked unsafe image URL in batch")
            return None
        try:
            async with ssrf_checked_aiohttp_get(self._session, image_url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                if resp.status >= 400:
                    logger.warning("Mattermost: failed to download image (HTTP %d): %s", resp.status, image_url[:80])
                    return None
                file_data = await read_httpx_body_with_limit(
                    resp, media_type="image", body=resp.content.iter_chunked(65536))
                ct = resp.content_type or "image/png"
        except Exception as dl_err:
            logger.warning("Mattermost: download failed for %s: %s", image_url[:80], dl_err)
            return None
        return file_data, _url_filename(image_url, f"image_{index}.png"), ct

    async def send_multiple_images(self, chat_id: str, images: list[tuple[str, str]],
                                   metadata: _Metadata = None, human_delay: float = 0.0) -> SendResult:
        """Send a batch of images as one post; chunked at Mattermost's 5-``file_ids`` cap, each chunk
        falling back to the base per-image loop on failure."""
        if not images:
            return SendResult(success=False, error="no images to send")
        chunks = [images[i:i + 5] for i in range(0, len(images), 5)]  # Mattermost post file_ids cap
        delivered = False
        for chunk_idx, chunk in enumerate(chunks):
            if human_delay > 0 and chunk_idx > 0:
                await asyncio.sleep(human_delay)
            file_ids, caption_parts, retry = [], [], list(chunk)  # retry: refused links already went out
            try:
                for image_url, alt_text in chunk:
                    loaded = await self._load_batch_image(image_url, len(file_ids))
                    if loaded is None and not image_url.startswith("file://"):
                        # Refused/failed remote image already left the reply text: keep the link.
                        await self.send(chat_id, f"{alt_text}\n{image_url}" if alt_text else image_url,
                                        metadata=metadata)
                        retry.remove((image_url, alt_text))
                        continue
                    if alt_text:
                        caption_parts.append(alt_text)
                    if loaded is not None and (fid := await self._upload_file(chat_id, *loaded)):
                        file_ids.append(fid)
                if not file_ids:
                    continue
                logger.info("Mattermost: sending %d image(s) as single post (chunk %d/%d)",
                            len(file_ids), chunk_idx + 1, len(chunks))
                data = await self._post_message(chat_id, "\n".join(caption_parts), None, metadata, file_ids)
                if data and "id" in data:
                    delivered = True
                else:
                    logger.warning("Mattermost: multi-image post failed, falling back")
                    fallback = await super().send_multiple_images(chat_id, retry, metadata, human_delay=human_delay)
                    delivered = delivered or fallback.success
            except Exception as e:
                logger.warning("Mattermost: multi-image send failed (chunk %d/%d), falling back: %s",
                               chunk_idx + 1, len(chunks), e, exc_info=True)
                fallback = await super().send_multiple_images(chat_id, retry, metadata, human_delay=human_delay)
                delivered = delivered or fallback.success
        return SendResult(success=delivered, error=None if delivered else "all images failed to send")

    # --- WebSocket ---

    async def _ws_loop(self) -> None:
        """Connect to the WebSocket and listen for events, reconnecting on failure."""
        import aiohttp
        import random
        delay = _RECONNECT_BASE_DELAY
        while not self._closing:
            try:
                await self._ws_connect_and_listen()
                delay = _RECONNECT_BASE_DELAY  # clean disconnect — reset backoff
            except asyncio.CancelledError:
                return
            except Exception as exc:
                if self._closing:
                    return
                # Permanent auth failure: escalate via the fatal-error hook (a bare return leaves is_connected()
                # healthy with a dead listener). Type-based: substring "401" matching misclassified transient errors.
                if isinstance(exc, aiohttp.WSServerHandshakeError) and exc.status in {401, 403}:
                    logger.error("Mattermost WS auth failed (HTTP %d) — stopping reconnect", exc.status)
                    # Escalate through the fatal-error hook instead of a bare return: the old silent exit
                    # left _running True, so is_connected() kept reporting healthy while the listener was
                    # dead and the gateway was never told (OOF-156 class). Type-based only — the substring
                    # fallback that used to sit below this branch misclassified transient errors whose
                    # message merely contained "401" (#80489).
                    self._set_fatal_error(
                        "mattermost_auth_error",
                        f"Mattermost WebSocket authentication rejected (HTTP {exc.status}). The bot token is "
                        "invalid, revoked, or lacks permission — check MATTERMOST_TOKEN and the bot account in "
                        "the System Console.", retryable=False)
                    await self._notify_fatal_error()
                    return
                logger.warning("Mattermost WS error: %s — reconnecting in %.0fs", exc, delay)
            if self._closing:
                return
            await asyncio.sleep(delay + delay * _RECONNECT_JITTER * random.random())
            delay = min(delay * 2, _RECONNECT_MAX_DELAY)

    async def _ws_connect_and_listen(self) -> None:
        """Single WebSocket session: connect, authenticate, process events."""
        ws_url = re.sub(r"^http", "ws", self._base_url) + "/api/v4/websocket"  # https→wss, http→ws
        logger.info("Mattermost: connecting to %s", ws_url)
        self._ws = await self._session.ws_connect(ws_url, heartbeat=30.0)
        await self._ws.send_json({"seq": 1, "action": "authentication_challenge", "data": {"token": self._token}})
        logger.info("Mattermost: WebSocket connected and authenticated")

        async for raw_msg in self._ws:
            if self._closing:
                return
            kind = raw_msg.type
            if kind in {kind.TEXT, kind.BINARY}:
                try:
                    event = json.loads(raw_msg.data)
                except (json.JSONDecodeError, TypeError):
                    continue
                await self._handle_ws_event(event)
            elif kind in {kind.ERROR, kind.CLOSE, kind.CLOSING, kind.CLOSED}:
                logger.info("Mattermost: WebSocket closed (%s)", kind)
                break

    def _apply_channel_gating(self, channel_id: str, message_text: str) -> Optional[str]:
        """Mention-gate a non-DM post; return the cleaned text, or None to ignore it. allowed_channels is a
        whitelist checked first (@mentions elsewhere are ignored); require_mention (default true) is
        bypassed in free_response_channels."""
        allowed_channels = _channel_id_set(_extra_or_secret(self.config.extra, "allowed_channels", "MATTERMOST_ALLOWED_CHANNELS", blank_is_unset=False))
        if allowed_channels and channel_id not in allowed_channels:
            logger.debug("Mattermost: ignoring message in non-allowed channel: %s", channel_id)
            return None
        require_mention = str(_extra_or_secret(self.config.extra, "require_mention", "MATTERMOST_REQUIRE_MENTION", "true", blank_is_unset=False)
                              ).lower() not in {"false", "0", "no"}
        free_channels = _channel_id_set(
            _extra_or_secret(self.config.extra, "free_response_channels", "MATTERMOST_FREE_RESPONSE_CHANNELS", blank_is_unset=False))
        mention_patterns = [f"@{self._bot_username}", f"@{self._bot_user_id}"]
        has_mention = any(pattern.lower() in message_text.lower() for pattern in mention_patterns)
        if require_mention and channel_id not in free_channels and not has_mention:
            logger.debug("Mattermost: skipping non-DM message without @mention (channel=%s)", channel_id)
            return None
        if has_mention:  # strip the @mention so the agent sees clean input
            for pattern in mention_patterns:
                message_text = re.sub(re.escape(pattern), "", message_text, flags=re.IGNORECASE).strip()
        return message_text

    async def _download_attachments(self, file_ids: list[str]) -> tuple[list[str], list[str]]:
        """Download attachments now (URLs need auth headers downstream tools lack) → (paths, mime types)."""
        import aiohttp
        from gateway.platforms.base import (
            cache_audio_from_bytes_async,
            cache_document_from_bytes_async,
            cache_image_from_bytes_async,
            read_httpx_body_with_limit,
        )
        media_urls, media_types = [], []
        cache_fns = {"image/": cache_image_from_bytes_async, "audio/": cache_audio_from_bytes_async}
        for fid in file_ids:
            try:
                file_info = await self._api_get(f"files/{fid}/info")
                fname = file_info.get("name", f"file_{fid}")
                mime = file_info.get("mime_type", "application/octet-stream")
                async with self._session.get(
                    f"{self._base_url}/api/v4/files/{fid}", headers=self._auth_header(),
                    timeout=aiohttp.ClientTimeout(total=30)) as resp:
                    if resp.status >= 400:
                        logger.warning("Mattermost: failed to download file %s: HTTP %s", fid, resp.status)
                        continue
                    file_data = await read_httpx_body_with_limit(
                        resp, media_type="attachment", body=resp.content.iter_chunked(65536))
                    prefix = next((p for p in cache_fns if mime.startswith(p)), None)
                    if prefix:
                        media_urls.append(
                            await cache_fns[prefix](file_data, Path(fname).suffix or _INBOUND_CACHE_EXT[prefix]))
                    else:
                        media_urls.append(await cache_document_from_bytes_async(file_data, fname))
                    media_types.append(mime)
            except Exception as exc:
                logger.warning("Mattermost: error downloading file %s: %s", fid, exc)
        return media_urls, media_types

    async def _handle_ws_event(self, event: dict[str, Any]) -> None:
        if event.get("event") == "reaction_added":
            await self._handle_approval_reaction(event)
            return
        if event.get("event") != "posted":
            return
        data = event.get("data", {})
        try:
            post = json.loads(data.get("post") or "")
        except (json.JSONDecodeError, TypeError):
            return
        # Ignore own messages, system posts and redeliveries.
        sender_id, post_id = post.get("user_id", ""), post.get("id", "")
        replay_card = event.get("_choice_replay")
        if sender_id == self._bot_user_id or post.get("type") or (
                not replay_card and self._dedup.is_duplicate(post_id)):
            return
        channel_id, is_dm = post.get("channel_id", ""), data.get("channel_type", "O") == "D"
        message_text = post.get("message", "")
        # Thread support: replies use root_id; in thread mode a top-level channel post is itself a valid root.
        thread_id = post.get("root_id") or None
        if not thread_id and self._reply_mode == "thread" and not is_dm and post_id:
            thread_id = post_id
        from plugins.platforms.mattermost.choice_cards import origin_card, store_for_home
        # A reply rooted on a flat card belongs to the original conversation,
        # not a new session keyed on the bot's post. Reject another user's reply
        # to that card rather than forwarding it as an ordinary instruction.
        root_card = None
        if post.get("root_id"):
            probe = self.build_source(chat_id=channel_id, chat_type=_CHANNEL_TYPE_MAP.get(
                data.get("channel_type", "O"), "channel"), user_id=sender_id, thread_id=thread_id)
            self._canonicalize(probe)
            if probe.profile_route_rejected:
                return
            runner = getattr(self, "gateway_runner", None)
            home = runner._resolve_profile_home_for_source(probe) if runner else None
            root_card = store_for_home(home).get_by_message_id(post["root_id"])
            if root_card and root_card.metadata.get("kind") == "mattermost_choice":
                if root_card.room_id != channel_id or root_card.metadata.get("user_id") != sender_id:
                    return
                if root_card.resolved and not replay_card:
                    return
                thread_id = root_card.thread_id
        if message_text[:1].isspace() and message_text.lstrip().startswith("/"):
            message_text = message_text.lstrip()
        chat_type = _CHANNEL_TYPE_MAP.get(data.get("channel_type", "O"), "channel")
        # The fetch spends the bot's token and disk on a sender-chosen file: only the gateway's explicit
        # True permits it. The post still dispatches so the runner applies denial/pairing.
        # A bot account's post carries props.from_bot (a string "true" on the wire).
        is_bot = (str((post.get("props") or {}).get("from_bot", "")).lower() == "true"
                  or self._is_configured_bot_user(sender_id))
        file_ids = post.get("file_ids") or []
        if file_ids and self._is_sender_authorized(sender_id, chat_type, channel_id, is_bot=is_bot,
                                                   thread_id=thread_id) is True:
            media_urls, media_types = await self._download_attachments(file_ids)
        else:
            media_urls, media_types = [], []
        if message_text.startswith("/"):
            msg_type = MessageType.COMMAND
        elif media_types:
            msg_type = next((mt for prefix, mt in _MEDIA_MSG_TYPES if any(m.startswith(prefix) for m in media_types)),
                            MessageType.DOCUMENT)
        else:
            msg_type = MessageType.TEXT
        source = self.build_source(
            chat_id=channel_id, chat_type=chat_type,
            user_id=sender_id, user_name=data.get("sender_name", "").lstrip("@") or sender_id,
            thread_id=thread_id, message_id=post_id, is_bot=is_bot)
        if source.profile_route_rejected:
            return
        self._canonicalize(source)
        runner = getattr(self, "gateway_runner", None)
        home = runner._resolve_profile_home_for_source(source) if runner else None
        store = store_for_home(home)
        session_key = runner._session_key_for_source(source) if runner else self._source_session_key(source)
        referenced = store.choice_by_reference(room_id=channel_id, thread_id=thread_id,
                                               user_id=sender_id, session_key=session_key,
                                               text=message_text)
        if referenced and (referenced.resolved or store.is_expired(referenced)) and not replay_card:
            return
        # Re-delivery of the winning post after a gateway restart must not
        # become a fresh unrelated instruction when the in-memory dedup is gone.
        if not replay_card and store.choice_answer_post_recorded(
                room_id=channel_id, session_key=session_key,
                user_id=sender_id, answer_post_id=post_id):
            return
        wire_root = post.get("root_id") or None
        matched = origin_card(store, room_id=channel_id,
                              thread_id=wire_root if root_card else thread_id,
                              user_id=sender_id, session_key=session_key,
                              root_id=wire_root, text=message_text)
        if replay_card:
            replayed = store.get_by_message_id(replay_card)
            if (not replayed or replayed.session_key != session_key
                    or replayed.room_id != channel_id or replayed.thread_id != source.thread_id
                    or replayed.metadata.get("user_id") != sender_id
                    or replayed.metadata.get("profile") != source.profile):
                return
            matched = (replayed, bool(wire_root))
        if not is_dm:
            if matched:
                # A card reply in a channel is already bound to its exact owner,
                # room and thread; do not demand an unrelated bot mention. Keep
                # the channel allowlist, which is an independent intake gate.
                allowed = _channel_id_set(_extra_or_secret(
                    self.config.extra, "allowed_channels", "MATTERMOST_ALLOWED_CHANNELS", blank_is_unset=False))
                if allowed and channel_id not in allowed:
                    return
            else:
                message_text = self._apply_channel_gating(channel_id, message_text)
                if message_text is None:
                    return
        choice_metadata = ({"_mattermost_card_post": matched[0].message_id,
                            "_mattermost_card_anchored": matched[1],
                            **({"_mattermost_replay": True} if replay_card else {})} if matched else {})
        from gateway.platforms.base import resolve_channel_prompt
        await self.handle_message(MessageEvent(
            text=message_text, message_type=msg_type, source=source, raw_message=post, message_id=post_id,
            media_urls=media_urls or None, media_types=media_types or None,
            metadata=choice_metadata,
            channel_prompt=resolve_channel_prompt(self.config.extra, channel_id, None)))

    async def replay_pending_choice_answers(self, homes) -> None:
        """Re-admit recorded replies after a restart; normal ingress gates still apply."""
        from plugins.platforms.mattermost.choice_cards import store_for_home
        runner = getattr(self, "gateway_runner", None)
        if runner is None:
            return
        for home in homes:
            for card in store_for_home(home).pending_choice_answers():
                pending = card.metadata["pending_answer"]
                post = pending["post"]
                if not post.get("id") or not post.get("user_id"):
                    continue
                source = self.build_source(chat_id=card.room_id,
                                           chat_type=_CHANNEL_TYPE_MAP.get(pending["channel_type"], "channel"),
                                           user_id=post["user_id"], thread_id=card.thread_id)
                self._canonicalize(source)
                if (source.profile_route_rejected
                        or runner._resolve_profile_home_for_source(source) != home
                        or runner._delivery_adapter_for(source) is not self
                        or runner._session_key_for_source(source) != card.session_key):
                    continue
                session_store = getattr(runner, "session_store", None)
                if session_store is not None:
                    entry = session_store._entries.get(card.session_key)
                    if (entry is None or not entry.route_incarnation or not (
                            entry.route_incarnation == card.metadata.get("route_incarnation")
                            or (entry.session_id, entry.route_incarnation) == (
                                pending.get("reset_session_id"), pending.get("reset_route_incarnation")))):
                        continue
                    # Crash after transcript persistence but before receipt write:
                    # only a successful assistant turn for this exact input consumes it.
                    history = session_store.load_transcript(entry.session_id)
                    from plugins.platforms.mattermost.choice_cards import completed_input_owner
                    owner = (card.metadata.get("origin_owner") if card.metadata.get("clarify_id")
                             else completed_input_owner(source, post["id"]))
                    if owner and any(
                        row.get("role") == "assistant" and
                        (row.get("display_metadata") or {}).get("gateway_completed_input_owner") == owner
                        for row in history
                    ):
                        store_for_home(home).acknowledge_choice_answer(card.message_id, post["id"])
                        continue
                await self._handle_ws_event({"event": "posted", "data": {
                    "post": json.dumps(post), "channel_type": pending["channel_type"]},
                    "_choice_replay": card.message_id})

    async def _handle_message_while_active(self, event: MessageEvent, session_key: str) -> None:
        # The original agent thread may still be blocked in Event.wait. A card
        # reply must cross the adapter's first guard inline, before the runner's
        # authorized card claim; routing it to the pending FIFO loses the answer.
        if event.allow_gateway_control and (event.metadata or {}).get("_mattermost_card_post"):
            await self._dispatch_inline_reply(event)
            return
        await super()._handle_message_while_active(event, session_key)

    async def _handle_approval_reaction(self, event: dict[str, Any]) -> None:
        """Resolve the first valid, authorized reaction for a pending approval post."""
        raw_reaction = (event.get("data") or {}).get("reaction")
        try:
            reaction = json.loads(raw_reaction) if isinstance(raw_reaction, str) else raw_reaction
        except (json.JSONDecodeError, TypeError):
            return
        if not isinstance(reaction, dict):
            return

        post_id = str(reaction.get("post_id") or "")
        state = self._approval_reaction_state.get(post_id)
        if not state:
            return
        if float(state.get("expires_at", 0)) <= time.monotonic():
            self._approval_reaction_state.pop(post_id, None)
            self._approval_post_by_session.pop(str(state["session_key"]), None)
            return
        user_id = str(reaction.get("user_id") or "")
        if not user_id or user_id == self._bot_user_id:
            return
        if self._is_sender_authorized(
                user_id, str(state.get("chat_type") or "channel"), str(state["chat_id"])) is not True:
            logger.warning("Mattermost: unauthorized approval reaction by %s on %s", user_id, post_id)
            return

        choice = {
            "white_check_mark": "once", "heavy_check_mark": "once", "check": "once",
            "blue_square": "session", "large_blue_square": "session",
            "infinity": "always",
            "x": "deny", "negative_squared_cross_mark": "deny", "no_entry_sign": "deny",
        }.get(str(reaction.get("emoji_name") or "").strip().lower())
        if choice is None or choice not in state["allowed_choices"]:
            return

        # No await occurs between lookup and pop, so concurrent deliveries have one winner.
        claimed = self._approval_reaction_state.pop(post_id, None)
        if claimed is None:
            return
        self._approval_post_by_session.pop(str(claimed["session_key"]), None)
        try:
            from tools.approval import resolve_gateway_approval
            count = resolve_gateway_approval(
                str(claimed["session_key"]), choice, request_id=claimed.get("request_id"))
        except Exception as exc:
            # Resolution did not happen; re-arm this prompt unless a newer one replaced it.
            session_key = str(claimed["session_key"])
            if session_key not in self._approval_post_by_session:
                self._approval_post_by_session[session_key] = post_id
                self._approval_reaction_state[post_id] = claimed
            logger.error("Mattermost: failed to resolve approval reaction: %s", exc, exc_info=True)
            return

        logger.info(
            "Mattermost reaction resolved %d approval(s) for session %s (choice=%s, user=%s)",
            count, claimed["session_key"], choice, user_id)
        if not count:
            return
        label = {
            "once": "✅ Approved once", "session": "🟦 Approved for this session",
            "always": "♾️ Always allowed", "deny": "❌ Denied",
        }[choice]
        await self._api_post("posts", _with_mentions_disabled({
            "channel_id": str(claimed["chat_id"]),
            "message": f"{label} by {user_id}",
            "root_id": await self._resolve_root_id(post_id),
        }))


# --- Plugin standalone-send (out-of-process cron delivery via Mattermost REST) ---

async def _standalone_send(pconfig, chat_id: str, message: str, *, thread_id: Optional[str] = None,
                           media_files: Optional[list] = None, force_document: bool = False) -> dict[str, Any]:
    """Send via the Mattermost v4 REST API without a live gateway adapter (out-of-process cron).

    Token/URL: ``pconfig`` with env fallback. ``media_files`` upload via ``POST /files`` and attach by
    file_id; ``thread_id`` becomes ``root_id``. ``force_document`` is signature parity only (unused).
    """
    try:
        import aiohttp
    except ImportError:
        return send_error("aiohttp not installed. Run: pip install aiohttp")

    base_url, token = _url_and_token(pconfig)
    base_url, token = base_url.rstrip("/"), token.strip()
    if not base_url or not token:
        return send_error("Mattermost standalone send: MATTERMOST_URL and MATTERMOST_TOKEN must both be set")
    upload_headers = {"Authorization": f"Bearer {token}"}
    headers = {**upload_headers, "Content-Type": "application/json"}
    from gateway.platforms.base import describe_proxy_error, resolve_proxy_url, proxy_kwargs_for_aiohttp
    proxy = resolve_proxy_url(platform_env_var="MATTERMOST_PROXY")
    try:  # one ClientSession (with proxy) covers the optional uploads + final post
        _sess_kw, _req_kw = proxy_kwargs_for_aiohttp(proxy)
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60), **_sess_kw) as session:
            file_ids: list[str] = []
            for media in media_files or []:
                file_path = media.get("path") if isinstance(media, dict) else media
                if not file_path or not os.path.exists(file_path):
                    continue
                form = aiohttp.FormData()
                form.add_field("channel_id", chat_id)  # required so the server can attribute the upload
                form.add_field("files", await asyncio.to_thread(Path(file_path).read_bytes),
                               filename=os.path.basename(file_path))
                async with session.post(f"{base_url}/api/v4/files", data=form, headers=upload_headers,
                                        **_req_kw) as upload_resp:
                    if upload_resp.status not in {200, 201}:
                        body = await upload_resp.text()
                        return send_error(f"Mattermost file upload failed ({upload_resp.status}): {body[:400]}")
                    upload_data = await upload_resp.json()
                    file_ids.extend(info["id"] for info in upload_data.get("file_infos", []) if info.get("id"))
            payload: dict[str, Any] = {"channel_id": chat_id, "message": message}
            if thread_id:
                payload["root_id"] = thread_id
            if file_ids:
                payload["file_ids"] = file_ids
            async with session.post(f"{base_url}/api/v4/posts", headers=headers, json=payload, **_req_kw) as resp:
                if resp.status not in {200, 201}:
                    body = await resp.text()
                    return send_error(f"Mattermost API error ({resp.status}): {body[:400]}")
                data = await resp.json()
            return {"success": True, "platform": "mattermost", "chat_id": chat_id, "message_id": data.get("id")}
    except aiohttp.ClientError as exc:  # the text may echo the proxy URL: it reaches the model
        return send_error(f"Mattermost send failed (network): {describe_proxy_error(exc, proxy) or exc}")
    except Exception as exc:
        return send_error(f"Mattermost send failed: {describe_proxy_error(exc, proxy) or exc}")


# --- Interactive setup wizard ---

def interactive_setup() -> None:
    """Guide the user through Mattermost bot setup (URL + token, allowlist, home channel)."""
    from hermes_cli.config import remove_env_value, save_env_value
    from hermes_cli.cli_output import prompt, print_header, print_info, print_success
    from hermes_cli.setup_platforms import declines_reconfigure

    def info(*lines: str) -> None:
        for line in lines:
            print_info(line)

    print_header("Mattermost")
    if declines_reconfigure("Mattermost", "Reconfigure Mattermost?", "MATTERMOST_TOKEN"):
        return
    info("Works with any self-hosted Mattermost instance.",
         "   1. In Mattermost: Integrations → Bot Accounts → Add Bot Account", "   2. Copy the bot token")
    print()
    mm_url = prompt("Mattermost server URL (e.g. https://mm.example.com)")
    if mm_url:
        save_env_value("MATTERMOST_URL", mm_url.rstrip("/"))
    token = prompt("Bot token", password=True)
    if not token:
        return
    save_env_value("MATTERMOST_TOKEN", token)
    print_success("Mattermost token saved")
    print()
    info("🔒 Security: Restrict who can use your bot",
         "   Find your user ID (the profile dialog does not show it):",
         "   Admins: System Console → User Management → Users → open your user.",
         "   Anyone: while logged in, open <server>/api/v4/users/me in a browser tab.",
         "   With the bot token: GET <server>/api/v4/users/username/<your-username>.",
         "   Copy the \"id\" field. /users/me with the bot token returns the bot's ID.")
    print()
    allowed_users = prompt("Allowed user IDs (comma-separated, leave empty for open access)")
    if allowed_users:
        save_env_value("MATTERMOST_ALLOWED_USERS", allowed_users.replace(" ", ""))
        print_success("Mattermost allowlist configured")
    else:
        print_info("⚠️  No allowlist set - anyone who can message the bot can use it!")
    print()
    info("📬 Home Channel: where Hermes delivers cron job results and notifications.",
         "   To get a channel ID: click channel name → View Info → copy the ID",
         "   You can also set this later by typing /sethome in a Mattermost channel.")
    home_channel = prompt("Home channel ID (leave empty to set later with /sethome)").strip()
    if home_channel:
        save_env_value("MATTERMOST_HOME_CHANNEL", home_channel)
    elif remove_env_value("MATTERMOST_HOME_CHANNEL"):
        print_info("Home channel cleared.")
    print_info("   Open config in your editor:  hermes config edit")


# --- YAML → env config bridge (apply_yaml_config_fn) ---

_YAML_BRIDGE = (  # (yaml key, env var, kind) for apply_yaml_bridge; allowed_channels is a whitelist
    ("require_mention", "MATTERMOST_REQUIRE_MENTION", "lower"),
    ("free_response_channels", "MATTERMOST_FREE_RESPONSE_CHANNELS", "csv"),
    ("allowed_channels", "MATTERMOST_ALLOWED_CHANNELS", "csv"))


def _apply_yaml_config(yaml_cfg: dict, mattermost_cfg: dict) -> dict | None:
    """``apply_yaml_config_fn`` (#24836 / #25443): ``config.yaml`` ``mattermost:`` keys → env vars (env wins;
    skipped under a multiplexed secondary profile) + ``PlatformConfig.extra`` (extra-first readers)."""
    return _apply_yaml_bridge(mattermost_cfg, _YAML_BRIDGE)



_is_connected = _env_is_connected("MATTERMOST_TOKEN", "MATTERMOST_URL")


# System-prompt platform hint (PlatformEntry.platform_hint); cached-prompt bytes, keep stable.
_PLATFORM_HINT = (
    "You are in a Mattermost workspace communicating with your user. Mattermost renders standard "
    "Markdown — headings, bold, italic, code blocks, and tables all work. You can send media files "
    "natively: include MEDIA:/absolute/path/to/file in your response. Images (.jpg, .png, .webp) are "
    "uploaded as photo attachments, audio and video as file attachments. Image URLs in markdown format "
    "![alt](url) are rendered as inline previews automatically."
)


def register(ctx) -> None:
    """Plugin entry point — called by the Hermes plugin system."""
    from . import gateway_env  # env -> GatewayConfig bridge (gateway.config_env)
    ctx.register_platform(
        name="mattermost", label="Mattermost", adapter_factory=MattermostAdapter,
        dashboard_description="Connect Hermes to Mattermost channels and direct messages.",
        docs_url="https://mattermost.com/deploy/",
        dashboard_env_vars=("MATTERMOST_URL", "MATTERMOST_TOKEN", "MATTERMOST_ALLOWED_USERS"),
        check_fn=check_mattermost_requirements, validate_config=validate_mattermost_config,
        is_connected=_is_connected, required_env=["MATTERMOST_URL", "MATTERMOST_TOKEN"],
        install_hint="pip install aiohttp", setup_fn=interactive_setup,
        apply_yaml_config_fn=_apply_yaml_config,  # YAML→env bridge (see _YAML_BRIDGE)
        cron_deliver_env_var="MATTERMOST_HOME_CHANNEL",
        standalone_sender_fn=_standalone_send,  # out-of-process cron; without it `deliver=mattermost` fails
        max_message_length=MAX_POST_LENGTH, emoji="💬", allow_update_command=True,
        platform_hint=_PLATFORM_HINT,
        display_tier="medium",
        env_overrides=gateway_env.ENV_OVERRIDES,
        env_enable_credentials=gateway_env.ENV_ENABLE_CREDENTIALS, **gateway_env.AUTHZ,
    )
