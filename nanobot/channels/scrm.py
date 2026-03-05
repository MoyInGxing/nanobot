"""SCRM channel implementation."""

from __future__ import annotations

import asyncio
import json
import os
from typing import TYPE_CHECKING, Any
from datetime import datetime
from pathlib import Path

import httpx
from aiohttp import web
from loguru import logger

from nanobot.bus.events import OutboundMessage
from nanobot.bus.queue import MessageBus
from nanobot.channels.base import BaseChannel
from nanobot.config.schema import ScrmConfig

if TYPE_CHECKING:
    from nanobot.channels.webhook_server import WebhookServer


class ScrmChannel(BaseChannel):
    """SCRM channel via webhook callback + REST send API."""

    name = "scrm"

    def __init__(self, config: ScrmConfig, bus: MessageBus):
        super().__init__(config, bus)
        self.config: ScrmConfig = config
        self._webhook_server: WebhookServer | None = None
        self._http = httpx.AsyncClient(timeout=20.0)
        self._dump_send_request = os.getenv("NANOBOT_SCRM_DUMP_SEND_REQUEST", "").lower() in {"1", "true", "yes"}
        self._dump_path = Path(os.getenv("NANOBOT_SCRM_DUMP_FILE", "/tmp/nanobot_scrm_send_requests.jsonl"))

    def register_with_server(self, server: "WebhookServer") -> None:
        """Register SCRM callback endpoint with shared webhook server."""
        self._webhook_server = server
        server.register_handler(self.config.webhook_path, self._handle_webhook, methods=["POST"])
        logger.info("SCRM webhook registered at {}", self.config.webhook_path)

    async def start(self) -> None:
        """Start SCRM channel background loop."""
        if not self.config.scrm_domian:
            logger.warning("SCRM domain not configured")
        if not self.config.corp_tokens:
            logger.warning("SCRM corp_tokens is empty")
        self._running = True
        logger.info("SCRM channel started")
        while self._running:
            await asyncio.sleep(1)

    async def stop(self) -> None:
        """Stop SCRM channel."""
        self._running = False
        if self._webhook_server:
            self._webhook_server.unregister_handler(self.config.webhook_path)
        await self._http.aclose()
        logger.info("SCRM channel stopped")

    async def send(self, msg: OutboundMessage) -> None:
        """Send a message to SCRM sendMessage API."""
        corp_id, chat_id, wx_id = self._resolve_target(msg)
        if not corp_id:
            logger.error("SCRM send failed: missing corpId (metadata.corpId or chat_id prefix)")
            return
        if not wx_id:
            logger.error("SCRM send failed: missing wxId (metadata.wxId)")
            return
        token = self.config.corp_tokens.get(corp_id)
        if not token:
            logger.error("SCRM send failed: no access token configured for corpId={}", corp_id)
            return
        if not self.config.scrm_domian:
            logger.error("SCRM send failed: scrm_domian is empty")
            return

        endpoint = self.config.scrm_domian.rstrip("/") + "/mkt-crm/pc/messageSendApi/sendMessage"
        content_list = self._build_content_list(msg)
        payload: dict[str, Any] = {
            "corpId": corp_id,
            "chatId": chat_id,
            "wxId": wx_id,
            "contentList": content_list,
        }
        headers = {
            "accessToken": token,
            "Content-Type": "application/json",
        }
        self._dump_send_payload(endpoint, headers, payload, msg)

        try:
            resp = await self._http.post(endpoint, json=payload, headers=headers)
            if resp.status_code >= 400:
                logger.error("SCRM send failed: status={} body={}", resp.status_code, resp.text[:500])
                return
            logger.debug("SCRM send success: corpId={}, chatId={}", corp_id, chat_id)
        except Exception as e:
            logger.error("Error sending SCRM message: {}", e)

    def _dump_send_payload(
        self,
        endpoint: str,
        headers: dict[str, str],
        payload: dict[str, Any],
        msg: OutboundMessage,
    ) -> None:
        """Optionally dump outbound SCRM send requests for debugging."""
        if not self._dump_send_request:
            return
        try:
            self._dump_path.parent.mkdir(parents=True, exist_ok=True)
            record = {
                "ts": datetime.now().isoformat(),
                "endpoint": endpoint,
                "headers": headers,
                "payload": payload,
                "outbound_message": {
                    "channel": msg.channel,
                    "chat_id": msg.chat_id,
                    "content": msg.content,
                    "media": msg.media,
                    "metadata": msg.metadata,
                },
            }
            with self._dump_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
        except Exception as e:
            logger.warning("SCRM send payload dump failed: {}", e)

    async def _handle_webhook(self, request: web.Request) -> web.Response:
        """Handle SCRM callback message."""
        try:
            body = await request.json()
        except Exception as e:
            logger.error("SCRM webhook invalid JSON: {}", e)
            return web.Response(status=400, text="invalid json")

        # Some gateways wrap payload under `data`.
        data = body.get("data") if isinstance(body, dict) and isinstance(body.get("data"), dict) else body
        if not isinstance(data, dict):
            return web.Response(status=400, text="invalid payload")

        corp_id = str(data.get("corpId", "")).strip()
        chat_id = str(data.get("chatId", "")).strip()
        direction = str(data.get("direction", "")).strip().lower()
        sender_id = str(data.get("senderId", "")).strip()
        content_type = str(data.get("contentType", "")).strip().lower()
        content_raw = data.get("content", "")

        # Ignore outbound echoes; only route inbound user messages.
        if direction and direction != "receive":
            return web.json_response({"ok": True, "ignored": "direction!=receive"})

        text = self._extract_content_text(content_raw, content_type)
        if not text:
            text = "[empty message]"

        metadata = {
            "corpId": corp_id,
            "chatId": chat_id,
            "chatType": data.get("chatType"),
            "direction": data.get("direction"),
            "senderId": data.get("senderId"),
            "receiverId": data.get("receiverId"),
            "contentType": data.get("contentType"),
            "messageTime": data.get("messageTime"),
            "raw": data,
        }

        await self._handle_message(
            sender_id=f"{corp_id}:{sender_id}" if corp_id else sender_id,
            chat_id=chat_id,
            content=text,
            metadata=metadata,
        )
        return web.json_response({"ok": True})

    def is_allowed(self, sender_id: str) -> bool:
        """Whitelist by corpId -> senderId list if configured."""
        whitelist = self.config.whitelist or {}
        if not whitelist:
            return True
        if ":" not in sender_id:
            return True
        corp_id, sender = sender_id.split(":", 1)
        allow = whitelist.get(corp_id)
        if not allow:
            return True
        return sender in allow

    @staticmethod
    def _extract_content_text(content: Any, content_type: str) -> str:
        """Extract text from callback content field (json-string/object/plain string)."""
        if isinstance(content, dict):
            payload = content
        elif isinstance(content, str):
            try:
                payload = json.loads(content)
            except Exception:
                return content.strip()
        else:
            return ""

        if isinstance(payload, dict):
            if content_type == "text":
                return str(payload.get("content", "")).strip()
            if content_type == "link":
                title = str(payload.get("linkTitle", "")).strip()
                url = str(payload.get("linkUrl", "")).strip()
                desc = str(payload.get("linkDesc", "")).strip()
                return f"[link] {title} {url} {desc}".strip()
            if content_type == "image":
                url = str(payload.get("imageUrl", "")).strip()
                return f"[image] {url}".strip()
            if content_type == "emoji":
                return f"[emoji] {payload.get('desc', '')}".strip()
            return str(payload.get("content", "")).strip()
        return ""

    def _resolve_target(self, msg: OutboundMessage) -> tuple[str, str, str]:
        """Resolve corpId/chatId/wxId from metadata and chat_id."""
        meta = msg.metadata or {}
        corp_id = str(meta.get("corpId") or meta.get("corp_id") or "").strip()
        wx_id = str(
            meta.get("wxId")
            or meta.get("wx_id")
            or meta.get("receiverId")
            or meta.get("receiver_id")
            or ""
        ).strip()
        chat_id = str(meta.get("chatId") or meta.get("chat_id") or msg.chat_id).strip()
        return corp_id, chat_id, wx_id

    @staticmethod
    def _build_content_list(msg: OutboundMessage) -> list[str]:
        """Build SCRM contentList payload from outbound message."""
        normalized_items: list[dict[str, Any]] = []

        for media in msg.media or []:
            payload_items: list[dict[str, Any]] = []
            if isinstance(media, dict):
                payload_items = [media]
            elif isinstance(media, str):
                raw = media.strip()
                if not raw:
                    continue
                parsed: Any = None
                try:
                    parsed = json.loads(raw)
                except Exception:
                    logger.warning("SCRM send ignored invalid media item (expect JSON object/list): {}", raw[:120])
                    continue
                if isinstance(parsed, dict):
                    payload_items = [parsed]
                elif isinstance(parsed, list):
                    payload_items = [x for x in parsed if isinstance(x, dict)]
                else:
                    logger.warning("SCRM send ignored media JSON that is not object/list: {}", raw[:120])
                    continue
            else:
                continue

            for item in payload_items:
                normalized = ScrmChannel._normalize_scrm_content(item)
                if normalized:
                    normalized_items.append(normalized)

        # For scrm_message tool, media may already contain structured text items.
        # Only prepend msg.content when there is no explicit text item in media.
        has_text_item = any(i.get("type") == "text" for i in normalized_items)
        text = (msg.content or "").strip()
        if text and not has_text_item:
            normalized_items.insert(0, {"type": "text", "content": text})

        content_list = [json.dumps(item, ensure_ascii=False) for item in normalized_items]

        if not content_list:
            content_list.append(json.dumps({"type": "text", "content": "[empty message]"}, ensure_ascii=False))
        return content_list

    @staticmethod
    def _normalize_scrm_content(item: dict[str, Any]) -> dict[str, Any] | None:
        """Normalize one content item to documented SCRM message schema."""
        t = str(item.get("type", "")).strip().lower()

        if t == "text":
            content = str(item.get("content", "")).strip()
            return {"type": "text", "content": content or "[empty]"}

        if t == "emoji":
            desc = str(item.get("desc", "")).strip()
            image_url = str(item.get("imageUrl", "")).strip()
            payload: dict[str, Any] = {"type": "emoji", "desc": desc}
            if image_url:
                payload["imageUrl"] = image_url
            return payload

        if t == "link":
            link_url = str(item.get("linkUrl", "")).strip()
            if not link_url:
                return None
            return {
                "type": "link",
                "linkUrl": link_url,
                "linkImageUrl": str(item.get("linkImageUrl", "")).strip(),
                "linkTitle": str(item.get("linkTitle", "")).strip(),
                "linkDesc": str(item.get("linkDesc", "")).strip(),
            }

        if t == "image":
            image_url = str(item.get("imageUrl", "")).strip()
            if not image_url:
                return None
            original_url = str(item.get("originalUrl", "")).strip() or image_url
            return {"type": "image", "imageUrl": image_url, "originalUrl": original_url}
        return None
