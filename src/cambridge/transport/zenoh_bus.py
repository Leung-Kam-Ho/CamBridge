"""Eclipse Zenoh transport abstraction for CamBridge control, telemetry, and media."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from typing import Any, Literal

import zenoh

logger = logging.getLogger(__name__)

ZenohMode = Literal["router", "peer", "client"]


class ZenohTopics:
    """Canonical Zenoh key-expression builders for a CamBridge namespace."""

    def __init__(self, namespace: str = "cambridge") -> None:
        self.ns = namespace.strip("/")

    def heartbeat(self, machine_id: str) -> str:
        return f"{self.ns}/agents/{machine_id}/heartbeat"

    def all_heartbeats(self) -> str:
        return f"{self.ns}/agents/*/heartbeat"

    def agent_cmd(self, machine_id: str) -> str:
        return f"{self.ns}/agents/{machine_id}/cmd"

    def camera_frame(self, machine_id: str, camera_id: str) -> str:
        return f"{self.ns}/cameras/{machine_id}/{camera_id}/frame"

    def all_camera_frames(self) -> str:
        return f"{self.ns}/cameras/*/*/frame"

    def camera_preview(self, machine_id: str, camera_id: str) -> str:
        return f"{self.ns}/cameras/{machine_id}/{camera_id}/preview"

    def all_camera_previews(self) -> str:
        return f"{self.ns}/cameras/*/*/preview"


class ZenohBus:
    """Thin wrapper around a Zenoh session supporting embedded router and client modes."""

    def __init__(
        self,
        mode: ZenohMode = "client",
        listen: list[str] | None = None,
        connect: list[str] | None = None,
        namespace: str = "cambridge",
        multicast_scouting: bool = False,
    ) -> None:
        self.mode = mode
        self.listen = list(listen or [])
        self.connect = list(connect or [])
        self.topics = ZenohTopics(namespace)
        self._multicast_scouting = multicast_scouting
        self._session: zenoh.Session | None = None
        self._resources: list[Any] = []

    @property
    def is_open(self) -> bool:
        return self._session is not None

    def open(self) -> None:
        if self._session is not None:
            return
        cfg = zenoh.Config()
        cfg.insert_json5("mode", json.dumps(self.mode))
        cfg.insert_json5(
            "scouting/multicast/enabled",
            "true" if self._multicast_scouting else "false",
        )
        if self.listen:
            cfg.insert_json5("listen/endpoints", json.dumps(self.listen))
        if self.connect:
            cfg.insert_json5("connect/endpoints", json.dumps(self.connect))
        self._session = zenoh.open(cfg)
        logger.info(
            "Opened Zenoh session (mode=%s, listen=%s, connect=%s)",
            self.mode,
            self.listen,
            self.connect,
        )

    def _require_session(self) -> zenoh.Session:
        if self._session is None:
            raise RuntimeError("ZenohBus is not open.")
        return self._session

    def declare_publisher(self, key_expr: str, drop_on_congestion: bool = True) -> Any:
        session = self._require_session()
        cc = (
            zenoh.CongestionControl.DROP
            if drop_on_congestion
            else zenoh.CongestionControl.BLOCK
        )
        pub = session.declare_publisher(key_expr, congestion_control=cc)
        self._resources.append(pub)
        return pub

    def subscribe(self, key_expr: str, callback: Callable[[str, bytes], None]) -> Any:
        session = self._require_session()

        def _on_sample(sample: Any) -> None:
            try:
                callback(str(sample.key_expr), sample.payload.to_bytes())
            except Exception:
                logger.exception("Error in Zenoh subscriber for %s", key_expr)

        sub = session.declare_subscriber(key_expr, _on_sample)
        self._resources.append(sub)
        return sub

    def register_rpc(
        self,
        key_expr: str,
        handler: Callable[[dict[str, Any]], dict[str, Any] | bytes],
    ) -> Any:
        """Expose a request/reply JSON-or-bytes RPC endpoint via a Zenoh Queryable."""
        session = self._require_session()

        def _on_query(query: Any) -> None:
            try:
                raw = query.payload.to_bytes() if query.payload is not None else b"{}"
                req = json.loads(raw.decode("utf-8")) if raw else {}
                resp = handler(req)
                if isinstance(resp, bytes):
                    query.reply(key_expr, resp)
                else:
                    query.reply(key_expr, json.dumps(resp).encode("utf-8"))
            except Exception as exc:
                logger.exception("Error handling Zenoh RPC on %s", key_expr)
                err_payload = json.dumps({"ok": False, "error": str(exc)}).encode("utf-8")
                try:
                    query.reply(key_expr, err_payload)
                except Exception:
                    pass

        q = session.declare_queryable(key_expr, _on_query)
        self._resources.append(q)
        return q

    def call_rpc(
        self,
        key_expr: str,
        request: dict[str, Any],
        timeout: float = 5.0,
    ) -> dict[str, Any]:
        """Call a JSON RPC endpoint and parse the first successful reply."""
        raw = self.call_rpc_bytes(key_expr, request, timeout=timeout)
        return json.loads(raw.decode("utf-8"))

    def call_rpc_bytes(
        self,
        key_expr: str,
        request: dict[str, Any],
        timeout: float = 10.0,
    ) -> bytes:
        """Call an RPC endpoint and return raw reply bytes."""
        session = self._require_session()
        payload = json.dumps(request).encode("utf-8")
        replies = list(session.get(key_expr, payload=payload, timeout=timeout))
        for reply in replies:
            if reply.ok is not None:
                return reply.ok.payload.to_bytes()
        raise TimeoutError(f"No reply received from Zenoh RPC '{key_expr}' within {timeout}s")

    def close(self) -> None:
        for res in reversed(self._resources):
            try:
                res.undeclare()
            except Exception:
                pass
        self._resources.clear()
        if self._session is not None:
            try:
                self._session.close()
            except Exception:
                pass
            self._session = None
