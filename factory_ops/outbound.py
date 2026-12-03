"""DingTalk OpenAPI outbound text sender for group receipts and proactive P2P checks."""

from dataclasses import dataclass
import json
import threading
import time
from typing import Any

import requests


DINGTALK_API_BASE = "https://api.dingtalk.com"
_TOKEN_REFRESH_MARGIN_SECONDS = 300


@dataclass(frozen=True)
class DeliveryResult:
    channel: str
    status: str  # "accepted" | "rejected" | "failed"
    process_query_key: str | None = None
    detail: str = ""


def _describe_http_error(response: requests.Response) -> str:
    status = response.status_code
    code = ""
    message = ""
    try:
        payload = response.json()
        if isinstance(payload, dict):
            raw_code = payload.get("code")
            raw_msg = payload.get("message")
            if isinstance(raw_code, str) and raw_code.strip():
                code = raw_code.strip()
            if isinstance(raw_msg, str) and raw_msg.strip():
                message = raw_msg.strip()[:200]
    except ValueError:
        pass
    parts = [f"HTTP {status}"]
    if code:
        parts.append(code)
    if message:
        parts.append(message)
    return " / ".join(parts)


class DingTalkOutbound:
    """Thread-safe DingTalk OpenAPI client for robot group & P2P text messages."""

    def __init__(
        self,
        client_id: str,
        client_secret: str,
        *,
        robot_code: str | None = None,
        api_base: str = DINGTALK_API_BASE,
        timeout: float = 15.0,
        session: requests.Session | None = None,
    ):
        if not isinstance(client_id, str) or not client_id.strip():
            raise ValueError("client_id is required")
        if not isinstance(client_secret, str) or not client_secret.strip():
            raise ValueError("client_secret is required")
        self._client_id = client_id.strip()
        self._client_secret = client_secret.strip()
        self._robot_code = (robot_code.strip() if isinstance(robot_code, str) and robot_code.strip() else self._client_id)
        self._api_base = api_base.rstrip("/")
        self._timeout = timeout
        self._session = session or requests.Session()
        self._token_lock = threading.Lock()
        self._cached_token: str | None = None
        self._token_expires_at: float = 0.0

    def get_access_token(self) -> str:
        now = time.monotonic()
        if self._cached_token and now < self._token_expires_at:
            return self._cached_token
        with self._token_lock:
            now = time.monotonic()
            if self._cached_token and now < self._token_expires_at:
                return self._cached_token
            response = self._session.post(
                f"{self._api_base}/v1.0/oauth2/accessToken",
                json={"appKey": self._client_id, "appSecret": self._client_secret},
                timeout=self._timeout,
            )
            response.raise_for_status()
            data = response.json()
            if not isinstance(data, dict):
                raise ValueError("DingTalk accessToken response is not a JSON object")
            token = data.get("accessToken")
            if not isinstance(token, str) or not token.strip():
                raise ValueError("DingTalk accessToken response missing usable accessToken")
            try:
                expire_in = int(data.get("expireIn", 7200))
                if expire_in <= _TOKEN_REFRESH_MARGIN_SECONDS:
                    raise ValueError
            except (TypeError, ValueError, OverflowError):
                expire_in = 7200
            self._cached_token = token.strip()
            self._token_expires_at = time.monotonic() + expire_in - _TOKEN_REFRESH_MARGIN_SECONDS
            return self._cached_token

    def _headers(self) -> dict[str, str]:
        return {
            "x-acs-dingtalk-access-token": self.get_access_token(),
            "Content-Type": "application/json",
        }

    def _post_json(self, path: str, payload: dict[str, Any]) -> tuple[dict[str, Any] | None, str]:
        try:
            headers = self._headers()
            response = self._session.post(
                f"{self._api_base}{path}",
                headers=headers,
                json=payload,
                timeout=self._timeout,
            )
            response.raise_for_status()
            data = response.json()
            if not isinstance(data, dict):
                return None, "DingTalk returned non-object JSON"
            return data, ""
        except requests.HTTPError as exc:
            if exc.response is not None:
                if exc.response.status_code == 401:
                    with self._token_lock:
                        self._cached_token = None
                        self._token_expires_at = 0.0
                return None, _describe_http_error(exc.response)
            return None, f"HTTPError({type(exc).__name__})"
        except (requests.RequestException, ValueError) as exc:
            return None, f"{type(exc).__name__}"

    def send_group_text(self, conversation_id: str, text: str, *, robot_code: str | None = None) -> DeliveryResult:
        if not isinstance(conversation_id, str) or not conversation_id.strip():
            return DeliveryResult("group", "rejected", detail="empty conversation_id")
        if not isinstance(text, str) or not text.strip():
            return DeliveryResult("group", "rejected", detail="empty text")
        code = robot_code.strip() if isinstance(robot_code, str) and robot_code.strip() else self._robot_code
        data, err = self._post_json(
            "/v1.0/robot/groupMessages/send",
            {
                "msgKey": "sampleText",
                "msgParam": json.dumps({"content": text}, ensure_ascii=False),
                "robotCode": code,
                "openConversationId": conversation_id.strip(),
            },
        )
        if err:
            return DeliveryResult("group", "failed", detail=err)
        key = data.get("processQueryKey") if data else None
        if isinstance(key, str) and key.strip():
            return DeliveryResult("group", "accepted", process_query_key=key.strip())
        return DeliveryResult("group", "rejected", detail="missing processQueryKey")

    def send_p2p_text(self, staff_id: str, text: str, *, robot_code: str | None = None) -> DeliveryResult:
        if not isinstance(staff_id, str) or not staff_id.strip():
            return DeliveryResult("p2p", "rejected", detail="empty staff_id")
        if not isinstance(text, str) or not text.strip():
            return DeliveryResult("p2p", "rejected", detail="empty text")
        sid = staff_id.strip()
        code = robot_code.strip() if isinstance(robot_code, str) and robot_code.strip() else self._robot_code
        data, err = self._post_json(
            "/v1.0/robot/oToMessages/batchSend",
            {
                "msgKey": "sampleText",
                "msgParam": json.dumps({"content": text}, ensure_ascii=False),
                "robotCode": code,
                "userIds": [sid],
            },
        )
        if err:
            return DeliveryResult("p2p", "failed", detail=err)
        assert data is not None
        invalid = data.get("invalidStaffIdList") or []
        flow_limited = data.get("flowControlledStaffIdList") or []
        if sid in invalid:
            return DeliveryResult("p2p", "rejected", detail="invalidStaffIdList")
        if sid in flow_limited:
            return DeliveryResult("p2p", "rejected", detail="flowControlledStaffIdList")
        key = data.get("processQueryKey")
        if isinstance(key, str) and key.strip():
            return DeliveryResult("p2p", "accepted", process_query_key=key.strip())
        return DeliveryResult("p2p", "rejected", detail="missing processQueryKey")
