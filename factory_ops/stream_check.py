"""Interactive, receive-only DingTalk Stream check for one test group member."""

import getpass
import logging
import secrets
import signal
import sys
import tkinter as tk
from tkinter import simpledialog

import requests
from dingtalk_stream import AckMessage, CallbackHandler, ChatbotMessage, Credential, DingTalkStreamClient

from factory_ops.intake import TestGroupPolicy


class GroupCheck(CallbackHandler):
    def __init__(self, challenge):
        super().__init__()
        self.challenge = challenge
        self.policy = None

    async def process(self, callback):
        data = callback.data
        if callback.headers.topic != ChatbotMessage.TOPIC or not isinstance(data, dict):
            return AckMessage.STATUS_OK, "IGNORED"
        if self.policy is None:
            try:
                candidate = TestGroupPolicy(data.get("chatbotCorpId"), data.get("conversationId"),
                                            frozenset([data.get("senderStaffId")]))
            except (TypeError, ValueError):
                return AckMessage.STATUS_OK, "IGNORED"
            if not candidate.admits(data) or data.get("msgtype") != "text":
                return AckMessage.STATUS_OK, "IGNORED"
            text = data.get("text")
            if not isinstance(text, dict) or str(text.get("content", "")).strip() != self.challenge:
                return AckMessage.STATUS_OK, "IGNORED"
            self.policy = candidate
            print("联调成功：已收到群里的 @ 消息。本次监听已绑定这个群和发送账号。", flush=True)
        elif self.policy.admits(data) and data.get("msgtype") == "text":
            print("收到该测试成员的群 @ 文本。", flush=True)
        return AckMessage.STATUS_OK, "OK"


class CheckClient(DingTalkStreamClient):
    async def keepalive(self, ws, ping_interval=60):
        print("Stream 已连接。请在测试群从 @ 名单选择机器人，发送本窗口的联调码。", flush=True)
        await super().keepalive(ws, ping_interval)


class SafeErrors(logging.Handler):
    def emit(self, record):
        if record.msg == "open connection failed":
            return
        error = sys.exception()
        if isinstance(error, requests.HTTPError) and error.response is not None:
            status = error.response.status_code
            if status == 401:
                detail = "申请连接失败（HTTP 401）：请重新从同一应用复制 Client ID 和 Client Secret。"
            elif status == 403:
                detail = "申请连接失败（HTTP 403）：请检查应用访问权限和开放平台的访问限制。"
            else:
                detail = f"申请连接失败（HTTP {status}）：请按此状态码排查钉钉接口。"
        elif isinstance(error, requests.RequestException):
            detail = f"连接接口网络错误（{type(error).__name__}）：请检查本机网络、代理和证书。"
        elif error is not None:
            detail = f"Stream 连接异常（{type(error).__name__}）。"
        else:
            detail = "Stream 连接或收件中断。"
        print(detail, flush=True)


def main():
    client_id = input("Client ID：").strip()
    if sys.platform == "win32":
        root = tk.Tk()
        root.withdraw()
        root.attributes("-topmost", True)
        try:
            client_secret = simpledialog.askstring(
                "智慧工厂 · 钉钉应用凭据", "请粘贴 Client Secret，看到圆点后点击确定。",
                show="●", parent=root,
            )
        finally:
            root.destroy()
        if client_secret is None:
            return
    else:
        client_secret = getpass.getpass("Client Secret：")
    client_secret = client_secret.strip()
    if not client_id or not client_secret:
        raise SystemExit("Client ID 和 Client Secret 都需要填写。")
    if not client_secret.isprintable() or set(client_secret) <= set("*•●"):
        raise SystemExit("未取得完整密钥，请使用钉钉凭证页的复制按钮。")

    logger = logging.Logger("stream-check", level=logging.ERROR)
    logger.addHandler(SafeErrors())
    client = CheckClient(Credential(client_id, client_secret), logger=logger)
    challenge = "联调-" + secrets.token_hex(5)
    client.register_callback_handler(ChatbotMessage.TOPIC, GroupCheck(challenge))
    print(f"本次联调码：{challenge}\n正在连接。按 Ctrl+C 停止监听。", flush=True)
    client.start_forever()


if __name__ == "__main__":
    signal.signal(signal.SIGINT, lambda *_: sys.exit(0))
    main()
