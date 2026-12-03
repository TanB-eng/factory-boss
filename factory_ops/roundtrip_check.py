"""Interactive Stage 0 roundtrip check: Stream intake -> PostgreSQL receipt -> group reply & proactive P2P probe."""

import argparse
import asyncio
from contextlib import contextmanager
import getpass
import logging
import secrets
import signal
import subprocess
import sys
import time
import tkinter as tk
from tkinter import simpledialog

from dingtalk_stream import AckMessage, CallbackHandler, ChatbotMessage, Credential, DingTalkStreamClient
from sqlalchemy import URL, create_engine, select
from sqlalchemy.engine import Engine
from sqlalchemy.schema import CreateSchema

from factory_ops.intake import ReceiptIntake, TestGroupPolicy, metadata, receipts
from factory_ops.outbound import DeliveryResult, DingTalkOutbound
from factory_ops.stream_check import SafeErrors


def _format_delivery(label: str, result: DeliveryResult) -> str:
    if result.status == "accepted":
        return f"{label}：平台已接受（processQueryKey={result.process_query_key}；注意：不等于员工已读）"
    return f"{label}：未送达（status={result.status}, detail={result.detail}）"


class RoundtripHandler(CallbackHandler):
    """Binds one test group/member via challenge, probes outbound, then persists and replies with R-... receipts."""

    def __init__(self, challenge: str, engine: Engine, outbound: DingTalkOutbound):
        super().__init__()
        self.challenge = challenge
        self.engine = engine
        self.outbound = outbound
        self.policy: TestGroupPolicy | None = None
        self.intake: ReceiptIntake | None = None
        self.robot_code: str | None = None
        self._bound_msg_id: str | None = None
        self._bind_lock = asyncio.Lock()
        self._replied_receipts: set[str] = set()

    async def process(self, callback):
        data = callback.data
        if callback.headers.topic != ChatbotMessage.TOPIC or not isinstance(data, dict):
            return AckMessage.STATUS_OK, "IGNORED"

        if self.intake is None:
            async with self._bind_lock:
                if self.intake is None:
                    return await self._try_bind(data)

        if self._bound_msg_id and data.get("msgId") == self._bound_msg_id:
            return AckMessage.STATUS_OK, "BOUND"

        assert self.intake is not None and self.policy is not None
        code, result = await self.intake.process(callback)
        if code != AckMessage.STATUS_OK or not isinstance(result, str) or not result.startswith("R-"):
            if result not in ("IGNORED",):
                print(f"收到未入库消息（结果={result}）。", flush=True)
            return code, result

        if result not in self._replied_receipts:
            print(f"[步骤 2/2] 数据库落库成功：receipt_id={result}", flush=True)
            reply_text = (
                f"已受理并写入本地测试库：{result}\n"
                f"说明：此编号仅表示受理记录已持久化，不代表业务审批完成。"
            )
            group_res = await asyncio.to_thread(
                self.outbound.send_group_text,
                self.policy.group_id,
                reply_text,
                robot_code=self.robot_code,
            )
            if group_res.status == "accepted":
                self._replied_receipts.add(result)
            print(_format_delivery("群回执发送", group_res), flush=True)
        return code, result

    async def _try_bind(self, data: dict):
        try:
            candidate = TestGroupPolicy(
                data.get("chatbotCorpId"),
                data.get("conversationId"),
                frozenset([data.get("senderStaffId")]),
            )
        except (TypeError, ValueError):
            return AckMessage.STATUS_OK, "IGNORED"
        if not candidate.admits(data) or data.get("msgtype") != "text":
            return AckMessage.STATUS_OK, "IGNORED"
        text = data.get("text")
        if not isinstance(text, dict) or str(text.get("content", "")).strip() != self.challenge:
            return AckMessage.STATUS_OK, "IGNORED"

        raw_robot_code = data.get("robotCode")
        robot_code = raw_robot_code.strip() if isinstance(raw_robot_code, str) and raw_robot_code.strip() else None
        staff_id = data["senderStaffId"]

        print("[步骤 1/2] 绑定成功：已锁定该测试群和当前发送账号。正在探测群回复与主动单聊权限...", flush=True)
        group_probe, p2p_probe = await asyncio.gather(
            asyncio.to_thread(
                self.outbound.send_group_text,
                candidate.group_id,
                f"阶段 0 联调已绑定（码：{self.challenge}）。请继续在群里 @ 机器人发任意文本，验证落库并返回 R- 受理号。",
                robot_code=robot_code,
            ),
            asyncio.to_thread(
                self.outbound.send_p2p_text,
                staff_id,
                f"【主动触达测试】这是机器人主动发给你的单聊提醒（联调码：{self.challenge}）。看到此消息说明主动推送权限已开通。",
                robot_code=robot_code,
            ),
        )
        print(_format_delivery("群回复探测", group_probe), flush=True)
        print(_format_delivery("主动单聊探测", p2p_probe), flush=True)
        print("现在请在同一测试群再次 @ 机器人发送任意文本，以验证 PostgreSQL 落库与 R- 受理号回执。", flush=True)

        self.robot_code = robot_code
        self._bound_msg_id = data.get("msgId") if isinstance(data.get("msgId"), str) else None
        self.policy = candidate
        self.intake = ReceiptIntake(candidate, self.engine)
        return AckMessage.STATUS_OK, "BOUND"


class RoundtripClient(DingTalkStreamClient):
    async def keepalive(self, ws, ping_interval=60):
        print("Stream 已连接。请在测试群从 @ 名单选择机器人，发送本窗口的联调码。", flush=True)
        await super().keepalive(ws, ping_interval)


@contextmanager
def disposable_postgres(image: str = "postgres:16.13-bookworm"):
    password = secrets.token_hex(24)
    try:
        container = subprocess.check_output(
            ["docker", "run", "--rm", "-d", "-p", "127.0.0.1::5432", "-e", f"POSTGRES_PASSWORD={password}", image],
            text=True,
        ).strip()
    except (FileNotFoundError, subprocess.CalledProcessError) as exc:
        raise SystemExit(f"无法启动临时 PostgreSQL 容器，请确认 Docker Desktop 正在运行（{exc}）。")
    engine = None
    try:
        port = subprocess.check_output(["docker", "port", container, "5432/tcp"], text=True).strip().rsplit(":", 1)[1]
        for _ in range(60):
            if subprocess.run(
                ["docker", "exec", container, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
                capture_output=True,
            ).returncode == 0:
                break
            time.sleep(0.5)
        else:
            raise SystemExit("临时 PostgreSQL 容器启动超时。")
        engine = create_engine(
            URL.create("postgresql+psycopg", username="postgres", password=password, host="127.0.0.1", port=int(port), database="postgres")
        )
        with engine.begin() as connection:
            connection.execute(CreateSchema(metadata.schema))
            metadata.create_all(connection)
            # Smoke-check read access before opening Stream.
            connection.scalar(select(receipts.c.receipt_id).limit(1))
        print(f"临时 PostgreSQL 已就绪（127.0.0.1:{port}，仅本次联调使用，退出后自动销毁）。", flush=True)
        yield engine
    finally:
        if engine is not None:
            engine.dispose()
        subprocess.run(["docker", "stop", container], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        print("已清理临时 PostgreSQL 容器。", flush=True)


def _prompt_credentials(preset_client_id: str | None = None) -> tuple[str, str]:
    client_id = preset_client_id.strip() if isinstance(preset_client_id, str) and preset_client_id.strip() else input("Client ID：").strip()
    if preset_client_id:
        print(f"已预填 Client ID：{client_id}", flush=True)
    if sys.platform == "win32":
        root = tk.Tk()
        root.withdraw()
        root.attributes("-topmost", True)
        try:
            client_secret = simpledialog.askstring(
                "智慧工厂 · 阶段 0 双向联调凭据",
                "请粘贴真正的 Client Secret（不是 Client ID），看到圆点后点击确定。",
                show="●",
                parent=root,
            )
        finally:
            root.destroy()
        if client_secret is None:
            raise SystemExit(0)
    else:
        client_secret = getpass.getpass("Client Secret：")
    client_secret = client_secret.strip()
    if not client_id or not client_secret:
        raise SystemExit("Client ID 和 Client Secret 都需要填写。")
    if client_secret == client_id:
        raise SystemExit("Client Secret 与 Client ID 相同，请从钉钉凭证页单独复制 Client Secret。")
    if not client_secret.isprintable() or set(client_secret) <= set("*•●"):
        raise SystemExit("未取得完整密钥，请使用钉钉凭证页的复制按钮。")
    return client_id, client_secret


def main(argv: list[str] | None = None):
    parser = argparse.ArgumentParser(description="Stage 0 DingTalk Stream roundtrip check")
    parser.add_argument("--client-id", default=None, help="Optional pre-filled DingTalk Client ID")
    args = parser.parse_args(argv)

    print("正在准备本地临时 PostgreSQL（不连接客户数据库）...", flush=True)
    with disposable_postgres() as engine:
        client_id, client_secret = _prompt_credentials(args.client_id)
        outbound = DingTalkOutbound(client_id, client_secret)
        challenge = "联调-" + secrets.token_hex(5)
        handler = RoundtripHandler(challenge, engine, outbound)

        logger = logging.Logger("roundtrip-check", level=logging.ERROR)
        logger.addHandler(SafeErrors())
        client = RoundtripClient(Credential(client_id, client_secret), logger=logger)
        client.register_callback_handler(ChatbotMessage.TOPIC, handler)

        print(f"本次联调码：{challenge}\n正在连接。按 Ctrl+C 停止监听并自动清理数据库容器。", flush=True)
        try:
            client.start_forever()
        except (KeyboardInterrupt, SystemExit):
            pass


if __name__ == "__main__":
    signal.signal(signal.SIGINT, lambda *_: sys.exit(0))
    main()
