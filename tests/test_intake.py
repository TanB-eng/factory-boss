import asyncio
import json
import secrets
import subprocess
import time
import unittest
from uuid import uuid4
from unittest.mock import AsyncMock

from dingtalk_stream import CallbackMessage, ChatbotMessage, Credential, DingTalkStreamClient
from sqlalchemy import URL, create_engine, func, select
from sqlalchemy.schema import CreateSchema

from factory_ops.intake import ReceiptIntake, TestGroupPolicy, metadata, receipts


def callback(**changes):
    payload = dict(conversationType="2", isInAtList=True, senderCorpId="test-corp", chatbotCorpId="test-corp",
                   senderStaffId="test-pmc", conversationId="test-group", msgId=str(uuid4()),
                   msgtype="text", text={"content": "synthetic stock check"})
    payload.update(changes)
    return CallbackMessage.from_dict({"headers": {"topic": ChatbotMessage.TOPIC, "messageId": str(uuid4())}, "data": json.dumps(payload)})


class IntakeTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        password = secrets.token_hex(24)
        image = "postgres:16.13-bookworm"
        container = subprocess.check_output([
            "docker", "run", "--rm", "-d", "-p", "127.0.0.1::5432", "-e", f"POSTGRES_PASSWORD={password}", image
        ], text=True).strip()
        cls.addClassCleanup(subprocess.run, ["docker", "stop", container], check=True, stdout=subprocess.DEVNULL)
        port = subprocess.check_output(["docker", "port", container, "5432/tcp"], text=True).strip().rsplit(":", 1)[1]
        for attempt in range(60):
            if subprocess.run(["docker", "exec", container, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"], capture_output=True).returncode == 0:
                break
            time.sleep(0.5)
        else:
            raise RuntimeError("Disposable PostgreSQL did not start")
        cls.engine = create_engine(URL.create("postgresql+psycopg", username="postgres", password=password,
                                              host="127.0.0.1", port=int(port), database="postgres"))
        cls.addClassCleanup(cls.engine.dispose)
        with cls.engine.begin() as connection:
            connection.execute(CreateSchema(metadata.schema))
            metadata.create_all(connection)
        cls.intake = ReceiptIntake(TestGroupPolicy("test-corp", "test-group", frozenset({"test-pmc", "test-buyer"})), cls.engine)

    def setUp(self):
        with self.engine.begin() as connection:
            connection.execute(receipts.delete())

    async def test_denied_before_body_or_storage(self):
        for changes in ({"isInAtList": False}, {"isInAtList": "true"}, {"senderCorpId": "other"},
                        {"senderStaffId": "other"}, {"conversationType": "1"}, {"conversationId": "other"},
                        {"chatbotCorpId": "other"}, {"isInAtList": None}):
            with self.subTest(changes=changes):
                envelope = callback(**changes)
                ack = await self.intake.raw_process(envelope)
                self.assertEqual((ack.code, ack.data["response"]), (200, "IGNORED"))
        with self.engine.connect() as connection:
            self.assertEqual(connection.scalar(select(func.count()).select_from(receipts)), 0)

    async def test_duplicate_returns_committed_receipt_across_handlers(self):
        envelope = callback()
        other = ReceiptIntake(self.intake.policy, self.engine)
        first, second = await asyncio.gather(self.intake.raw_process(envelope), other.raw_process(envelope))
        self.assertEqual(first.data, second.data)
        self.assertTrue(first.data["response"].startswith("R-"))
        with self.engine.connect() as connection:
            row = connection.execute(select(receipts)).mappings().one()
            self.assertEqual(row["receipt_id"], first.data["response"])
            self.assertEqual((row["group_id"], row["staff_id"], row["body"]), ("test-group", "test-pmc", "synthetic stock check"))
        mismatch = await other.raw_process(callback(msgId=envelope.data["msgId"], senderStaffId="test-buyer"))
        self.assertEqual(mismatch.data["response"], "CONFLICT")

    async def test_unsupported_or_empty_is_not_a_receipt(self):
        for changes, expected in [({"msgtype": "file"}, "UNSUPPORTED"), ({"msgId": ""}, "INVALID"), ({"text": {}}, "INVALID")]:
            ack = await self.intake.raw_process(callback(**changes))
            self.assertEqual(ack.data["response"], expected)
        with self.engine.connect() as connection:
            self.assertEqual(connection.scalar(select(func.count()).select_from(receipts)), 0)

    async def test_write_failure_has_no_success_ack(self):
        unavailable = self.engine.execution_options(postgresql_readonly=True)
        handler = ReceiptIntake(self.intake.policy, unavailable)
        ack = await handler.raw_process(callback())
        self.assertEqual((ack.code, ack.data["response"]), (500, "STORAGE_UNAVAILABLE"))

    async def test_sdk_routes_only_registered_callback(self):
        client = DingTalkStreamClient(Credential("offline-app", "offline-only"))
        client.register_callback_handler(ChatbotMessage.TOPIC, self.intake)
        client.websocket = AsyncMock()
        payload = callback()
        await client.route_message({"type": "CALLBACK", "headers": {"messageId": "frame-07", "topic": ChatbotMessage.TOPIC},
                                    "data": json.dumps(payload.data)})
        ack = json.loads(client.websocket.send.await_args.args[0])
        self.assertEqual((ack["code"], ack["headers"]["messageId"]), (200, "frame-07"))
        with self.engine.connect() as connection:
            self.assertEqual(json.loads(ack["data"])["response"], connection.scalar(select(receipts.c.receipt_id)))

