"""Receipt-only stage for authenticated DingTalk Stream chatbot callbacks."""

import asyncio
from dataclasses import dataclass
from uuid import uuid4

from dingtalk_stream import AckMessage, CallbackHandler, ChatbotMessage
from sqlalchemy import Column, DateTime, MetaData, String, Table, Text, UniqueConstraint, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError


metadata = MetaData(schema="factory_ops")
receipts = Table(
    "inbound_receipt", metadata,
    Column("receipt_id", String, primary_key=True),
    Column("corp_id", String, nullable=False),
    Column("message_id", String, nullable=False),
    Column("group_id", String, nullable=False),
    Column("staff_id", String, nullable=False),
    Column("body", Text, nullable=False),
    Column("received_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    UniqueConstraint("corp_id", "message_id"),
)


@dataclass(frozen=True)
class TestGroupPolicy:
    corp_id: str
    group_id: str
    staff_ids: frozenset[str]

    def __post_init__(self):
        if not isinstance(self.staff_ids, frozenset) or not self.staff_ids:
            raise ValueError("An explicit set of staff IDs is required")
        if not all(isinstance(value, str) and value.strip() for value in (self.corp_id, self.group_id, *self.staff_ids)):
            raise ValueError("Empty or invalid identity")

    def admits(self, data: object) -> bool:
        return (
            isinstance(data, dict)
            and data.get("conversationType") == "2"
            and data.get("senderCorpId") == self.corp_id
            and data.get("chatbotCorpId") == self.corp_id
            and data.get("conversationId") == self.group_id
            and isinstance(data.get("senderStaffId"), str)
            and data["senderStaffId"] in self.staff_ids
            and data.get("isInAtList") is True
        )


class ReceiptIntake(CallbackHandler):
    def __init__(self, policy: TestGroupPolicy, engine: Engine):
        super().__init__()
        self.policy = policy
        self.engine = engine

    async def process(self, callback):
        if callback.headers.topic != ChatbotMessage.TOPIC or not self.policy.admits(callback.data):
            return AckMessage.STATUS_OK, "IGNORED"
        data = callback.data
        if data.get("msgtype") != "text":
            return AckMessage.STATUS_OK, "UNSUPPORTED"
        message_id = data.get("msgId")
        text = data.get("text")
        body = text.get("content") if isinstance(text, dict) else None
        if not isinstance(message_id, str) or not message_id.strip() or not isinstance(body, str) or not body.strip():
            return AckMessage.STATUS_OK, "INVALID"
        try:
            receipt_id = await asyncio.to_thread(self.record, message_id, data["senderStaffId"], body.strip())
        except SQLAlchemyError:
            return AckMessage.STATUS_SYSTEM_EXCEPTION, "STORAGE_UNAVAILABLE"
        if receipt_id is None:
            return AckMessage.STATUS_OK, "CONFLICT"
        return AckMessage.STATUS_OK, receipt_id

    def record(self, message_id: str, staff_id: str, body: str) -> str | None:
        values = dict(corp_id=self.policy.corp_id, group_id=self.policy.group_id, staff_id=staff_id, message_id=message_id, body=body)
        with self.engine.begin() as connection:
            new_id = connection.scalar(insert(receipts).values(receipt_id=f"R-{uuid4()}", **values).on_conflict_do_nothing(
                index_elements=[receipts.c.corp_id, receipts.c.message_id]
            ).returning(receipts.c.receipt_id))
            if new_id is not None:
                return new_id
            return connection.scalar(select(receipts.c.receipt_id).filter_by(**values))
