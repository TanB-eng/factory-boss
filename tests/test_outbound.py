import json
import unittest
from unittest.mock import MagicMock
from uuid import uuid4

import requests
from dingtalk_stream import AckMessage
from sqlalchemy import select

from factory_ops.intake import receipts
from factory_ops.outbound import DeliveryResult, DingTalkOutbound
from factory_ops.roundtrip_check import RoundtripHandler, disposable_postgres
from tests.test_intake import callback


def _mock_response(status_code=200, payload=None):
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.json.return_value = payload if payload is not None else {}
    if status_code >= 400:
        err = requests.HTTPError(f"HTTP {status_code}", response=resp)
        resp.raise_for_status.side_effect = err
    else:
        resp.raise_for_status.return_value = None
    return resp


class OutboundTests(unittest.TestCase):
    def test_token_cached_and_group_send_accepted(self):
        session = MagicMock(spec=requests.Session)
        session.post.side_effect = [
            _mock_response(200, {"accessToken": "tok-1", "expireIn": 7200}),
            _mock_response(200, {"processQueryKey": "pq-group-1"}),
            _mock_response(200, {"processQueryKey": "pq-p2p-1"}),
        ]
        client = DingTalkOutbound("cid", "secret-val", session=session)

        r1 = client.send_group_text("conv-1", "hello group")
        r2 = client.send_p2p_text("staff-1", "hello p2p")

        self.assertEqual(r1, DeliveryResult("group", "accepted", process_query_key="pq-group-1"))
        self.assertEqual(r2, DeliveryResult("p2p", "accepted", process_query_key="pq-p2p-1"))
        # Token fetched only once across both calls.
        self.assertEqual(session.post.call_count, 3)
        self.assertTrue(session.post.call_args_list[0].args[0].endswith("/v1.0/oauth2/accessToken"))
        group_call = session.post.call_args_list[1]
        self.assertEqual(group_call.kwargs["headers"]["x-acs-dingtalk-access-token"], "tok-1")
        self.assertEqual(group_call.kwargs["json"]["openConversationId"], "conv-1")
        self.assertEqual(json.loads(group_call.kwargs["json"]["msgParam"]), {"content": "hello group"})

    def test_p2p_invalid_or_flow_limited_staff_is_rejected(self):
        session = MagicMock(spec=requests.Session)
        session.post.side_effect = [
            _mock_response(200, {"accessToken": "tok-1", "expireIn": 7200}),
            _mock_response(200, {"processQueryKey": "pq-1", "invalidStaffIdList": ["staff-bad"]}),
            _mock_response(200, {"processQueryKey": "pq-2", "flowControlledStaffIdList": ["staff-slow"]}),
        ]
        client = DingTalkOutbound("cid", "secret-val", session=session)

        bad = client.send_p2p_text("staff-bad", "hi")
        slow = client.send_p2p_text("staff-slow", "hi")
        self.assertEqual(bad.status, "rejected")
        self.assertEqual(bad.detail, "invalidStaffIdList")
        self.assertEqual(slow.status, "rejected")
        self.assertEqual(slow.detail, "flowControlledStaffIdList")

    def test_http_403_reports_dingtalk_code_without_leaking_secret(self):
        session = MagicMock(spec=requests.Session)
        session.post.side_effect = [
            _mock_response(200, {"accessToken": "tok-super-secret", "expireIn": 7200}),
            _mock_response(403, {"code": "Forbidden.AccessDenied.AccessTokenPermissionDenied", "message": "缺少发送权限"}),
        ]
        client = DingTalkOutbound("cid", "client-secret-xyz", session=session)

        res = client.send_p2p_text("staff-1", "hi")
        self.assertEqual(res.status, "failed")
        self.assertIn("HTTP 403", res.detail)
        self.assertIn("Forbidden.AccessDenied.AccessTokenPermissionDenied", res.detail)
        self.assertNotIn("tok-super-secret", res.detail)
        self.assertNotIn("client-secret-xyz", res.detail)


class RoundtripHandlerTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine = cls.enterClassContext(disposable_postgres())

    def setUp(self):
        with self.engine.begin() as connection:
            connection.execute(receipts.delete())

    async def test_bind_probes_outbound_then_persists_and_replies_once_per_msg(self):
        outbound = MagicMock(spec=DingTalkOutbound)
        outbound.send_group_text.return_value = DeliveryResult("group", "accepted", process_query_key="pq-g")
        outbound.send_p2p_text.return_value = DeliveryResult("p2p", "accepted", process_query_key="pq-p")

        handler = RoundtripHandler("联调-abc123", self.engine, outbound)

        # Unrelated message before bind is ignored without DB write or outbound send.
        code, res = await handler.process(callback(text={"content": "hello"}))
        self.assertEqual((code, res), (AckMessage.STATUS_OK, "IGNORED"))
        outbound.send_group_text.assert_not_called()
        outbound.send_p2p_text.assert_not_called()

        # Challenge message binds policy and triggers group + P2P probes.
        challenge_msg = callback(text={"content": "联调-abc123"}, robotCode="bot-code-1")
        code, res = await handler.process(challenge_msg)
        self.assertEqual((code, res), (AckMessage.STATUS_OK, "BOUND"))
        self.assertEqual(outbound.send_group_text.call_count, 1)
        self.assertEqual(outbound.send_p2p_text.call_count, 1)
        self.assertEqual(outbound.send_p2p_text.call_args.kwargs["robot_code"], "bot-code-1")

        # Redelivered challenge message does not persist as a business receipt.
        code, res = await handler.process(challenge_msg)
        self.assertEqual((code, res), (AckMessage.STATUS_OK, "BOUND"))
        self.assertEqual(outbound.send_group_text.call_count, 1)

        # Next @ message persists to PG and replies in group with the exact R-... receipt ID.
        msg_id = str(uuid4())
        msg = callback(msgId=msg_id, text={"content": "核查武汉仓钢材库存"})
        code1, rid1 = await handler.process(msg)
        self.assertEqual(code1, AckMessage.STATUS_OK)
        self.assertTrue(rid1.startswith("R-"))
        self.assertEqual(outbound.send_group_text.call_count, 2)
        self.assertIn(rid1, outbound.send_group_text.call_args.args[1])

        # Redelivered message returns same R-... receipt without sending a duplicate group reply.
        code2, rid2 = await handler.process(msg)
        self.assertEqual((code2, rid2), (AckMessage.STATUS_OK, rid1))
        self.assertEqual(outbound.send_group_text.call_count, 2)

        with self.engine.connect() as connection:
            rows = connection.execute(select(receipts)).mappings().all()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["receipt_id"], rid1)

        # Unauthorized sender in same group is ignored.
        code3, res3 = await handler.process(callback(senderStaffId="other-person", text={"content": "test"}))
        self.assertEqual((code3, res3), (AckMessage.STATUS_OK, "IGNORED"))
        self.assertEqual(outbound.send_group_text.call_count, 2)
