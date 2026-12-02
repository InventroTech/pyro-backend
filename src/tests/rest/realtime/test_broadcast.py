from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase
from django.utils import timezone

from realtime import broadcast as broadcast_mod
from realtime.broadcast import (
    _PREVIOUS_ASSIGNED_ATTR,
    broadcast_record_updated,
    skip_realtime_broadcast,
)


class SelectedUserBroadcastTests(SimpleTestCase):
    """No DB — record_updated fans out to the assigned user only."""

    def tearDown(self):
        with broadcast_mod._recent_lock:
            broadcast_mod._recent_broadcasts.clear()
        super().tearDown()

    def _record(
        self,
        *,
        entity_type="lead",
        assigned_to="rm-user-1",
        praja_id="1793876",
        user_id="3181247",
        stage="FRESH",
        **extra_data,
    ):
        record = MagicMock()
        record.id = "rec-1"
        record.tenant_id = "tenant-1"
        record.tenant = "tenant-1"
        record.entity_type = entity_type
        record.updated_at = timezone.now()
        data = {
            "name": "Heavy lead",
            "notes": "x" * 100,
            "lead_stage": stage,
            "tasks": [{"id": 1}],
            "reject_reason": "none",
            **extra_data,
        }
        if assigned_to is not None:
            data["assigned_to"] = assigned_to
        if praja_id is not None:
            data["praja_id"] = praja_id
        if user_id is not None:
            data["user_id"] = user_id
        record.data = data
        setattr(record, _PREVIOUS_ASSIGNED_ATTR, None)
        return record

    def test_lead_payload_uses_praja_id(self):
        record = self._record(entity_type="lead")
        with patch(
            "realtime.broadcast._resolve_user_pk", return_value=42
        ), patch("realtime.broadcast.broadcast_to_user") as send_user, patch(
            "realtime.broadcast.broadcast_to_tenant"
        ) as send_tenant:
            broadcast_record_updated(record, created=True)

        send_user.assert_called_once()
        send_tenant.assert_not_called()
        self.assertEqual(send_user.call_args.args[0], 42)
        payload = send_user.call_args.args[1]
        self.assertEqual(payload["event"], "record_updated")
        self.assertEqual(payload["entity_type"], "lead")
        self.assertEqual(payload["praja_id"], "1793876")
        self.assertNotIn("user_id", payload)
        self.assertEqual(payload["assigned_to"], "rm-user-1")
        self.assertEqual(payload["data"]["tasks"], [{"id": 1}])

    def test_ticket_payload_uses_user_id(self):
        record = self._record(entity_type="support_ticket", stage=None)
        record.data.pop("lead_stage", None)
        with patch(
            "realtime.broadcast._resolve_user_pk", return_value=7
        ), patch("realtime.broadcast.broadcast_to_user") as send_user:
            broadcast_record_updated(record, created=True)

        payload = send_user.call_args.args[1]
        self.assertEqual(payload["entity_type"], "support_ticket")
        self.assertEqual(payload["user_id"], "3181247")
        self.assertNotIn("praja_id", payload)
        self.assertEqual(payload["assigned_to"], "rm-user-1")

    def test_missing_assignee_skips_fanout(self):
        record = self._record(assigned_to=None)
        with patch("realtime.broadcast.broadcast_to_user") as send_user, patch(
            "realtime.broadcast.broadcast_to_tenant"
        ) as send_tenant:
            broadcast_record_updated(record, created=True)

        send_user.assert_not_called()
        send_tenant.assert_not_called()

    def test_reassignment_notifies_old_and_new_owners(self):
        """Same selected-user model — only the two affected RMs/CSEs, not the tenant."""
        record = self._record(assigned_to="new-rm")
        setattr(record, _PREVIOUS_ASSIGNED_ATTR, "old-rm")

        def resolve(_tenant, raw):
            return {"new-rm": 10, "old-rm": 11}.get(raw)

        with patch(
            "realtime.broadcast._resolve_user_pk", side_effect=resolve
        ), patch("realtime.broadcast.broadcast_to_user") as send_user, patch(
            "realtime.broadcast.broadcast_to_tenant"
        ) as send_tenant:
            broadcast_record_updated(record, created=False)

        send_tenant.assert_not_called()
        self.assertEqual(send_user.call_count, 2)
        self.assertEqual(
            [call.args[0] for call in send_user.call_args_list],
            [10, 11],
        )

    def test_unresolved_assignee_skips_fanout(self):
        record = self._record(assigned_to="missing-user")
        with patch(
            "realtime.broadcast._resolve_user_pk", return_value=None
        ), patch("realtime.broadcast.broadcast_to_user") as send_user:
            broadcast_record_updated(record, created=True)

        send_user.assert_not_called()

    def test_duplicate_broadcast_is_suppressed(self):
        record = self._record()
        with patch(
            "realtime.broadcast._resolve_user_pk", return_value=42
        ), patch("realtime.broadcast.broadcast_to_user") as send:
            broadcast_record_updated(record, created=True)
            broadcast_record_updated(record, created=True)
        self.assertEqual(send.call_count, 1)

    def test_skip_context_blocks_broadcast(self):
        record = self._record()
        with patch(
            "realtime.broadcast._resolve_user_pk", return_value=42
        ), patch("realtime.broadcast.broadcast_to_user") as send_user:
            with skip_realtime_broadcast():
                broadcast_record_updated(record, created=True)
        send_user.assert_not_called()

    def test_blank_user_id_helper(self):
        self.assertIsNone(broadcast_mod._resolve_user_pk("tenant", None))
        self.assertIsNone(broadcast_mod._resolve_user_pk("tenant", ""))
        self.assertIsNone(broadcast_mod._resolve_user_pk("tenant", "null"))
