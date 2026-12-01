import uuid
from django.contrib.postgres.indexes import GinIndex
from django.db import models

from core.models import BaseModel
from core.soft_delete import alive_q


class AnalyticsBoard(BaseModel):
    """
    A single saved analytics board (one report card), shared by role.

    Boards are scoped by ``(tenant, role, board_type)`` so everyone with the same
    role shares the same set (e.g. all GMs see the same boards), while different
    roles (CSE, ASM, ...) keep their own. Each row is one board/report, so
    creating a board inserts a row and deleting a board removes its row.
    ``config`` stores that board's definition (title, chart type, breakdown,
    metrics and filters) as an opaque JSON object owned by the frontend.
    ``report_id`` is the frontend-generated identifier; ``user_id`` records who
    created it (informational only, not used for scoping).
    """

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    role = models.CharField(
        max_length=64,
        default="",
        db_index=True,
        help_text="Role key that shares this board, e.g. 'GM', 'ASM', 'CSE'.",
    )
    user_id = models.CharField(
        max_length=128,
        blank=True,
        default="",
        db_index=True,
        help_text="User who created the board (informational only).",
    )
    board_type = models.CharField(
        max_length=64,
        default="cse",
        db_index=True,
        help_text="Analytics type this board belongs to, e.g. 'cse', 'rm'.",
    )
    report_id = models.CharField(
        max_length=128,
        default="",
        db_index=True,
        help_text="Frontend-generated identifier for this board/report.",
    )
    config = models.JSONField(
        default=dict,
        blank=True,
        help_text="This board's definition (title, chart type, metrics, filters).",
    )

    class Meta(BaseModel.Meta):
        db_table = "analytics_boards"
        constraints = [
            models.UniqueConstraint(
                fields=["tenant", "role", "board_type", "report_id"],
                condition=alive_q(),
                name="analytics_board_tenant_role_type_report_uniq_alive",
            ),
        ]
        indexes = [
            *BaseModel.Meta.indexes,
            models.Index(fields=["tenant", "role", "board_type"]),
        ]

    def __str__(self):
        return (
            f"AnalyticsBoard({self.tenant_id}:{self.role}:"
            f"{self.board_type}:{self.report_id})"
        )


from object_history.models import HistoryTrackedModel


class AnalyticsRunCore(HistoryTrackedModel, BaseModel):
    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    completed_at = models.DateTimeField(null=True, blank=True)
    user_id = models.CharField(max_length=128)  # indexed via (user_id, created_at)

    question = models.TextField()
    sql_query = models.TextField(null=True, blank=True)
    validation_ok = models.BooleanField(default=False)
    validation_reason = models.TextField(null=True, blank=True)
    execution_ok = models.BooleanField(default=False)
    final_result = models.JSONField(null=True, blank=True)
    status = models.CharField(max_length=32, default="started", db_index=True)

    error_summary = models.TextField(null=True, blank=True)
    rows_returned = models.IntegerField(null=True, blank=True)

    class Meta:
        indexes = [
            *BaseModel.Meta.indexes,
            # created_at / status already have db_index=True on the field.
            models.Index(fields=["user_id", "created_at"]),
        ]


class RmActivityEvent(BaseModel):
    """
    One row per real thing that happened to an RM while working leads — a
    call touch finishing, logging in/out, starting or ending a break. This is
    the only table the RM PRD analytics dashboard reads from: every card and
    "by RM" row is just this table grouped and summed in different ways.

    Shaped like crm_records.Record: a couple of real columns (tenant,
    event_type) plus one JSONB event_data blob holding everything else,
    instead of a dedicated column per field. event_data keys:
    rm_user_id, rm_name, manager_name, team, state, lead_record_id,
    praja_id, updated_status, lead_group, party, started_at, ended_at,
    duration_seconds.

    Only the keys relevant to CALL_TOUCH rows (lead_record_id, praja_id,
    updated_status, lead_group, party) are filled in for that event_type — they're absent
    for LOGIN/LOGOUT/BREAK_START/BREAK_END rows, which is expected, not a
    data-quality problem.

    rm_name/manager_name are copied in at write time (instead of always
    joining back to the membership table) so a dashboard query never needs
    anything besides this one table.
    """

    EVENT_TYPE_CHOICES = [
        ("CALL_TOUCH", "Call touch"),
        ("LOGIN", "Login"),
        ("LOGOUT", "Logout"),
        ("BREAK_START", "Break start"),
        ("BREAK_END", "Break end"),
    ]
    UPDATED_STATUS_CHOICES = [
        ("NOT_CONNECTED", "Not connected"),
        ("CALL_BACK", "Call back"),
        ("NOT_INTERESTED", "Not interested"),
        ("TRIAL_ACTIVATED", "Trial activated"),
    ]

    event_type = models.CharField(max_length=20, choices=EVENT_TYPE_CHOICES, db_index=True)
    event_data = models.JSONField(default=dict, blank=True)

    class Meta(BaseModel.Meta):
        db_table = "rm_activity_events"
        # RmActivityEventListView's date-range/rm_user_id filters are served by
        # two expression indexes on event_data, added via raw SQL (CONCURRENTLY)
        # in migration 0019 — not declared here, same as this codebase's other
        # JSONB query indexes (see crm_records' records_support_ticket_*_idx /
        # event_logs_tenant_*_idx), since Django can't build them without
        # locking the table and a declared Index always does a plain CREATE INDEX.
        indexes = [
            *BaseModel.Meta.indexes,
            models.Index(fields=["tenant", "event_type"], name="rm_events_tenant_type_idx"),
            GinIndex(fields=["event_data"], name="rm_events_data_gin_idx"),
        ]

    def __str__(self):
        data = self.event_data or {}
        return f"RmActivityEvent({data.get('rm_name')}:{self.event_type}:{data.get('started_at')})"


class RmCallSession(BaseModel):
    """
    Marks the real instant a lead became an RM's current lead card —
    written synchronously at that moment (see rm_activity.record_lead_opened),
    so it survives the browser tab being backgrounded or reclaimed for the
    length of the actual phone call (dialing hands off to the native Phone
    app; the RM PRD dashboard previously measured "time on lead" with a
    client-side JS clock that silently reset whenever that happened,
    truncating real call durations down to a few seconds).

    record_lead_touch_event reads the matching row back (by tenant +
    rm_user_id + lead_record) when the RM logs a disposition, uses it as the
    authoritative start time instead of the client-supplied duration, and
    deletes it — so a row only exists between "RM opened the lead" and "RM
    logged the outcome" for that lead.
    """

    rm_user_id = models.UUIDField(db_index=True, help_text="Supabase user id of the RM who opened this lead.")
    lead_record = models.ForeignKey(
        "crm_records.Record", on_delete=models.CASCADE, related_name="rm_call_sessions"
    )
    started_at = models.DateTimeField()
    opened_from = models.CharField(
        max_length=255,
        blank=True,
        default="",
        help_text="Page/carousel title the RM opened this lead from (e.g. 'All Leads', 'Pending Leads') — copied onto the CALL_TOUCH row's event_data when the disposition is logged.",
    )

    class Meta(BaseModel.Meta):
        db_table = "rm_call_sessions"
        indexes = [
            *BaseModel.Meta.indexes,
            models.Index(fields=["tenant", "rm_user_id", "lead_record"], name="rm_call_sessions_lookup_idx"),
        ]

    def __str__(self):
        return f"RmCallSession(rm={self.rm_user_id}:lead={self.lead_record_id}:started={self.started_at})"
