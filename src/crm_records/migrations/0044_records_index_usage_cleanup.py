from django.db import migrations


class Migration(migrations.Migration):
    """
    Index cleanup on ``records`` driven by prod usage stats (pg_stat_user_indexes,
    ~1 week of pre-cutover traffic, Nov 2026).

    1. Codify indexes that were created by hand in prod (not in any migration) and
       are actively used, e.g. by the daily-limit counts in
       ``lead_pipeline.daily_limit``. IF NOT EXISTS: no-op where they already exist,
       created where they are missing (e.g. a DB rebuilt from migrations).
    2. Drop indexes that recorded zero scans (one had 8) despite existing for
       months: ~7 GB that every ``records`` UPDATE had to maintain.

    3. Add support-ticket versions of the daily-limit branch indexes.

    Non-atomic so every statement can run CONCURRENTLY (no table lock).
    """

    atomic = False

    dependencies = [
        ("crm_records", "0043_drop_redundant_indexes"),
    ]

    operations = [
        # --- 1. keep: used in prod but missing from migrations ---
        migrations.RunSQL(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS records_lead_tnt_lead_stage_jsonpath_idx ON public.records USING btree (tenant_id, ((data -> 'lead_stage'::text))) WHERE (((entity_type)::text = 'lead'::text) AND (is_deleted = false) AND (deleted_at IS NULL));",
            reverse_sql='DROP INDEX CONCURRENTLY IF EXISTS public."records_lead_tnt_lead_stage_jsonpath_idx";',
        ),
        migrations.RunSQL(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_records_first_assigned_branch ON public.records USING btree (tenant_id, entity_type, ((data ->> 'first_assigned_to'::text)), updated_at) WHERE ((deleted_at IS NULL) AND (is_deleted = false) AND ((entity_type)::text = 'lead'::text) AND ((data ->> 'first_assigned_at'::text) IS NOT NULL) AND ((data ->> 'first_assigned_at'::text) <> ''::text));",
            reverse_sql='DROP INDEX CONCURRENTLY IF EXISTS public."idx_records_first_assigned_branch";',
        ),
        migrations.RunSQL(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_records_assigned_branch ON public.records USING btree (tenant_id, entity_type, ((data ->> 'assigned_to'::text)), updated_at) WHERE ((deleted_at IS NULL) AND (is_deleted = false) AND ((entity_type)::text = 'lead'::text) AND (COALESCE(((data ->> 'call_attempts'::text))::integer, 0) = 0));",
            reverse_sql='DROP INDEX CONCURRENTLY IF EXISTS public."idx_records_assigned_branch";',
        ),
        migrations.RunSQL(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS records_lead_tnt_assigned_to_jsonpath_idx ON public.records USING btree (tenant_id, ((data -> 'assigned_to'::text))) WHERE (((entity_type)::text = 'lead'::text) AND (is_deleted = false) AND (deleted_at IS NULL));",
            reverse_sql='DROP INDEX CONCURRENTLY IF EXISTS public."records_lead_tnt_assigned_to_jsonpath_idx";',
        ),
        # --- 2. drop: zero scans in prod ---
        migrations.RunSQL(
            'DROP INDEX CONCURRENTLY IF EXISTS public."records_lead_tnt_lead_source_jsonpath_idx";',
            reverse_sql="CREATE INDEX CONCURRENTLY IF NOT EXISTS records_lead_tnt_lead_source_jsonpath_idx ON public.records USING btree (tenant_id, ((data -> 'lead_source'::text))) WHERE (((entity_type)::text = 'lead'::text) AND (is_deleted = false) AND (deleted_at IS NULL));",
        ),
        migrations.RunSQL(
            'DROP INDEX CONCURRENTLY IF EXISTS public."records_lead_tnt_first_assigned_to_jsonpath_idx";',
            reverse_sql="CREATE INDEX CONCURRENTLY IF NOT EXISTS records_lead_tnt_first_assigned_to_jsonpath_idx ON public.records USING btree (tenant_id, ((data -> 'first_assigned_to'::text))) WHERE (((entity_type)::text = 'lead'::text) AND (is_deleted = false) AND (deleted_at IS NULL));",
        ),
        migrations.RunSQL(
            'DROP INDEX CONCURRENTLY IF EXISTS public."records_lead_tnt_lead_status_jsonpath_idx";',
            reverse_sql="CREATE INDEX CONCURRENTLY IF NOT EXISTS records_lead_tnt_lead_status_jsonpath_idx ON public.records USING btree (tenant_id, ((data -> 'lead_status'::text))) WHERE (((entity_type)::text = 'lead'::text) AND (is_deleted = false) AND (deleted_at IS NULL));",
        ),
        migrations.RunSQL(
            'DROP INDEX CONCURRENTLY IF EXISTS public."records_alive_lead_praja_lookup_idx";',
            reverse_sql="CREATE INDEX CONCURRENTLY IF NOT EXISTS records_alive_lead_praja_lookup_idx ON public.records USING btree (tenant_id, entity_type, ((data -> 'praja_id'::text)), id) WHERE ((is_deleted = false) AND (deleted_at IS NULL) AND ((entity_type)::text = 'lead'::text));",
        ),
        migrations.RunSQL(
            'DROP INDEX CONCURRENTLY IF EXISTS public."records_lead_queue_sort_idx";',
            reverse_sql="CREATE INDEX CONCURRENTLY IF NOT EXISTS records_lead_queue_sort_idx ON public.records USING btree (tenant_id, COALESCE(((data ->> 'call_attempts'::text))::integer, 0), COALESCE(((data ->> 'lead_score'::text))::double precision, ('-1'::integer)::double precision) DESC NULLS LAST, created_at DESC, updated_at DESC, id) WHERE (((entity_type)::text = 'lead'::text) AND (is_deleted = false) AND (deleted_at IS NULL));",
        ),
        migrations.RunSQL(
            'DROP INDEX CONCURRENTLY IF EXISTS public."records_lead_score_idx";',
            reverse_sql="CREATE INDEX CONCURRENTLY IF NOT EXISTS records_lead_score_idx ON public.records USING btree ((((data ->> 'lead_score'::text))::double precision));",
        ),
        migrations.RunSQL(
            'DROP INDEX CONCURRENTLY IF EXISTS public."records_next_call_at_idx";',
            reverse_sql="CREATE INDEX CONCURRENTLY IF NOT EXISTS records_next_call_at_idx ON public.records USING btree (((data ->> 'next_call_at'::text)));",
        ),
        migrations.RunSQL(
            'DROP INDEX CONCURRENTLY IF EXISTS public."records_lead_stage_idx";',
            reverse_sql="CREATE INDEX CONCURRENTLY IF NOT EXISTS records_lead_stage_idx ON public.records USING btree (((data ->> 'lead_stage'::text)));",
        ),
        migrations.RunSQL(
            'DROP INDEX CONCURRENTLY IF EXISTS public."records_tenant_entity_type_id_idx";',
            reverse_sql='CREATE INDEX CONCURRENTLY IF NOT EXISTS records_tenant_entity_type_id_idx ON public.records USING btree (tenant_id, entity_type, id);',
        ),
        # --- 3. add: support-ticket twins of the lead daily-limit branch indexes ---
        # DailyLimitChecker counts for support tickets scanned every ticket (~0.4-1.6s warm,
        # 18s cold in prod); the lead versions above make the same count ~90ms.
        migrations.RunSQL(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_records_ticket_first_assigned_branch ON public.records USING btree (tenant_id, ((data ->> 'first_assigned_to'::text)), updated_at) WHERE ((deleted_at IS NULL) AND (is_deleted = false) AND ((entity_type)::text = 'support_ticket'::text) AND ((data ->> 'first_assigned_at'::text) IS NOT NULL) AND ((data ->> 'first_assigned_at'::text) <> ''::text));",
            reverse_sql='DROP INDEX CONCURRENTLY IF EXISTS public."idx_records_ticket_first_assigned_branch";',
        ),
        migrations.RunSQL(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_records_ticket_assigned_branch ON public.records USING btree (tenant_id, ((data ->> 'assigned_to'::text)), updated_at) WHERE ((deleted_at IS NULL) AND (is_deleted = false) AND ((entity_type)::text = 'support_ticket'::text) AND (COALESCE(((data ->> 'call_attempts'::text))::integer, 0) = 0));",
            reverse_sql='DROP INDEX CONCURRENTLY IF EXISTS public."idx_records_ticket_assigned_branch";',
        ),
    ]
