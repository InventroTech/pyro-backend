from django.db import migrations


class Migration(migrations.Migration):
    """
    Put ``records_lead_queue_sort_idx`` back on databases that already applied
    0044 while that migration still dropped it.

    This is the get-next-lead order: call attempts ascending, then lead score
    descending, then newest. ``IF NOT EXISTS`` leaves the index alone where
    0044 never dropped it. Definition matches the index that was live in prod.
    """

    atomic = False

    dependencies = [
        ("crm_records", "0044_records_index_usage_cleanup"),
    ]

    operations = [
        migrations.RunSQL(
            """
            CREATE INDEX CONCURRENTLY IF NOT EXISTS records_lead_queue_sort_idx
            ON public.records USING btree (
                tenant_id,
                COALESCE(((data ->> 'call_attempts'::text))::integer, 0),
                COALESCE(((data ->> 'lead_score'::text))::double precision, ('-1'::integer)::double precision) DESC NULLS LAST,
                created_at DESC,
                updated_at DESC,
                id
            )
            WHERE (
                ((entity_type)::text = 'lead'::text)
                AND (is_deleted = false)
                AND (deleted_at IS NULL)
            );
            """,
            reverse_sql='DROP INDEX CONCURRENTLY IF EXISTS public."records_lead_queue_sort_idx";',
        ),
    ]
