from django.db import migrations


class Migration(migrations.Migration):
    """
    Codify ``object_hist_ephemeral_created_cutoff_idx``: created by hand in prod and used by the
    retention purge (core.log_retention), but not in any migration.
    IF NOT EXISTS makes this a no-op where it already exists.
    """

    atomic = False

    dependencies = [
        ("object_history", "0008_drop_redundant_indexes"),
    ]

    operations = [
        migrations.RunSQL(
            'CREATE INDEX CONCURRENTLY IF NOT EXISTS object_hist_ephemeral_created_cutoff_idx ON public.object_history USING btree (created_at, id) WHERE (persistent_history = false);',
            reverse_sql='DROP INDEX CONCURRENTLY IF EXISTS public."object_hist_ephemeral_created_cutoff_idx";',
        ),
    ]
