from __future__ import annotations

from django.db.models.signals import post_save, pre_save
from django.dispatch import receiver

from crm_records.models import Record

from .broadcast import (
    _PREVIOUS_ASSIGNED_ATTR,
    broadcast_record_updated,
    realtime_broadcast_skipped,
)

REALTIME_ENTITY_TYPES = frozenset({"lead", "support_ticket"})


def _assigned_to_from_data(data) -> object | None:
    if not isinstance(data, dict):
        return None
    return data.get("assigned_to")


@receiver(pre_save, sender=Record, dispatch_uid="realtime_stash_previous_assigned_to")
def stash_previous_assigned_to(sender, instance: Record, **kwargs) -> None:
    """Remember prior assignee so reassignment notifies that RM/CSE only (not the tenant)."""
    if kwargs.get("raw", False):
        return
    if getattr(instance, "entity_type", None) not in REALTIME_ENTITY_TYPES:
        setattr(instance, _PREVIOUS_ASSIGNED_ATTR, None)
        return
    if not getattr(instance, "pk", None):
        setattr(instance, _PREVIOUS_ASSIGNED_ATTR, None)
        return

    previous = (
        sender.objects.filter(pk=instance.pk)
        .values_list("data", flat=True)
        .first()
    )
    setattr(instance, _PREVIOUS_ASSIGNED_ATTR, _assigned_to_from_data(previous))


@receiver(post_save, sender=Record, dispatch_uid="realtime_broadcast_record_updated")
def notify_record_updated(sender, instance: Record, created: bool, **kwargs) -> None:
    if kwargs.get("raw", False):
        return
    if realtime_broadcast_skipped():
        return
    if instance.entity_type not in REALTIME_ENTITY_TYPES:
        return
    broadcast_record_updated(instance, created=created)
