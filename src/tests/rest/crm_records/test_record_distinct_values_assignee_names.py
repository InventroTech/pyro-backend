"""
GET /crm-records/records/distinct-values/?field=assigned_to labels each user id with the
person's name (the value stays the id), including members that were later removed.
"""

import uuid

import pytest
from django.core.cache import cache
from django.urls import reverse
from django.utils import timezone
from rest_framework.test import APIClient

from authz.models import TenantMembership
from crm_records.models import Record
from tests.factories import RoleFactory, TenantFactory, TenantMembershipFactory, UserFactory


def _setup():
    cache.clear()
    tenant = TenantFactory(slug=f"distinct-assignee-{uuid.uuid4().hex[:8]}")
    role = RoleFactory(tenant=tenant, key="AGENT", name="Agent")
    caller_uid = uuid.uuid4()
    caller = UserFactory(email="caller-distinct@example.com", supabase_uid=str(caller_uid))
    TenantMembershipFactory(
        tenant=tenant, user_id=caller_uid, email=caller.email.lower(), role=role, is_active=True
    )
    return tenant, role, caller


def _get(caller, tenant, field="assigned_to"):
    client = APIClient()
    client.force_authenticate(user=caller)
    return client.get(
        reverse("crm_records:record-distinct-values"),
        {"entity_type": "support_ticket", "field": field},
        HTTP_X_TENANT_SLUG=tenant.slug,
    )


def _ticket(tenant, assigned_to, cse_name=None):
    data = {"name": "T", "assigned_to": str(assigned_to)}
    if cse_name:
        data["cse_name"] = cse_name
    return Record.objects.create(tenant=tenant, entity_type="support_ticket", data=data)


@pytest.mark.django_db
def test_assigned_to_options_use_member_name_and_keep_id_as_value():
    tenant, role, caller = _setup()
    uid = uuid.uuid4()
    TenantMembershipFactory(
        tenant=tenant, user_id=uid, email="live@example.com", role=role, name="Live Person", is_active=True
    )
    _ticket(tenant, uid)

    response = _get(caller, tenant)

    assert response.status_code == 200
    assert response.data["results"] == [{"label": "Live Person", "value": str(uid)}]
    assert response.data["values"] == [str(uid)]


@pytest.mark.django_db
def test_assigned_to_removed_member_resolved_via_cse_name_email():
    tenant, role, caller = _setup()
    old_uid = uuid.uuid4()
    removed = TenantMembershipFactory(
        tenant=tenant, user_id=None, email="gone@example.com", role=role, name="Gone Person", is_active=False
    )
    TenantMembership.all_objects.filter(pk=removed.pk).update(deleted_at=timezone.now())
    _ticket(tenant, old_uid, cse_name="gone@example.com")

    response = _get(caller, tenant)

    assert response.data["results"] == [{"label": "Gone Person", "value": str(old_uid)}]


@pytest.mark.django_db
def test_assigned_to_unknown_member_never_shows_email_or_id_as_name():
    tenant, _role, caller = _setup()
    with_email = uuid.uuid4()
    without_email = uuid.uuid4()
    _ticket(tenant, with_email, cse_name="nomembership@example.com")
    _ticket(tenant, without_email)

    response = _get(caller, tenant)

    labels = {r["value"]: r["label"] for r in response.data["results"]}
    assert labels[str(with_email)] == str(with_email)
    assert labels[str(without_email)] == str(without_email)
    assert all("@" not in label for label in labels.values())


@pytest.mark.django_db
def test_assigned_to_same_person_with_two_ids_both_show_name():
    tenant, role, caller = _setup()
    removed = TenantMembershipFactory(
        tenant=tenant, user_id=None, email="twice@example.com", role=role, name="Twice", is_active=False
    )
    TenantMembership.all_objects.filter(pk=removed.pk).update(deleted_at=timezone.now())
    first, second = uuid.uuid4(), uuid.uuid4()
    _ticket(tenant, first, cse_name="twice@example.com")
    _ticket(tenant, second, cse_name="twice@example.com")

    response = _get(caller, tenant)

    labels = sorted(r["label"] for r in response.data["results"])
    assert labels == ["Twice", "Twice"]


@pytest.mark.django_db
def test_assigned_to_name_for_removed_member_from_other_tenant_is_used():
    tenant, _role, caller = _setup()
    other = TenantFactory(slug=f"other-{uuid.uuid4().hex[:8]}")
    other_role = RoleFactory(tenant=other, key="AGENT", name="Agent")
    TenantMembershipFactory(
        tenant=other, user_id=None, email="shreya-x@example.com", role=other_role, name="Shreya", is_active=True
    )
    uid = uuid.uuid4()
    _ticket(tenant, uid, cse_name="shreya-x@example.com")

    response = _get(caller, tenant)

    assert response.data["results"] == [{"label": "Shreya", "value": str(uid)}]


@pytest.mark.django_db
def test_assigned_to_other_tenant_email_without_name_is_not_used():
    tenant, _role, caller = _setup()
    other = TenantFactory(slug=f"other-{uuid.uuid4().hex[:8]}")
    other_role = RoleFactory(tenant=other, key="AGENT", name="Agent")
    TenantMembershipFactory(
        tenant=other, user_id=None, email="noname-x@example.com", role=other_role, name="", is_active=True
    )
    uid = uuid.uuid4()
    _ticket(tenant, uid, cse_name="noname-x@example.com")

    response = _get(caller, tenant)

    assert response.data["results"] == [{"label": str(uid), "value": str(uid)}]


@pytest.mark.django_db
def test_other_fields_are_not_relabelled():
    tenant, _role, caller = _setup()
    Record.objects.create(
        tenant=tenant, entity_type="support_ticket", data={"engineer": "Some Engineer"}
    )

    response = _get(caller, tenant, field="engineer")

    assert response.data["results"] == [{"label": "Some Engineer", "value": "Some Engineer"}]
