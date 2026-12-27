"""Credential admin request builders — machine tokens (ENH-005), enrollment
grants (host-machine-auth), interactive sessions, and user merges. Split from
``admin.py`` (QA-003b pure move)."""

from __future__ import annotations

from typing import Any, cast

from ._admin_request import (
    _AdminRequest,
    _parse_expect_ok,
    _parse_model,
    _parse_model_list,
    _parse_revoked_count,
)
from .admin_models import (
    _UNSET,
    EnrollmentGrant,
    HostCapability,
    InsertRule,
    MergeReport,
    MintedToken,
    SessionInfo,
    TokenInfo,
)


def _insert_values_json(rules: dict[str, InsertRule]) -> dict[str, Any]:
    return {table: rule.model_dump(by_alias=True, mode="json") for table, rule in rules.items()}


def _op_mint_token(
    db: str,
    name: str,
    *,
    expires_at: int | None = None,
    read_only: bool = False,
    tables: list[str] | None = None,
    host_capability: HostCapability | None = None,
    schema_read: bool = False,
    owner: str | None = None,
    insert_values: dict[str, InsertRule] | None = None,
) -> _AdminRequest:
    body: dict[str, Any] = {"db": db, "name": name, "readOnly": read_only}
    if expires_at is not None:
        body["expiresAt"] = expires_at
    if tables is not None:
        body["tables"] = list(tables)
    if host_capability is not None:
        body["hostCapability"] = host_capability.model_dump(by_alias=True, mode="json")
    if schema_read:
        body["schemaRead"] = True
    if owner is not None:
        body["owner"] = owner
    if insert_values is not None:
        body["insertValues"] = _insert_values_json(insert_values)
    return _AdminRequest("POST", "/admin/mint-token", {"json": body}, _parse_model(MintedToken))


def _op_revoke_token(token_id: str) -> _AdminRequest:
    return _AdminRequest(
        "POST",
        "/admin/revoke-token",
        {"json": {"tokenId": token_id}},
        _parse_expect_ok,
    )


def _op_update_token(
    token_id: str,
    tables: list[str] | None | object = _UNSET,
    *,
    owner: str | None | object = _UNSET,
    insert_values: dict[str, InsertRule] | None | object = _UNSET,
) -> _AdminRequest:
    body: dict[str, Any] = {}
    if tables is not _UNSET:
        body["tables"] = None if tables is None else list(cast("list[str]", tables))
    if owner is not _UNSET:
        body["owner"] = owner
    if insert_values is not _UNSET:
        body["insertValues"] = (
            None
            if insert_values is None
            else _insert_values_json(cast("dict[str, InsertRule]", insert_values))
        )
    return _AdminRequest(
        "PATCH",
        f"/admin/token/{token_id}",
        {"json": body},
        _parse_model(TokenInfo),
    )


# --- enrollment grants (host-machine-auth) ----------------------------------
#
# POST /admin/enrollment-grants (create, admin bearer) +
# POST /admin/revoke-enrollment-grant (revoke, admin bearer). The public
# redemption route, POST /auth/enroll, is NOT an admin route — it lives on the
# data-plane HTTP clients next to /auth/me (see par_rt_db.http_client).


def _op_create_enrollment_grant(
    db: str,
    name: str,
    capability: HostCapability,
    expires_at: int,
    *,
    token_expires_at: int | None = None,
) -> _AdminRequest:
    body: dict[str, Any] = {
        "db": db,
        "name": name,
        "capability": capability.model_dump(by_alias=True, mode="json"),
        "expiresAt": expires_at,
    }
    if token_expires_at is not None:
        body["tokenExpiresAt"] = token_expires_at
    return _AdminRequest(
        "POST",
        "/admin/enrollment-grants",
        {"json": body},
        _parse_model(EnrollmentGrant),
    )


def _op_revoke_enrollment_grant(grant_id: str) -> _AdminRequest:
    return _AdminRequest(
        "POST",
        "/admin/revoke-enrollment-grant",
        {"json": {"grantId": grant_id}},
        _parse_expect_ok,
    )


def _op_list_tokens(db: str) -> _AdminRequest:
    return _AdminRequest(
        "GET", "/admin/tokens", {"params": {"db": db}}, _parse_model_list(TokenInfo, "tokens")
    )


def _op_list_sessions(
    *,
    user: str | None = None,
    limit: int | None = None,
) -> _AdminRequest:
    params: dict[str, Any] = {}
    if user is not None:
        params["user"] = user
    if limit is not None:
        params["limit"] = limit
    return _AdminRequest(
        "GET", "/admin/sessions", {"params": params}, _parse_model_list(SessionInfo, "sessions")
    )


def _op_revoke_session(token_hash: str) -> _AdminRequest:
    return _AdminRequest("DELETE", f"/admin/sessions/{token_hash}", {}, _parse_expect_ok)


def _op_revoke_user_sessions(user_id: str) -> _AdminRequest:
    return _AdminRequest(
        "DELETE",
        "/admin/sessions",
        {"params": {"user": user_id}},
        _parse_revoked_count,
    )


def _op_revoke_expired_sessions() -> _AdminRequest:
    return _AdminRequest(
        "DELETE",
        "/admin/sessions",
        {"params": {"expired": "true"}},
        _parse_revoked_count,
    )


def _op_merge_users(anon_user_id: str, real_user_id: str) -> _AdminRequest:
    return _AdminRequest(
        "POST",
        "/admin/merge-users",
        {
            "json": {
                "anonUserId": anon_user_id,
                "realUserId": real_user_id,
                "confirm": real_user_id,
            }
        },
        _parse_model(MergeReport),
    )
