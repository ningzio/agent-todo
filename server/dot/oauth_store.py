"""Opaque Dot OAuth grants. Only SHA-256 digests of credentials reach SQLite."""
from __future__ import annotations

import base64
import hashlib
import re
import secrets
from datetime import timedelta

from server.auth import tokens_equal
from server.config import Settings
from server.db import Database, iso, now_dt

READ_SCOPE = "dot.read"
CREATE_TASK_SCOPE = "dot.create_task"
SCOPES = (READ_SCOPE, CREATE_TASK_SCOPE)
CODE_TTL = 600
ACCESS_TTL = 3600
REFRESH_TTL = 30 * 24 * 3600
VERIFIER = re.compile(r"[A-Za-z0-9._~-]{43,128}\Z")
CHALLENGE = re.compile(r"[A-Za-z0-9_-]{43}\Z")


def digest(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def challenge(verifier: str) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()


def issuer(settings: Settings) -> str:
    return settings.hub_public_url.rstrip("/")


def resource_url(settings: Settings) -> str:
    return issuer(settings) + "/mcp/dot"


def init_schema(c) -> None:
    # Called inside Database's migration transaction, including on existing DBs.
    for sql in (
        "CREATE TABLE IF NOT EXISTS dot_oauth_requests ("
        "request_hash TEXT PRIMARY KEY, session_hash TEXT NOT NULL, "
        "principal_id TEXT NOT NULL, client_id TEXT NOT NULL, resource TEXT NOT NULL, "
        "redirect_uri TEXT NOT NULL, code_challenge TEXT NOT NULL, state TEXT, scope TEXT NOT NULL DEFAULT 'dot.read', "
        "created_at TEXT NOT NULL, expires_at TEXT NOT NULL, used_at TEXT)",
        "CREATE TABLE IF NOT EXISTS dot_oauth_codes ("
        "code_hash TEXT PRIMARY KEY, principal_id TEXT NOT NULL, client_id TEXT NOT NULL, "
        "resource TEXT NOT NULL, redirect_uri TEXT NOT NULL, code_challenge TEXT NOT NULL, scope TEXT NOT NULL DEFAULT 'dot.read', "
        "created_at TEXT NOT NULL, expires_at TEXT NOT NULL, used_at TEXT)",
        "CREATE TABLE IF NOT EXISTS dot_oauth_tokens ("
        "access_hash TEXT PRIMARY KEY, refresh_hash TEXT UNIQUE NOT NULL, "
        "authorization_code_hash TEXT NOT NULL, principal_id TEXT NOT NULL, "
        "client_id TEXT NOT NULL, resource TEXT NOT NULL, scope TEXT NOT NULL DEFAULT 'dot.read', "
        "created_at TEXT NOT NULL, expires_at TEXT NOT NULL, refresh_expires_at TEXT NOT NULL, "
        "refresh_used_at TEXT, revoked_at TEXT)",
    ):
        c.execute(sql)
    for table, additions in {
        "dot_oauth_requests": {"scope": "TEXT NOT NULL DEFAULT 'dot.read'"},
        "dot_oauth_codes": {"scope": "TEXT NOT NULL DEFAULT 'dot.read'"},
        "dot_oauth_tokens": {
            "authorization_code_hash": "TEXT NOT NULL DEFAULT ''",
            "scope": "TEXT NOT NULL DEFAULT 'dot.read'",
        },
    }.items():
        columns = {row["name"] for row in c.execute(f"PRAGMA table_info({table})")}
        for name, definition in additions.items():
            if name not in columns:
                c.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")


def normalize_scope(scope: str | None) -> str | None:
    requested = (scope or READ_SCOPE).split()
    if len(set(requested)) != len(requested) or READ_SCOPE not in requested or set(requested) - set(SCOPES):
        return None
    return " ".join(name for name in SCOPES if name in requested)


class DotOAuthStore:
    def __init__(self, db: Database, settings: Settings):
        self.db, self.settings = db, settings

    def _bound(self, row) -> bool:
        return (row["principal_id"] == self.settings.dot_principal_id
                and row["client_id"] == self.settings.dot_oauth_client_id
                and row["resource"] == resource_url(self.settings))

    def request_consent(self, params: dict[str, str], session: str) -> str:
        nonce = secrets.token_urlsafe(32)
        ts = now_dt()
        with self.db.transaction() as c:
            c.execute("INSERT INTO dot_oauth_requests(request_hash,session_hash,principal_id,client_id,resource,"
                      "redirect_uri,code_challenge,state,scope,created_at,expires_at,used_at) "
                      "VALUES(?,?,?,?,?,?,?,?,?,?,?,NULL)", (
                digest(nonce), digest(session), self.settings.dot_principal_id,
                params["client_id"], resource_url(self.settings), params["redirect_uri"],
                params["code_challenge"], params.get("state"), params["scope"], iso(ts),
                iso(ts + timedelta(seconds=CODE_TTL)),
            ))
        return nonce

    def consent(self, nonce: str, session: str, *, allow: bool) -> tuple[dict, str | None] | None:
        ts = now_dt()
        with self.db.transaction() as c:
            row = c.execute("SELECT * FROM dot_oauth_requests WHERE request_hash=?", (digest(nonce),)).fetchone()
            if (row is None or not self._bound(row) or row["used_at"] is not None
                    or row["expires_at"] <= iso(ts) or not tokens_equal(row["session_hash"], digest(session))
                    or row["redirect_uri"] not in self.settings.parsed_dot_oauth_redirect_uris()):
                return None
            c.execute("UPDATE dot_oauth_requests SET used_at=? WHERE request_hash=?", (iso(ts), digest(nonce)))
            code = None
            if allow:
                code = secrets.token_urlsafe(32)
                c.execute("INSERT INTO dot_oauth_codes(code_hash,principal_id,client_id,resource,redirect_uri,"
                          "code_challenge,scope,created_at,expires_at,used_at) VALUES(?,?,?,?,?,?,?,?,?,NULL)", (
                    digest(code), row["principal_id"], row["client_id"], row["resource"],
                    row["redirect_uri"], row["code_challenge"], row["scope"], iso(ts),
                    iso(ts + timedelta(seconds=CODE_TTL)),
                ))
            return dict(row), code

    def _issue(self, c, authorization_code_hash: str, scope: str) -> dict:
        access, refresh = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
        ts = now_dt()
        c.execute("INSERT INTO dot_oauth_tokens(access_hash,refresh_hash,authorization_code_hash,"
                  "principal_id,client_id,resource,scope,created_at,expires_at,refresh_expires_at) "
                  "VALUES(?,?,?,?,?,?,?,?,?,?)", (
            digest(access), digest(refresh), authorization_code_hash, self.settings.dot_principal_id,
            self.settings.dot_oauth_client_id, resource_url(self.settings), scope, iso(ts),
            iso(ts + timedelta(seconds=ACCESS_TTL)), iso(ts + timedelta(seconds=REFRESH_TTL)),
        ))
        return {"access_token": access, "token_type": "Bearer", "expires_in": ACCESS_TTL,
                "refresh_token": refresh, "scope": scope}

    def exchange(self, code: str, redirect_uri: str, verifier: str) -> dict | None:
        if not VERIFIER.fullmatch(verifier):
            return None
        with self.db.transaction() as c:
            row = c.execute("SELECT * FROM dot_oauth_codes WHERE code_hash=?", (digest(code),)).fetchone()
            if (row is None or not self._bound(row) or row["expires_at"] <= iso(now_dt())
                    or row["redirect_uri"] != redirect_uri
                    or redirect_uri not in self.settings.parsed_dot_oauth_redirect_uris()
                    or not tokens_equal(row["code_challenge"], challenge(verifier))):
                return None
            if row["used_at"] is not None:
                # RFC 6749 §4.1.2: a replayed code should invalidate the token
                # family minted from it, including pairs produced by refresh.
                c.execute("UPDATE dot_oauth_tokens SET revoked_at=? WHERE authorization_code_hash=? "
                          "AND revoked_at IS NULL", (iso(now_dt()), digest(code)))
                return None
            c.execute("UPDATE dot_oauth_codes SET used_at=? WHERE code_hash=?", (iso(now_dt()), digest(code)))
            return self._issue(c, digest(code), row["scope"])

    def refresh(self, token: str, requested_scope: str | None = None) -> dict | None:
        with self.db.transaction() as c:
            row = c.execute("SELECT * FROM dot_oauth_tokens WHERE refresh_hash=?", (digest(token),)).fetchone()
            if (row is None or not self._bound(row)
                    or row["refresh_expires_at"] <= iso(now_dt())
                    or (requested_scope is not None
                        and set(requested_scope.split()) - set(row["scope"].split()))):
                return None
            if row["revoked_at"] is not None or row["refresh_used_at"] is not None:
                # Rotation reuse signals a replay; invalidate every descendant.
                c.execute("UPDATE dot_oauth_tokens SET revoked_at=? WHERE authorization_code_hash=? "
                          "AND revoked_at IS NULL", (iso(now_dt()), row["authorization_code_hash"]))
                return None
            # Retire both credentials atomically with insertion of their replacements.
            ts = iso(now_dt())
            c.execute("UPDATE dot_oauth_tokens SET refresh_used_at=?,revoked_at=? WHERE refresh_hash=?",
                      (ts, ts, digest(token)))
            return self._issue(c, row["authorization_code_hash"], requested_scope or row["scope"])

    def access_scope(self, token: str) -> str | None:
        if not self.settings.dot_oauth_enabled or not token:
            return None
        with self.db._lock:
            row = self.db._conn.execute("SELECT * FROM dot_oauth_tokens WHERE access_hash=?", (digest(token),)).fetchone()
            if (row is None or not self._bound(row) or row["revoked_at"] is not None
                    or row["expires_at"] <= iso(now_dt())):
                return None
            return row["scope"]

    def valid_access(self, token: str) -> bool:
        return self.access_scope(token) is not None

    def revoke(self, token: str) -> None:
        """Revoke a credential pair; no cache delays subsequent MCP/refresh checks."""
        hashed = digest(token)
        with self.db.transaction() as c:
            c.execute("UPDATE dot_oauth_tokens SET revoked_at=? WHERE access_hash=? OR refresh_hash=?",
                      (iso(now_dt()), hashed, hashed))
