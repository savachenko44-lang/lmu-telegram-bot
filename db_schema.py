"""Read-only startup checks for the PostgreSQL schema and the bot login."""

APP_ROLE = "lmu_bot_app"
API_ROLES = ("anon", "authenticated", "service_role", "authenticator")


class SchemaError(RuntimeError):
    """Safe, operator-facing schema or privilege error."""


# Keys, required non-null columns, defaults the application relies on, and
# runtime DML. Types are PostgreSQL's built-in type names (pg_type.typname).
_COLUMNS = {
    "subscribers": {
        "int8": "chat_id subscription_update_id",
        "int4": "notify_24h notify_1h notify_start daily offset_minutes feedback_mode",
        "text": "tz lang",
        "timestamptz": "subscription_updated_at",
    },
    "users": {"int8": "chat_id", "timestamptz": "first_seen last_seen"},
    "sent": {"text": "event_id kind", "int8": "chat_id"},
    "lmu_schema_meta": {"int4": "version", "timestamptz": "applied_at"},
    "lmu_schedule_state": {
        "int4": "id", "uuid": "snapshot_id", "jsonb": "events",
        "text": "composition_signature times_signature source",
        "timestamptz": "load_started_at load_finished_at stored_at",
    },
    "lmu_week_state": {
        "text": "week_key control_signature control_state snapshot_hash composition_signature "
                "times_signature service_version",
        "uuid": "snapshot_id", "jsonb": "confirmed_snapshot snapshot_history",
        "bool": "manual_hold", "int4": "attempt_count system_failures",
        "timestamptz": "control_captured_at control_error_at load_started_at load_finished_at "
                       "schedule_stored_at confirmed_at send_started_at send_completed_at "
                       "recipients_frozen_at final_alert_sent_at next_retry_at updated_at",
    },
    "lmu_week_recipient": {
        "text": "week_key status owner_id message_hash error_code",
        "int8": "chat_id", "int4": "attempts", "uuid": "attempt_id", "_uuid": "snapshot_ids",
        "timestamptz": "lease_until next_retry_at claimed_at finished_at updated_at",
    },
    "lmu_job": {
        "text": "job_id week_key kind state owner_id", "uuid": "attempt_id", "jsonb": "payload",
        "timestamptz": "run_at lease_until created_at updated_at",
    },
    "lmu_control_capture": {
        "text": "week_key status owner_id composition_signature", "uuid": "attempt_id",
        "timestamptz": "started_at completed_at",
    },
    "lmu_admin_notification": {
        "text": "week_key kind state owner_id error_code", "uuid": "attempt_id",
        "timestamptz": "lease_until next_retry_at created_at updated_at",
    },
    "lmu_admin_action": {
        "text": "request_key kind state", "int8": "chat_id message_id", "jsonb": "payload",
        "timestamptz": "expires_at accepted_at started_at finished_at",
    },
}

_KEYS = {
    "subscribers": "chat_id", "users": "chat_id", "sent": "event_id, chat_id, kind",
    "lmu_schema_meta": "version", "lmu_schedule_state": "id", "lmu_week_state": "week_key",
    "lmu_week_recipient": "week_key, chat_id", "lmu_job": "job_id", "lmu_control_capture": "week_key",
    "lmu_admin_notification": "week_key, kind", "lmu_admin_action": "request_key",
}
_NOT_NULL = {
    "lmu_schema_meta": "applied_at",
    "lmu_schedule_state": "snapshot_id events composition_signature times_signature "
                          "load_started_at load_finished_at stored_at source",
    "lmu_week_state": "control_state manual_hold attempt_count updated_at snapshot_history system_failures",
    "lmu_week_recipient": "status attempts updated_at snapshot_ids",
    "lmu_job": "kind run_at state created_at updated_at",
    "lmu_control_capture": "started_at status",
    "lmu_admin_notification": "state created_at updated_at",
    "lmu_admin_action": "kind chat_id payload state accepted_at",
}
_DEFAULTS = {
    "users": {"first_seen": "now()", "last_seen": "now()"},
    "lmu_schema_meta": {"applied_at": "now()"},
    "lmu_schedule_state": {"stored_at": "clock_timestamp()", "source": "'racecontrol'::text"},
    "lmu_week_state": {"control_state": "'missing'::text", "manual_hold": "false",
                       "attempt_count": "0", "updated_at": "now()", "system_failures": "0",
                       "snapshot_history": "'{}'::jsonb"},
    "lmu_week_recipient": {"attempts": "0", "updated_at": "now()", "snapshot_ids": "'{}'::uuid[]"},
    "lmu_job": {"state": "'planned'::text", "created_at": "now()", "updated_at": "now()"},
    "lmu_admin_notification": {"created_at": "now()", "updated_at": "now()"},
    "lmu_admin_action": {"state": "'pending'::text", "payload": "'{}'::jsonb",
                         "accepted_at": "clock_timestamp()"},
}

_READ_WRITE = frozenset(("SELECT", "INSERT", "UPDATE"))
_DML = {
    **dict.fromkeys(_COLUMNS, _READ_WRITE),
    "users": _READ_WRITE | {"DELETE"},
    "sent": frozenset(("SELECT", "INSERT")),
    "lmu_schema_meta": frozenset(("SELECT",)),
    "lmu_week_state": _READ_WRITE | {"DELETE"},
    "lmu_control_capture": _READ_WRITE | {"DELETE"},
    "lmu_admin_action": _READ_WRITE | {"DELETE"},
}


def _allowed_values(column, values):
    choices = ", ".join(f"'{value}'::text" for value in values.split())
    return f"CHECK (({column} = ANY (ARRAY[{choices}])))"


_WEEK_FK = "FOREIGN KEY (week_key) REFERENCES lmu_week_state(week_key) ON DELETE CASCADE"
_CONSTRAINTS = {
    "subscribers": ("CHECK (((subscription_update_id IS NULL) = (subscription_updated_at IS NULL)))",),
    "lmu_schedule_state": ("CHECK ((id = 1))",),
    "lmu_week_state": (_allowed_values("control_state", "missing valid error"),
                       "CHECK ((attempt_count >= 0))", "CHECK ((system_failures >= 0))"),
    "lmu_week_recipient": (_WEEK_FK, _allowed_values("status", "pending sending sent deferred failed uncertain skipped"),
                           "CHECK ((attempts >= 0))"),
    "lmu_job": (_WEEK_FK,
                _allowed_values("kind", "daily_update weekly_cycle weekly_digest weekly_retry digest_resume reconcile"),
                _allowed_values("state", "planned running completed expired abandoned")),
    "lmu_control_capture": (_allowed_values("status", "in_progress committed failed"),),
    "lmu_admin_notification": (_WEEK_FK, _allowed_values("kind", "cycle_start_failed partial_digest final_alert"),
                               _allowed_values("state", "pending reserved delivered uncertain suppressed")),
    "lmu_admin_action": (_allowed_values("kind", "refresh broadcast manual_start manual_resume"),
                         _allowed_values("state", "offered pending running completed uncertain")),
}


async def _check_columns_and_constraints(conn, relations):
    rows = await conn.fetch("""
        SELECT c.relname, a.attname, t.typname, a.attnotnull, a.atttypmod,
               a.attgenerated <> '' OR a.attidentity <> '' AS generated,
               pg_get_expr(d.adbin, d.adrelid) AS default_expr
          FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
          LEFT JOIN pg_type t ON t.oid = a.atttypid AND t.typnamespace = 'pg_catalog'::regnamespace
          LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
         WHERE a.attrelid = ANY($1::oid[]) AND a.attnum > 0 AND NOT a.attisdropped
        """, relations)
    columns = {(row["relname"], row["attname"]): row for row in rows}
    for table, type_columns in _COLUMNS.items():
        not_null = set(_NOT_NULL.get(table, "").split()) | set(_KEYS[table].split(", "))
        defaults = _DEFAULTS.get(table, {})
        for pg_type, names in type_columns.items():
            for name in names.split():
                row = columns.pop((table, name), None)
                if (row is None or row["typname"] != pg_type or row["generated"] or row["atttypmod"] != -1
                        or (table.startswith("lmu_") and row["attnotnull"] != (name in not_null))
                        or (name in ("subscription_update_id", "subscription_updated_at") and row["attnotnull"])
                        or (name in defaults and row["default_expr"] != defaults[name])):
                    raise SchemaError(f"schema mismatch: {table}.{name}")
    for (table, name), row in columns.items():
        if row["attnotnull"] and row["default_expr"] is None and not row["generated"]:
            raise SchemaError(f"unexpected required column: {table}.{name}")

    rows = await conn.fetch("""
        SELECT c.relname, pg_get_constraintdef(k.oid) AS definition
          FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid
          LEFT JOIN pg_index i ON i.indexrelid = k.conindid
         WHERE k.conrelid = ANY($1::oid[]) AND k.convalidated AND NOT k.condeferrable
           AND (k.contype <> 'p' OR (i.indisvalid AND i.indisready))
        """, relations)
    constraints = {(row["relname"], row["definition"]) for row in rows}
    for table, primary_key in _KEYS.items():
        for definition in (f"PRIMARY KEY ({primary_key})", *_CONSTRAINTS.get(table, ())):
            if (table, definition) not in constraints:
                raise SchemaError(f"missing or incompatible constraint on {table}: {definition}")


async def _check_permissions(conn, relations):
    rows = await conn.fetch("""
        SELECT c.relname, p.polname,
               p.polcmd = '*' AND p.polpermissive
               AND p.polroles = ARRAY[to_regrole(current_user)::oid]
               AND pg_get_expr(p.polqual, p.polrelid) = 'true'
               AND pg_get_expr(p.polwithcheck, p.polrelid) = 'true' AS app_policy
          FROM pg_class c LEFT JOIN pg_policy p ON p.polrelid = c.oid
         WHERE c.oid = ANY($1::oid[])
        """, relations)
    if len(rows) != len(relations) or not all(
            row["polname"] == "lmu_bot_access" and row["app_policy"] for row in rows):
        raise SchemaError("application RLS policies mismatch")

    privileges = ["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"]
    if conn.get_server_version().major >= 17:
        privileges.append("MAINTAIN")
    rows = await conn.fetch("""
        SELECT c.relname, p.priv,
               has_table_privilege(c.oid, p.priv) AS table_access,
               CASE WHEN p.priv IN ('SELECT','INSERT','UPDATE','REFERENCES')
                    THEN has_any_column_privilege(c.oid, p.priv) ELSE false END AS column_access,
               has_table_privilege(c.oid, p.priv || ' WITH GRANT OPTION') OR
               CASE WHEN p.priv IN ('SELECT','INSERT','UPDATE','REFERENCES')
                    THEN has_any_column_privilege(c.oid, p.priv || ' WITH GRANT OPTION')
                    ELSE false END AS grant_option
          FROM pg_class c CROSS JOIN unnest($2::text[]) AS p(priv)
         WHERE c.oid = ANY($1::oid[])
        """, relations, privileges)
    for row in rows:
        table, privilege = row["relname"], row["priv"]
        expected = privilege in _DML[table]
        if (row["table_access"] != expected or row["grant_option"]
                or (not expected and row["column_access"])):
            raise SchemaError(f"application privilege mismatch: {table} {privilege}")

    # has_*_privilege accounts for inherited privileges. Also check roles
    # reachable by SET ROLE, even if the client doesn't inherit their ACL.
    set_role = "SET" if conn.get_server_version().major >= 16 else "MEMBER"
    leak = await conn.fetchrow("""
        WITH clients AS (
            SELECT 'PUBLIC'::text AS client, 0::oid AS effective_role
            UNION ALL
            SELECT client.rolname, delegated.oid
              FROM pg_roles client JOIN pg_roles delegated
                ON client.oid = delegated.oid OR pg_has_role(client.oid, delegated.oid, $4)
             WHERE client.rolname = ANY($2::text[])
        )
        SELECT client, c.relname
          FROM clients CROSS JOIN pg_class c
         WHERE c.oid = ANY($1::oid[])
           AND (has_table_privilege(effective_role, c.oid, $3)
                OR has_any_column_privilege(effective_role, c.oid, 'SELECT,INSERT,UPDATE,REFERENCES'))
         LIMIT 1
        """, relations, API_ROLES, ",".join(privileges), set_role)
    if leak:
        raise SchemaError(f"unexpected client privileges: {leak['client']} on {leak['relname']}")


async def validate_app_schema(conn):
    restricted = await conn.fetchval("""
        SELECT rolcanlogin AND current_user = session_user
               AND NOT (rolsuper OR rolinherit OR rolbypassrls OR rolcreatedb OR rolcreaterole OR rolreplication)
               AND NOT EXISTS (SELECT 1 FROM pg_auth_members WHERE member = r.oid)
               AND has_schema_privilege('public', 'USAGE')
               AND NOT has_schema_privilege('public', 'CREATE')
               AND NOT has_database_privilege(current_database(), 'CREATE')
               AND current_setting('row_security') = 'on'
          FROM pg_roles r WHERE rolname = current_user AND rolname = $1
        """, APP_ROLE)
    if not restricted:
        raise SchemaError("database login must be the restricted lmu_bot_app role")

    tables = await conn.fetch("""
        SELECT c.oid, c.relname, c.relkind = 'r' AND c.relpersistence = 'p'
               AND c.relowner <> to_regrole(current_user)::oid
               AND c.relrowsecurity AND row_security_active(c.oid) AS protected
          FROM pg_class c
         WHERE c.relnamespace = 'public'::regnamespace AND c.relname = ANY($1::text[])
        """, list(_COLUMNS))
    if len(tables) != len(_COLUMNS) or not all(row["protected"] for row in tables):
        raise SchemaError("application tables missing or RLS is inactive")

    relations = [row["oid"] for row in tables]
    await _check_columns_and_constraints(conn, relations)
    await _check_permissions(conn, relations)
    versions = await conn.fetch("SELECT version FROM public.lmu_schema_meta WHERE version IN (1, 2, 3)")
    if {row["version"] for row in versions} != {1, 2, 3}:
        raise SchemaError("Stage 3, Stage 5A and Stage 5B migrations are required")
