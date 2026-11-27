"""Collect schema and access evidence from a new, disposable loopback cluster."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[1]
MIGRATION_SETS = ("migrations", "execution-migrations", "portfolio-migrations", "identity-migrations", "history-migrations")
CATALOG = """
WITH namespaces AS (
    SELECT oid,nspname,nspacl,nspowner FROM pg_namespace
    WHERE nspname IN ('public','ops','reference','instrument','source','execution','portfolio','identity','history_slice','synthetic_broker',
                      '_timescaledb_internal','_timescaledb_catalog','_timescaledb_config','_timescaledb_functions','timescaledb_information','timescaledb_experimental')
), relations AS (
    SELECT c.*, n.nspname FROM pg_class c JOIN namespaces n ON n.oid=c.relnamespace WHERE c.relkind IN ('r','p','v','m','S','f')
), indexes AS (
    SELECT r.nspname AS schema,r.relname AS relation,i.indexrelid::regclass::text AS name,
           pg_get_indexdef(i.indexrelid) AS definition, i.indisvalid AS valid, i.indisready AS ready,
           i.indisunique AS unique_index,i.indisprimary AS primary_index,i.indisexclusion AS exclusion_index
    FROM pg_index i JOIN relations r ON r.oid=i.indrelid
)
SELECT json_build_object(
  'postgresql',current_setting('server_version'),
  'extensions',(SELECT json_agg(json_build_object('name',extname,'version',extversion) ORDER BY extname) FROM pg_extension),
  'schemas',(SELECT json_agg(json_build_object('name',nspname,'owner',pg_get_userbyid(nspowner),'acl',nspacl) ORDER BY nspname) FROM namespaces),
  'relations',(SELECT json_agg(json_build_object('schema',r.nspname,'name',r.relname,'kind',r.relkind,
        'owner',pg_get_userbyid(r.relowner),'acl',r.relacl,'row_security',r.relrowsecurity,
        'columns',(SELECT json_agg(json_build_object('name',a.attname,'type',format_type(a.atttypid,a.atttypmod),
          'not_null',a.attnotnull,'acl',a.attacl,'default',pg_get_expr(d.adbin,d.adrelid)) ORDER BY a.attnum)
          FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
          WHERE a.attrelid=r.oid AND a.attnum>0 AND NOT a.attisdropped))
        ORDER BY r.nspname,r.relname) FROM relations r),
  'indexes',(SELECT json_agg(row_to_json(i) ORDER BY i.schema,i.relation,i.name) FROM indexes i),
  'constraints',(SELECT json_agg(json_build_object('schema',r.nspname,'relation',r.relname,'name',c.conname,'type',c.contype,
        'definition',pg_get_constraintdef(c.oid),'validated',c.convalidated,
        'target',(SELECT format('%I.%I',n.nspname,t.relname) FROM pg_class t JOIN pg_namespace n ON n.oid=t.relnamespace WHERE t.oid=c.confrelid))
        ORDER BY r.nspname,r.relname,c.conname) FROM pg_constraint c JOIN relations r ON r.oid=c.conrelid),
  'routines',(SELECT json_agg(json_build_object('schema',n.nspname,'name',p.proname,'signature',pg_get_function_identity_arguments(p.oid),
        'security_definer',p.prosecdef,'owner',pg_get_userbyid(p.proowner),'acl',p.proacl,'settings',p.proconfig)
        ORDER BY n.nspname,p.proname) FROM pg_proc p JOIN namespaces n ON p.pronamespace=n.oid),
  'triggers',(SELECT json_agg(json_build_object('schema',r.nspname,'relation',r.relname,'definition',pg_get_triggerdef(t.oid))
        ORDER BY r.nspname,r.relname,t.tgname) FROM pg_trigger t JOIN relations r ON r.oid=t.tgrelid WHERE NOT t.tgisinternal),
  'roles',(SELECT json_agg(json_build_object('name',rolname,'login',rolcanlogin,'superuser',rolsuper,'create_role',rolcreaterole,
        'create_database',rolcreatedb,'replication',rolreplication,'bypass_rls',rolbypassrls) ORDER BY rolname)
        FROM pg_roles WHERE rolname NOT LIKE 'pg_%'),
  'memberships',(SELECT json_agg(json_build_object('group',p.rolname,'member',m.rolname,'admin',a.admin_option)
        ORDER BY p.rolname,m.rolname) FROM pg_auth_members a JOIN pg_roles p ON p.oid=a.roleid
        JOIN pg_roles m ON m.oid=a.member WHERE p.rolname NOT LIKE 'pg_%' OR m.rolname NOT LIKE 'pg_%'),
  'relation_grants',(SELECT json_agg(json_build_object('schema',r.nspname,'relation',r.relname,'grantee',
        CASE WHEN a.grantee=0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee) END,
        'privilege',a.privilege_type,'grantable',a.is_grantable) ORDER BY r.nspname,r.relname,a.grantee,a.privilege_type)
        FROM relations r CROSS JOIN LATERAL aclexplode(r.relacl) a),
  'database_acl',(SELECT datacl FROM pg_database WHERE datname=current_database()),
  'default_acl',(SELECT json_agg(json_build_object('role',pg_get_userbyid(defaclrole),'schema',defaclnamespace::regnamespace::text,
        'type',defaclobjtype,'acl',defaclacl)) FROM pg_default_acl)
);
"""

IDENTITY_SAMPLE = """
INSERT INTO identity.users(id) SELECT md5('user'||v)::uuid FROM generate_series(1,5000) v;
INSERT INTO identity.session(id,user_id,device,absolute_expiry,idle_expiry,access_expiry,access_digest)
SELECT md5('session'||v)::uuid,md5('user'||((v-1)%5000+1))::uuid,'Audit synthetic',
    now()+interval '1 day',now()+interval '2 hours',now()+interval '5 minutes',decode(md5('token'||v)||md5('nonce'||v),'hex')
FROM generate_series(1,10000) v;
INSERT INTO identity.refresh(digest,session_id)
SELECT decode(md5('refresh'||v)||md5('other'||v),'hex'),md5('session'||v)::uuid
FROM generate_series(1,10000) v;
INSERT INTO identity.challenge(token,operation,expires_at)
SELECT decode(md5('challenge'||v)||md5('nonce'||v),'hex'),'register',now()+make_interval(secs=>v-5)
FROM generate_series(1,10000) v;
ANALYZE identity.session; ANALYZE identity.refresh; ANALYZE identity.challenge;
"""
PLAN_QUERIES = {
    "session": """SELECT user_id,id FROM identity.session WHERE access_digest=decode(md5('token500')||md5('nonce500'),'hex')
                  AND revoked_at IS NULL AND least(access_expiry,idle_expiry,absolute_expiry)>now()""",
    "refresh": """SELECT r.session_id,s.user_id FROM identity.refresh r JOIN identity.session s ON r.session_id=s.id
                  WHERE r.digest=decode(md5('refresh500')||md5('other500'),'hex')""",
    "challenge-retention": """SELECT token FROM identity.challenge WHERE expires_at<=statement_timestamp()
                              ORDER BY expires_at LIMIT 200 FOR UPDATE SKIP LOCKED""",
}
ORDER_SAMPLE = """
INSERT INTO execution.account(tenant,id,provider)
SELECT md5('audit-tenant')::uuid,md5('audit-account'||a)::uuid,md5('reference-fixture')::uuid
FROM generate_series(1,50) a;
INSERT INTO execution.orders(id,tenant,account,instrument,listing,binding,projection,sequence)
SELECT md5('audit-order'||a||'-'||v)::uuid,md5('audit-tenant')::uuid,md5('audit-account'||a)::uuid,
       l.instrument_id,l.id,'{}','{}',1
FROM generate_series(1,50) a CROSS JOIN generate_series(1,100) v
CROSS JOIN instrument.listing l WHERE l.id=md5('exec-listing-equity')::uuid;
ANALYZE execution.orders;
"""
ORDER_PLAN = """EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
    SELECT id FROM execution.orders WHERE tenant=md5('audit-tenant')::uuid
    AND account=md5('audit-account25')::uuid AND id>'00000000-0000-0000-0000-000000000000'
    ORDER BY id LIMIT 32"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", type=Path, required=True)
    args = parser.parse_args()
    pg = args.pg_bin.resolve(strict=True)
    out = ROOT / "target" / "security-integration" / ("inventory-" + uuid.uuid4().hex)
    out.mkdir(parents=True)
    print(out, flush=True)
    password = uuid.uuid4().hex
    env = {**os.environ, "PGPASSWORD": password}
    for name in ("PGOPTIONS", "PGSERVICE", "PGSERVICEFILE"):
        env.pop(name, None)
    role = "parity_test_admin"
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = str(probe.getsockname()[1])
    with tempfile.TemporaryDirectory(prefix="parity-audit-") as temporary:
        data = Path(temporary) / "cluster"
        password_file = Path(temporary) / "bootstrap-password"
        password_file.write_text(password + "\n", encoding="ascii")

        def tool(exe, *arguments, label):
            output = out / f"{label}.stdout"
            with (out / f"{label}.stderr").open("wb") as stderr, output.open("wb") as stdout:
                process = subprocess.run(
                    [str(pg / (exe + (".exe" if os.name == "nt" else ""))), *map(str, arguments)],
                    cwd=ROOT, stderr=stderr, stdout=stdout, env=env, timeout=120, check=False,
                )
            if process.returncode:
                raise RuntimeError(f"{label} failed; see diagnostic artifact")
            return output.read_text(encoding="utf-8")

        def sql(db, *arguments, label):
            return tool("psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1",
                        "-p", port, "-U", role, "-d", db, *arguments, label=label)

        try:
            tool("initdb", "-D", data, "-U", role, "--auth=scram-sha-256", f"--pwfile={password_file}",
                 "--encoding=UTF8", "--locale=C", "--no-instructions", label="initdb")
        finally:
            password_file.unlink(missing_ok=True)
        with (data / "postgresql.conf").open("a", encoding="ascii") as settings:
            settings.write(f"\nlisten_addresses='127.0.0.1'\nport={port}\nshared_preload_libraries='timescaledb'\n"
                           "timescaledb.telemetry_level=off\nfsync=on\nsynchronous_commit=on\n")
        started = False
        try:
            tool("pg_ctl", "-D", data, "-l", out / "postgres.log", "-w", "-t", "30", "start", label="start")
            started = True
            main_db = "parity_test_" + uuid.uuid4().hex
            historical = "parity_history_test_" + uuid.uuid4().hex
            broker = "parity_test_" + uuid.uuid4().hex
            for db in (main_db, historical, broker):
                sql("postgres", "-c", f"CREATE DATABASE {db}", label=f"create-{db}")
            sql(main_db, "-f", "bootstrap/roles.sql", label="role-bootstrap")
            sql(main_db, "-c", "CREATE ROLE parity_execution NOLOGIN; CREATE ROLE parity_test_broker NOLOGIN",
                label="execution-roles")
            ledger = []
            for directory in MIGRATION_SETS:
                for path in sorted((ROOT / directory).glob("*.sql")):
                    digest = hashlib.sha256(path.read_bytes()).hexdigest()
                    name = f"{directory}/{path.name}"
                    effective = ["-c", "SET ROLE parity_migrator"] if directory == "migrations" else []
                    target = historical if directory == "history-migrations" else main_db
                    sql(target, "-1", *effective, "-f", path, label=directory + "-" + path.stem)
                    ledger.append({"file": name, "sha256": digest, "database": "history" if target == historical else "transactional"})
            # The broker lab installs its schema from the DDL in SyntheticBroker::initialize.
            definition = (ROOT / "src/execution/synthetic.rs").read_text(encoding="utf-8")
            ddl = definition.split('"CREATE SCHEMA synthetic_broker;', 1)[1].split(';"', 1)[0]
            sql(broker, "-1", "-c", "CREATE SCHEMA synthetic_broker;" + ddl + ";", label="broker-bootstrap")
            result = {"migrations": ledger, "databases": {}}
            for label, db in [("transactional", main_db), ("history", historical), ("synthetic_broker", broker)]:
                result["databases"][label] = json.loads(sql(db, "-c", CATALOG, label=label))
            sql(main_db, "-c", IDENTITY_SAMPLE, label="identity-sample")
            plans = {}
            for name, query in PLAN_QUERIES.items():
                plans[name] = json.loads(sql(main_db, "-c", "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query,
                                             label="plan-" + name))
            sql(main_db, "-c", f"GRANT TEMPORARY ON DATABASE {main_db} TO parity_migrator", label="fixture-temp")
            for fixture in ("import_registry", "reference_registry", "execution_catalog", "execution_assets"):
                sql(main_db, "-c", "SET ROLE parity_migrator", "-f", f"tests/sql/{fixture}.sql", label=fixture)
            sql(main_db, "-c", ORDER_SAMPLE, label="execution-order-sample")
            plans["orders-installed"] = json.loads(sql(main_db, "-c", ORDER_PLAN, label="plan-orders-installed"))
            duplicate = sql(main_db, "-c", "SELECT to_regclass('execution.execution_orders_account') IS NOT NULL",
                            label="orders-index-candidate").strip()
            if duplicate == "t":
                plans["orders-without-duplicate"] = json.loads(sql(
                    main_db, "-c", "BEGIN; DROP INDEX execution.execution_orders_account;" + ORDER_PLAN + "; ROLLBACK",
                    label="plan-orders-without-duplicate",
                ))
            (out / "query-plans.json").write_text(json.dumps(plans, indent=2) + "\n", encoding="utf-8")
            grants = sql(main_db, "-c", """SELECT
                has_table_privilege('parity_identity','identity.refresh','DELETE'),
                has_table_privilege('parity_identity','identity.audit','UPDATE'),
                has_table_privilege('parity_identity_delivery','identity.email_outbox','DELETE'),
                has_table_privilege('parity_identity','identity.financial_principal','INSERT'),
                has_table_privilege('parity_identity','execution.orders','SELECT'),
                has_table_privilege('parity_portfolio','identity.session','SELECT'),
                has_function_privilege('parity_identity','identity.prune_ephemeral(integer)','EXECUTE')""",
                         label="scoped-grants").strip()
            if grants != "f|f|f|f|f|f|t":
                raise RuntimeError("unexpected effective role grant")
            result["scope_checks"] = {"identity_privileges": grants, "sample_users": 5000, "sample_sessions": 10000}
            (out / "inventory.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
            print("Recorded successful fresh DDL installation and complete catalog inventory", flush=True)
        finally:
            if started or (data / "postmaster.pid").exists():
                tool("pg_ctl", "-D", data, "-m", "fast", "-w", "-t", "60", "stop", label="stop")


if __name__ == "__main__":
    main()
