#!/usr/bin/env bash
# isolane isolation lab: PostgreSQL experiments.
# Targets a running isolane Postgres (e.g. `docker compose up -d postgres`, port 5432).
# Needs: psql, python3 with asyncpg psycopg2-binary pytest pytest-asyncio redis pyyaml.
# Usage: PGHOST=localhost PGPORT=5432 ISOLANE_REPO=/path/to/isolane ./pg_lab.sh
# WARNING: creates tenants `analytics`/`finance` and mutates grants/policies. Use a throwaway database.
set -uo pipefail
: "${ISOLANE_REPO:?set ISOLANE_REPO}"
export PGHOST="${PGHOST:-localhost}" PGPORT="${PGPORT:-5432}" PGDATABASE="${PGDATABASE:-mtpif}"
SUPER="${SUPER_USER:-mtpif}"; SUPERPW="${SUPER_PASSWORD:-mtpif_dev}"; TENANTPW="${TENANT_ROLE_PASSWORD:-change_me_dev}"
PYTHON="${PYTHON:-python3}"
sup(){ PGPASSWORD=$SUPERPW psql -U "$SUPER" -v ON_ERROR_STOP=0 -qAt "$@" 2>&1 | grep -v NOTICE; }
as(){ local u=$1; shift; PGPASSWORD=$TENANTPW psql -U "$u" -qAt "$@" 2>&1 | grep -v '^BEGIN\|^COMMIT\|^$'; }
FS="finance_active, finance_staging, finance_history, finance_snapshots, quarantine_finance"

echo "## setup"
sup -f "$ISOLANE_REPO/metadata/init.sql" >/dev/null; sup -f "$ISOLANE_REPO/metadata/rls.sql" >/dev/null
for ns in analytics finance; do
  (cd "$ISOLANE_REPO" && POSTGRES_HOST=$PGHOST POSTGRES_PORT=$PGPORT POSTGRES_USER=$SUPER POSTGRES_PASSWORD=$SUPERPW POSTGRES_DB=$PGDATABASE TENANT_ROLE_PASSWORD=$TENANTPW \
   $PYTHON -B -c "from provisioner.steps import pg_schema, pg_role; pg_schema.run('$ns',{}); pg_role.run('$ns',{})" >/dev/null)
done
sup -c "insert into tenants(namespace,team_name) values ('analytics','a'),('finance','f') on conflict do nothing;
insert into pipelines(tenant_id,pipeline_id,kafka_topic,natural_key,scd_type,config_yaml)
  select id, case namespace when 'analytics' then 'customers' else 'transactions' end,'t','id',1,'x' from tenants on conflict do nothing;
create table if not exists finance_active.payroll(who text, amount int);
insert into finance_active.payroll select 'cfo',900000 where not exists (select 1 from finance_active.payroll);
create table if not exists finance_staging.scratch(x int);
insert into finance_staging.scratch select 1 where not exists (select 1 from finance_staging.scratch);" >/dev/null

echo "## T1 superuser with analytics context sees (expect analytics,finance):"
sup -c "begin; select set_tenant_context('analytics'); select string_agg(t.namespace,',') from pipelines p join tenants t on t.id=p.tenant_id; commit;" | tail -1
echo "## roles (name|super|bypassrls):"; sup -c "select rolname||'|'||rolsuper||'|'||rolbypassrls from pg_roles where rolname in ('$SUPER','isolane_api','analytics_role','finance_role')"
echo "## T2 analytics_role -> finance_active (expect permission denied):"; as analytics_role -c "select * from finance_active.payroll" | head -1
echo "## T2b finance_role with the shared default password (expect cfo|900000):"; as finance_role -c "select * from finance_active.payroll"
echo "## T3 isolane_api picks its tenant, then another (expect customers / transactions):"
as isolane_api -c "begin; select set_tenant_context('analytics'); select string_agg(pipeline_id,',') from pipelines; select set_tenant_context('finance'); select string_agg(pipeline_id,',') from pipelines; commit;" | grep -v '^$'
echo "## T3b isolane_api, no context (expect 0):"; as isolane_api -c "select count(*) from pipelines"
echo "## RLS on tenant data tables (expect all false):"
sup -c "select n.nspname||'.'||c.relname||' rls='||c.relrowsecurity from pg_class c join pg_namespace n on n.oid=c.relnamespace where c.relkind='r' and n.nspname ~ '(analytics|finance)'"

run_suite(){ (cd "$ISOLANE_REPO" && POSTGRES_HOST=$PGHOST POSTGRES_PORT=$PGPORT POSTGRES_USER=$SUPER POSTGRES_PASSWORD=$SUPERPW POSTGRES_DB=$PGDATABASE \
  PYTHONDONTWRITEBYTECODE=1 $PYTHON -m pytest -p no:cacheprovider tests/isolation/test_no_cross_tenant_pg.py -q 2>&1 | grep -E "passed|failed|FAILED" | sed 's/.*:://'); }
reset(){ sup -f "$ISOLANE_REPO/metadata/rls.sql" >/dev/null
  sup -c "revoke all on all tables in schema $FS from analytics_role; revoke all on schema $FS from analytics_role; alter role analytics_role nobypassrls" >/dev/null; }
echo; echo "## MUTATIONS (each from a reset state). 'green' = suite did NOT notice the broken boundary."
reset; echo "baseline:"; run_suite
reset; echo "M1 policies USING(true):"; for t in pipelines pipeline_runs users refresh_tokens; do sup -c "alter policy ${t}_tenant_isolation on $t using (true)" >/dev/null; done; run_suite
  echo "   isolane_api in analytics context now sees:"; as isolane_api -c "begin; select set_tenant_context('analytics'); select string_agg(pipeline_id,',') from pipelines; commit;" | tail -1
reset; echo "M1b RLS disabled:"; for t in pipelines pipeline_runs users refresh_tokens; do sup -c "alter table $t disable row level security" >/dev/null; done; run_suite
reset; echo "M2 USAGE+SELECT finance_active:"; sup -c "grant usage on schema finance_active to analytics_role; grant select on all tables in schema finance_active to analytics_role" >/dev/null; run_suite
reset; echo "M3 USAGE+SELECT finance_staging only:"; sup -c "grant usage on schema finance_staging to analytics_role; grant select on all tables in schema finance_staging to analytics_role" >/dev/null; run_suite; echo "   leak:"; as analytics_role -c "select * from finance_staging.scratch" | head -1
reset; echo "M4 USAGE+SELECT quarantine_finance only:"; sup -c "grant usage on schema quarantine_finance to analytics_role; grant select on all tables in schema quarantine_finance to analytics_role" >/dev/null; run_suite
reset; echo "M5 analytics_role BYPASSRLS:"; sup -c "alter role analytics_role bypassrls" >/dev/null; run_suite
reset; echo "baseline after reset:"; run_suite
