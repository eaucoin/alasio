/**
 * The database as alasio makes it, held to what it was when it was recorded
 * (./recorded/database-schema.json): every table's columns, constraints, indexes, triggers and
 * row-level policies, every function, and what each role may do with each, in every schema of
 * alasio's. An installation's database outlasts its releases, so a change here is a change to
 * every one there is. RECORD=1 records anew, for a change that is meant.
 */
import { test } from "node:test";

import { poolOf, pooledStore } from "./support/pools.ts";
import { heldTo } from "./support/recorded.ts";

/** PostgreSQL's own schemas, and the one every database is made with, which alasio makes nothing in. */
const OURS = "n.nspname !~ '^pg_' and n.nspname not in ('information_schema', 'public')";

/** What is asked of PostgreSQL's catalog, each as rows of what it is of and what it is, in order. */
const ASKED = {
  columns: `
    select format('%s.%s.%s', n.nspname, c.relname, a.attname) as of,
      concat_ws(' ', format_type(a.atttypid, a.atttypmod), case when a.attnotnull then 'not null' end,
        case when a.attidentity <> '' then 'identity ' || a.attidentity::text end,
        case when a.attgenerated <> '' then 'generated' end, 'default ' || pg_get_expr(d.adbin, d.adrelid)) as is
    from pg_attribute a join pg_class c on c.oid = a.attrelid join pg_namespace n on n.oid = c.relnamespace
      left join pg_attrdef d on d.adrelid = a.attrelid and d.adnum = a.attnum
    where c.relkind in ('r', 'p', 'v', 'm') and a.attnum > 0 and not a.attisdropped and ${OURS}
    order by n.nspname, c.relname, a.attnum`,
  constraints: `
    select format('%s.%s.%s', n.nspname, c.relname, o.conname) as of, pg_get_constraintdef(o.oid) as is
    from pg_constraint o join pg_class c on c.oid = o.conrelid join pg_namespace n on n.oid = c.relnamespace
    where ${OURS} order by 1`,
  indexes: `
    select format('%s.%s', n.nspname, i.relname) as of, pg_get_indexdef(i.oid) as is
    from pg_class i join pg_namespace n on n.oid = i.relnamespace where i.relkind = 'i' and ${OURS} order by 1`,
  triggers: `
    select format('%s.%s.%s', n.nspname, c.relname, t.tgname) as of, pg_get_triggerdef(t.oid) as is
    from pg_trigger t join pg_class c on c.oid = t.tgrelid join pg_namespace n on n.oid = c.relnamespace
    where not t.tgisinternal and ${OURS} order by 1`,
  functions: `
    select format('%s.%s(%s)', n.nspname, p.proname, pg_get_function_identity_arguments(p.oid)) as of, pg_get_functiondef(p.oid) as is
    from pg_proc p join pg_namespace n on n.oid = p.pronamespace where p.prokind = 'f' and ${OURS} order by 1`,
  policies: `
    select format('%s.%s.%s', n.nspname, c.relname, p.polname) as of,
      concat_ws(' ', p.polcmd::text, case when p.polpermissive then 'permissive' else 'restrictive' end,
        'to ' || (select string_agg(coalesce(r.rolname, 'public'), ', ' order by r.rolname) from unnest(p.polroles) each left join pg_roles r on r.oid = each),
        'using ' || pg_get_expr(p.polqual, p.polrelid), 'with check ' || pg_get_expr(p.polwithcheck, p.polrelid)) as is
    from pg_policy p join pg_class c on c.oid = p.polrelid join pg_namespace n on n.oid = c.relnamespace
    where ${OURS} order by 1`,
  secured: `
    select format('%s.%s', n.nspname, c.relname) as of, case when c.relforcerowsecurity then 'forced' else 'enabled' end as is
    from pg_class c join pg_namespace n on n.oid = c.relnamespace where c.relrowsecurity and ${OURS} order by 1`,
  granted: `
    select format('%s.%s to %s', n.nspname, c.relname, r.rolname) as of, string_agg(g.privilege_type, ', ' order by g.privilege_type) as is
    from pg_class c join pg_namespace n on n.oid = c.relnamespace, aclexplode(c.relacl) g join pg_roles r on r.oid = g.grantee
    where g.grantee <> c.relowner and ${OURS} group by 1 order by 1`,
  grantedColumns: `
    select format('%s.%s.%s to %s', n.nspname, c.relname, a.attname, r.rolname) as of, string_agg(g.privilege_type, ', ' order by g.privilege_type) as is
    from pg_attribute a join pg_class c on c.oid = a.attrelid join pg_namespace n on n.oid = c.relnamespace, aclexplode(a.attacl) g join pg_roles r on r.oid = g.grantee
    where ${OURS} group by 1 order by 1`,
  grantedSchemas: `
    select format('%s to %s', n.nspname, r.rolname) as of, string_agg(g.privilege_type, ', ' order by g.privilege_type) as is
    from pg_namespace n, aclexplode(n.nspacl) g join pg_roles r on r.oid = g.grantee
    where g.grantee <> n.nspowner and ${OURS} group by 1 order by 1`,
} as const;

test("the database is as recorded", async () => {
  const pool = poolOf(await pooledStore());
  const found: Record<string, Record<string, string>> = {};
  for (const [what, query] of Object.entries(ASKED)) {
    const { rows } = await pool.query<{ of: string; is: string }>(query);
    found[what] = Object.fromEntries(rows.map(({ of, is }) => [of, is]));
  }
  heldTo("database-schema", found);
});
