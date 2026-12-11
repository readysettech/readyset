//! End-to-end tests for RLS-aware shallow caching on PostgreSQL.
//!
//! Validates the PostgREST-shaped scenario: a shallow cache over an
//! RLS-active table partitions per session security context, keyed on the
//! `SET ROLE` + `request.jwt.claims` the client establishes. A repeated read
//! on the same context hits the cache; a different `sub` claim is a distinct
//! partition that never serves the prior tenant's cached rows.
//!
//! These cover both the simple/text protocol (`simple_query` -- `SET ROLE` and
//! the namespaced `SET request.jwt.claims = ...` form, as a `psql` session
//! uses) and the extended protocol (`query`/`execute` with bound params --
//! parameterized `set_config`, as PostgREST uses) end to end. A parameterized
//! cache additionally proves the no-leak invariant under a primary-key probe: a
//! tenant looking up another tenant's row by id sees zero rows, never the
//! other's cached row.

use std::assert_matches;
use std::time::Duration;

use readyset_adapter::backend::UnsupportedSetMode;
use readyset_client_metrics::QueryDestination;
use readyset_client_test_helpers::TestShutdownSender;
use readyset_client_test_helpers::{
    Adapter, TestBuilder, derive_test_name,
    psql_helpers::{self, PostgreSQLAdapter},
};
use readyset_server::Handle;
use readyset_sql_parsing::ParsingPreset;
use readyset_tracing::init_test_logging;
use test_utils::{tags, upstream};
use tokio::test;
use tokio_postgres::{Client, SimpleQueryMessage};

/// The `owner_id` (column 1 of `SELECT *`) of every row in a simple-query
/// result, in result order.
fn owner_ids(rows: &[SimpleQueryMessage]) -> Vec<String> {
    rows.iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => Some(row.get(1).expect("owner_id column").to_string()),
            _ => None,
        })
        .collect()
}

/// The `owner_id` of every row in an extended-protocol (`query`) result.
fn owner_ids_ext(rows: &[tokio_postgres::Row]) -> Vec<String> {
    rows.iter()
        .map(|r| r.get::<_, String>("owner_id"))
        .collect()
}

/// Postgres wire protocol a step runs on. `Simple` is the text protocol
/// (`simple_query`, as psql sends); `Extended` is Parse/Bind/Execute
/// (`query`/`execute`, as most drivers and PostgREST send). The context-mutation
/// and read paths differ between the two, so each functional case is asserted on
/// both.
#[derive(Clone, Copy, Debug)]
enum Protocol {
    Simple,
    Extended,
}

/// Bring up an RLS-enabled Readyset adapter replicating `test_name` and connect
/// a client. Hold the returned `Handle` for the adapter's life and call
/// `shutdown_tx.shutdown()` when done.
async fn connect_rls(test_name: &str) -> (Client, Handle, TestShutdownSender<PostgreSQLAdapter>) {
    let (rs_opts, handle, shutdown_tx) = TestBuilder::default()
        .recreate_database(false)
        .replicate_db(test_name)
        .fallback(true)
        .rls(true)
        // Match the `--auto-cache` RLS deployment: Shallow cache mode, where
        // InRequestPath auto-migration creates RLS-aware shallow scoped caches.
        .cache_mode(readyset_client::CacheMode::Shallow)
        // Poll the catalog every second so policy-change invalidation is observed
        // within a test's timeout (default is 60s).
        .rls_poll_interval(Duration::from_secs(1))
        // Match the adapter binary's default: an unsupported SET proxies the
        // session upstream rather than erroring.
        .unsupported_set_mode(UnsupportedSetMode::Proxy)
        .parsing_preset(ParsingPreset::for_prod())
        .build::<PostgreSQLAdapter>()
        .await;
    let mut rs_cfg = rs_opts.clone();
    rs_cfg.dbname(test_name);
    (psql_helpers::connect(rs_cfg).await, handle, shutdown_tx)
}

/// Establish the `request.jwt.claims` `sub` on `proto`: a namespaced `SET` on
/// the simple protocol, a parameterized `set_config` on the extended protocol.
async fn set_sub_claim(client: &Client, proto: Protocol, sub: &str) {
    let claims = format!(r#"{{"sub":"{sub}"}}"#);
    match proto {
        Protocol::Simple => {
            client
                .simple_query(&format!("SET request.jwt.claims = '{claims}'"))
                .await
                .expect("set sub claim (simple)");
        }
        Protocol::Extended => {
            client
                .query(
                    "SELECT set_config('request.jwt.claims', $1, false)",
                    &[&claims],
                )
                .await
                .expect("set sub claim (extended)");
        }
    }
}

/// Establish the `request.jwt.claims` `sub` transaction-locally via
/// `set_config(..., true)` on `proto` (the `is_local = true` form).
async fn set_sub_claim_local(client: &Client, proto: Protocol, sub: &str) {
    let claims = format!(r#"{{"sub":"{sub}"}}"#);
    match proto {
        Protocol::Simple => {
            client
                .simple_query(&format!(
                    "SELECT set_config('request.jwt.claims', '{claims}', true)"
                ))
                .await
                .expect("set local claim (simple)");
        }
        Protocol::Extended => {
            client
                .query(
                    "SELECT set_config('request.jwt.claims', $1, true)",
                    &[&claims],
                )
                .await
                .expect("set local claim (extended)");
        }
    }
}

/// Run a context-mutation utility statement (`RESET`, `RESET ALL`, `DISCARD
/// ALL`, `SET SESSION AUTHORIZATION`, ...) on `proto`.
async fn run_stmt(client: &Client, proto: Protocol, sql: &str) {
    match proto {
        Protocol::Simple => {
            client
                .simple_query(sql)
                .await
                .unwrap_or_else(|e| panic!("`{sql}` (simple) failed: {e}"));
        }
        Protocol::Extended => {
            client
                .execute(sql, &[])
                .await
                .unwrap_or_else(|e| panic!("`{sql}` (extended) failed: {e}"));
        }
    }
}

/// Run `sql` on `proto` and check that upstream rejects it.
async fn run_failing_stmt(client: &Client, proto: Protocol, sql: &str) {
    let result = match proto {
        Protocol::Simple => client.simple_query(sql).await.map(drop),
        Protocol::Extended => client.execute(sql, &[]).await.map(drop),
    };
    result.expect_err(&format!("`{sql}` should fail"));
}

/// Like [`read_owner_ids`] but returns the upstream error instead of panicking,
/// for polling a cache into a ready/observed state.
async fn try_read_owner_ids(
    client: &Client,
    proto: Protocol,
    sql: &str,
) -> Result<Vec<String>, tokio_postgres::Error> {
    let mut ids = match proto {
        Protocol::Simple => owner_ids(&client.simple_query(sql).await?),
        Protocol::Extended => owner_ids_ext(&client.query(sql, &[]).await?),
    };
    ids.sort();
    Ok(ids)
}

/// Run `sql` (which must project an `owner_id` column at index 1) on `proto` and
/// return the `owner_id`s sorted, so multi-row results compare deterministically
/// without an ORDER BY in the cached query.
async fn read_owner_ids(client: &Client, proto: Protocol, sql: &str) -> Vec<String> {
    let mut ids = match proto {
        Protocol::Simple => owner_ids(&client.simple_query(sql).await.expect("read (simple)")),
        Protocol::Extended => {
            owner_ids_ext(&client.query(sql, &[]).await.expect("read (extended)"))
        }
    };
    ids.sort();
    ids
}

/// Read `SELECT * FROM api.todos` on `proto`, returning each row's `owner_id`.
async fn read_todos(client: &Client, proto: Protocol) -> Vec<String> {
    read_owner_ids(client, proto, "SELECT * FROM api.todos").await
}

/// Run a single-value count query (`SELECT count(*) ...`) on `proto`.
async fn read_count(client: &Client, proto: Protocol, sql: &str) -> i64 {
    match proto {
        Protocol::Simple => client
            .simple_query(sql)
            .await
            .expect("count (simple)")
            .iter()
            .find_map(|m| match m {
                SimpleQueryMessage::Row(r) => Some(r.get(0).expect("count value").parse().unwrap()),
                _ => None,
            })
            .expect("count row"),
        Protocol::Extended => client.query(sql, &[]).await.expect("count (extended)")[0].get(0),
    }
}

/// Set the full `request.jwt.claims` JSON on `proto` (session scope).
async fn set_claims(client: &Client, proto: Protocol, claims: &str) {
    match proto {
        Protocol::Simple => {
            client
                .simple_query(&format!("SET request.jwt.claims = '{claims}'"))
                .await
                .expect("set claims (simple)");
        }
        Protocol::Extended => {
            client
                .query(
                    "SELECT set_config('request.jwt.claims', $1, false)",
                    &[&claims],
                )
                .await
                .expect("set claims (extended)");
        }
    }
}

/// Read a single todo by primary key on `proto`, returning matching `owner_id`s
/// (empty when the row is invisible to the session's security context).
async fn read_todo_by_id(client: &Client, proto: Protocol, id: i32) -> Vec<String> {
    match proto {
        Protocol::Simple => owner_ids(
            &client
                .simple_query(&format!("SELECT * FROM api.todos WHERE id = {id}"))
                .await
                .expect("read todo by id (simple)"),
        ),
        Protocol::Extended => owner_ids_ext(
            &client
                .query("SELECT * FROM api.todos WHERE id = $1", &[&id])
                .await
                .expect("read todo by id (extended)"),
        ),
    }
}

/// Assert the routing of the most recently executed query. Compares only the
/// destination's variant, ignoring any cache name it carries.
async fn assert_dest(client: &Client, expected: QueryDestination, ctx: &str) {
    let actual = psql_helpers::last_query_info(client).await.destination;
    assert_eq!(
        std::mem::discriminant(&actual),
        std::mem::discriminant(&expected),
        "{ctx}: expected {expected:?}, got {actual:?}",
    );
}

/// Prove Readyset serves the cached result of `sql` for the current security
/// context: a first read fills the partition (or it is already resident), and the
/// second read must return `expected` *from the shallow cache* -- not an upstream
/// passthrough. This is the assertion that matters for a cache e2e test; checking
/// rows from a single (upstream-served) read only proves upstream is correct. Not
/// for empty results on the extended protocol, where an empty result is not
/// served from cache.
async fn assert_owner_ids_cached(
    client: &Client,
    proto: Protocol,
    sql: &str,
    expected: &[&str],
    ctx: &str,
) {
    read_owner_ids(client, proto, sql).await;
    let rows = read_owner_ids(client, proto, sql).await;
    let got: Vec<&str> = rows.iter().map(String::as_str).collect();
    assert_eq!(got, expected, "{ctx}: cached rows");
    assert_dest(client, QueryDestination::ReadysetShallow(None), ctx).await;
}

/// Like [`assert_owner_ids_cached`] for the default `SELECT * FROM api.todos`.
async fn assert_served_from_cache(client: &Client, proto: Protocol, expected: &[&str], ctx: &str) {
    assert_owner_ids_cached(client, proto, "SELECT * FROM api.todos", expected, ctx).await;
}

/// Prove the cached count of `sql` is served from the shallow cache.
async fn assert_count_cached(
    client: &Client,
    proto: Protocol,
    sql: &str,
    expected: i64,
    ctx: &str,
) {
    read_count(client, proto, sql).await;
    let n = read_count(client, proto, sql).await;
    assert_eq!(n, expected, "{ctx}: cached count");
    assert_dest(client, QueryDestination::ReadysetShallow(None), ctx).await;
}

/// Prove the session fails closed: two identical reads both route `Upstream`. A
/// single `Upstream` read could be a first-time cache miss; a trusted session
/// would serve the second from cache, so a *second* `Upstream` confirms the
/// session is genuinely off-cache (e.g. marked untrusted).
async fn assert_fails_closed(client: &Client, proto: Protocol, ctx: &str) {
    read_todos(client, proto).await;
    assert_dest(
        client,
        QueryDestination::Upstream,
        &format!("{ctx} (first read)"),
    )
    .await;
    read_todos(client, proto).await;
    assert_dest(
        client,
        QueryDestination::Upstream,
        &format!("{ctx} (repeat still upstream, not a miss)"),
    )
    .await;
}

/// Create the RLS-active `api.todos` table (PostgREST-style shape, scoped to
/// the `sub` JWT claim) on the upstream and seed alice/bob rows. `authenticated`
/// does not bypass RLS, so the adapter keys the cache by the resolved claim.
async fn setup_todos_upstream(test_name: &str) {
    let mut cfg = psql_helpers::upstream_config();
    cfg.dbname(test_name);
    let upstream = psql_helpers::connect(cfg).await;
    for stmt in [
        "CREATE SCHEMA api",
        // Roles are cluster-wide and may already exist (e.g. a PostgREST-style
        // upstream), so create each only when absent. `service_role` carries
        // BYPASSRLS (the trusted service identity); `anon` is the unauthenticated
        // role; `authenticated` is the ordinary non-bypass app role.
        "DO $$ BEGIN \
           IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'authenticated') THEN \
             CREATE ROLE authenticated NOLOGIN; \
           END IF; \
           IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'anon') THEN \
             CREATE ROLE anon NOLOGIN; \
           END IF; \
           IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'service_role') THEN \
             CREATE ROLE service_role NOLOGIN; \
           END IF; \
         END $$",
        // Ensure the attribute even if the role pre-existed from a prior run.
        "ALTER ROLE service_role WITH BYPASSRLS NOLOGIN",
        "CREATE TABLE api.todos (id int PRIMARY KEY, owner_id text, title text, done boolean)",
        "ALTER TABLE api.todos ENABLE ROW LEVEL SECURITY",
        "GRANT USAGE ON SCHEMA api TO PUBLIC",
        "GRANT SELECT ON api.todos TO PUBLIC",
        // Policy applies to every non-bypass role (public), keyed on the `sub`
        // claim: an unset claim resolves to NULL and scopes the read to no rows.
        "CREATE POLICY owner ON api.todos FOR SELECT TO public \
         USING (owner_id = ((current_setting('request.jwt.claims'::text, true))::json ->> 'sub'::text))",
        "INSERT INTO api.todos VALUES \
         (1, 'alice', 'alice buys milk', false), \
         (2, 'alice', 'alice walks dog', false), \
         (3, 'bob', 'bob writes report', false)",
        // Plain (non-RLS) lookup table, one row per owner, for the RLS-JOIN-plain
        // case (Q3): the join is filtered by api.todos' policy.
        "CREATE TABLE api.projects (owner_id text PRIMARY KEY, plan text)",
        "GRANT SELECT ON api.projects TO PUBLIC",
        "INSERT INTO api.projects VALUES ('alice', 'pro'), ('bob', 'free')",
        // Second RLS table keyed on a DIFFERENT claim (`tenant`), for the
        // two-RLS-table join (Q4): the join's partition is keyed by the union of
        // both tables' GUCs (`sub` and `tenant`).
        "CREATE TABLE api.orders (id int PRIMARY KEY, tenant text, amount int)",
        "ALTER TABLE api.orders ENABLE ROW LEVEL SECURITY",
        "GRANT SELECT ON api.orders TO PUBLIC",
        "CREATE POLICY tenant_isolation ON api.orders FOR SELECT TO public \
         USING (tenant = ((current_setting('request.jwt.claims'::text, true))::json ->> 'tenant'::text))",
        "INSERT INTO api.orders VALUES \
         (1, 'acme', 100), (2, 'acme', 200), (3, 'globex', 300)",
        // A table that starts WITHOUT RLS, for the enable-RLS-later case: a cache
        // over it is Plain until RLS is turned on at runtime.
        "CREATE TABLE api.docs (id int PRIMARY KEY, owner_id text, body text)",
        "GRANT SELECT ON api.docs TO PUBLIC",
        "INSERT INTO api.docs VALUES (1, 'alice', 'a doc'), (2, 'bob', 'b doc')",
        // Search-path decoy: a same-named `documents` in two schemas. The RLS-
        // active `private.documents` is what a `search_path = private, public`
        // session reads; the non-RLS `public.documents` is the decoy that a
        // public-defaulting analyzer would mis-resolve to (building a leaking
        // Plain cache).
        "CREATE TABLE public.documents (id int PRIMARY KEY, owner_id text, body text)",
        "GRANT SELECT ON public.documents TO PUBLIC",
        "INSERT INTO public.documents VALUES (1, 'decoy', 'public decoy')",
        "CREATE SCHEMA private",
        "GRANT USAGE ON SCHEMA private TO PUBLIC",
        "CREATE TABLE private.documents (id int PRIMARY KEY, owner_id text, body text)",
        "ALTER TABLE private.documents ENABLE ROW LEVEL SECURITY",
        "GRANT SELECT ON private.documents TO PUBLIC",
        "CREATE POLICY doc_owner ON private.documents FOR SELECT TO public \
         USING (owner_id = ((current_setting('request.jwt.claims'::text, true))::json ->> 'sub'::text))",
        "INSERT INTO private.documents VALUES \
         (1, 'bob', 'bob private'), \
         (2, 'alice', 'alice private one'), \
         (3, 'alice', 'alice private two')",
    ] {
        upstream
            .simple_query(stmt)
            .await
            .unwrap_or_else(|e| panic!("upstream setup `{stmt}` failed: {e}"));
    }
}

/// A shallow cache over an RLS-active table partitions by the session's
/// security context: the same `sub` claim hits the cache, a different `sub`
/// is an isolated partition, and returning to the first claim still serves
/// only that tenant's rows.
#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_partitions_by_session() {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;

    // Bootstrap RLS from the upstream catalog and use the prod parser preset
    // (the only one that parses `SET ROLE` and namespaced `SET`, matching the
    // adapter binary).
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    // Establish the bob security context (simple protocol, as psql does).
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    rs.simple_query("SET request.jwt.claims = '{\"sub\":\"bob\"}'")
        .await
        .expect("set bob claims");

    // First read: creates the scoped shallow cache and fills bob's partition
    // from upstream, where RLS scopes the result to bob. The 5-minute TTL keeps
    // the filled partition resident for the whole test, so the later
    // "served from cache" assertions can't flake on eviction.
    let rows = rs
        .simple_query(
            "SELECT /*rs+ CREATE SHALLOW CACHE POLICY TTL 300 SECONDS */ * FROM api.todos",
        )
        .await
        .expect("bob first read");
    assert_eq!(owner_ids(&rows), vec!["bob"], "upstream RLS scopes to bob");
    assert_matches!(
        psql_helpers::last_query_info(&rs).await.destination,
        QueryDestination::ReadysetThenUpstream(_),
    );

    // Second read on the same context: served from the shallow cache.
    let rows = rs
        .simple_query("SELECT * FROM api.todos")
        .await
        .expect("bob second read");
    assert_eq!(owner_ids(&rows), vec!["bob"]);
    assert_matches!(
        psql_helpers::last_query_info(&rs).await.destination,
        QueryDestination::ReadysetShallow(_),
        "repeated read in the same context must hit the shallow cache"
    );

    // Switch to the alice context: a distinct partition. The first read must
    // miss -- it must NOT serve bob's cached row -- and fill alice's rows.
    rs.simple_query("SET request.jwt.claims = '{\"sub\":\"alice\"}'")
        .await
        .expect("set alice claims");
    let rows = rs
        .simple_query("SELECT * FROM api.todos")
        .await
        .expect("alice first read");
    assert_eq!(
        owner_ids(&rows),
        vec!["alice", "alice"],
        "alice sees her own rows, not bob's cached row",
    );
    assert_matches!(
        psql_helpers::last_query_info(&rs).await.destination,
        QueryDestination::ReadysetThenUpstream(_),
        "a new security context is a distinct partition (cache miss)",
    );

    // Repeat as alice: served from alice's partition.
    let rows = rs
        .simple_query("SELECT * FROM api.todos")
        .await
        .expect("alice second read");
    assert_eq!(owner_ids(&rows), vec!["alice", "alice"]);
    assert_matches!(
        psql_helpers::last_query_info(&rs).await.destination,
        QueryDestination::ReadysetShallow(_),
    );

    // Back to bob: bob's partition is intact and still hits, uncontaminated by
    // alice's fill.
    rs.simple_query("SET request.jwt.claims = '{\"sub\":\"bob\"}'")
        .await
        .expect("reset bob claims");
    let rows = rs
        .simple_query("SELECT * FROM api.todos")
        .await
        .expect("bob third read");
    assert_eq!(owner_ids(&rows), vec!["bob"]);
    assert_matches!(
        psql_helpers::last_query_info(&rs).await.destination,
        QueryDestination::ReadysetShallow(_),
    );

    shutdown_tx.shutdown().await;
}

/// The production PostgREST path: the security context is established with a
/// parameterized `set_config('request.jwt.claims', $1, ...)` over the extended
/// protocol (Parse/Bind/Execute), not a simple-protocol `SET`. The scoped
/// shallow cache must partition and hit the same way, and a different bound
/// claim must be an isolated partition.
#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_extended_protocol_set_config() {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    // The 5-minute TTL keeps each filled partition resident for the test, so the
    // "served from cache" assertions can't flake on eviction.
    rs.simple_query("CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos")
        .await
        .expect("create cache");

    // Establish the role via simple protocol, then the JWT claim via the
    // extended protocol -- a parameterized `set_config` Parse/Bind/Execute,
    // the form PostgREST emits. The latter is the path under test.
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    rs.query(
        "SELECT set_config('request.jwt.claims', $1, false)",
        &[&r#"{"sub":"bob"}"#],
    )
    .await
    .expect("set bob claims");

    // First read (extended): fills bob's partition from upstream.
    let rows = rs
        .query("SELECT * FROM api.todos", &[])
        .await
        .expect("bob first read");
    assert_eq!(owner_ids_ext(&rows), vec!["bob"]);
    assert_matches!(
        psql_helpers::last_query_info(&rs).await.destination,
        QueryDestination::ReadysetThenUpstream(_),
    );

    // Second read on the same context: served from the shallow cache.
    let rows = rs
        .query("SELECT * FROM api.todos", &[])
        .await
        .expect("bob second read");
    assert_eq!(owner_ids_ext(&rows), vec!["bob"]);
    assert_matches!(
        psql_helpers::last_query_info(&rs).await.destination,
        QueryDestination::ReadysetShallow(_),
        "repeated read with the bound claim must hit the shallow cache"
    );

    // Rebind a different claim: a distinct partition (miss, alice's rows).
    rs.query(
        "SELECT set_config('request.jwt.claims', $1, false)",
        &[&r#"{"sub":"alice"}"#],
    )
    .await
    .expect("set alice claims");
    let rows = rs
        .query("SELECT * FROM api.todos", &[])
        .await
        .expect("alice first read");
    assert_eq!(
        owner_ids_ext(&rows),
        vec!["alice", "alice"],
        "rebinding the claim must isolate alice from bob's cached partition",
    );
    assert_matches!(
        psql_helpers::last_query_info(&rs).await.destination,
        QueryDestination::ReadysetThenUpstream(_),
    );

    // Repeat as alice: served from alice's partition (cached retrieval).
    let rows = rs
        .query("SELECT * FROM api.todos", &[])
        .await
        .expect("alice second read");
    assert_eq!(owner_ids_ext(&rows), vec!["alice", "alice"]);
    assert_matches!(
        psql_helpers::last_query_info(&rs).await.destination,
        QueryDestination::ReadysetShallow(_),
        "repeated read in alice's context must hit the shallow cache"
    );

    // Back to bob: bob's partition is intact and still served from cache,
    // uncontaminated by alice's fill.
    rs.query(
        "SELECT set_config('request.jwt.claims', $1, false)",
        &[&r#"{"sub":"bob"}"#],
    )
    .await
    .expect("reset bob claims");
    let rows = rs
        .query("SELECT * FROM api.todos", &[])
        .await
        .expect("bob third read");
    assert_eq!(owner_ids_ext(&rows), vec!["bob"]);
    assert_matches!(
        psql_helpers::last_query_info(&rs).await.destination,
        QueryDestination::ReadysetShallow(_),
        "bob's partition is intact and served from cache"
    );

    shutdown_tx.shutdown().await;
}

/// A parameterized shallow cache partitions on the bound parameter *and* the
/// security context: a tenant probing another tenant's primary key sees zero
/// rows (never the other's cached row), and the same key under each tenant's own
/// context returns that tenant's row from that tenant's partition. The no-leak
/// invariant is the point; it holds on both protocols (Q2).
async fn run_cross_tenant_pk(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    rs.simple_query(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos WHERE id = $1",
    )
    .await
    .expect("create parameterized cache");

    // id 3 is bob's row; ids 1 and 2 are alice's.
    set_sub_claim(&rs, proto, "bob").await;
    assert_eq!(
        read_todo_by_id(&rs, proto, 3).await,
        vec!["bob"],
        "bob sees his own row by id",
    );
    assert_dest(
        &rs,
        QueryDestination::ReadysetThenUpstream(None),
        "bob id=3 fills",
    )
    .await;
    assert_eq!(read_todo_by_id(&rs, proto, 3).await, vec!["bob"]);
    assert_dest(
        &rs,
        QueryDestination::ReadysetShallow(None),
        "bob id=3 hits",
    )
    .await;

    // Cross-tenant probe: bob asks for alice's row by primary key -> zero rows.
    // The no-leak invariant: bob's partition never serves alice's row.
    let empty: Vec<String> = vec![];
    assert_eq!(
        read_todo_by_id(&rs, proto, 1).await,
        empty,
        "bob cannot see alice's row by id",
    );
    assert_dest(
        &rs,
        QueryDestination::ReadysetThenUpstream(None),
        "bob id=1 fills empty",
    )
    .await;

    // The same key under alice's context returns alice's row from alice's
    // partition, not bob's cached empty result -- and repeats hit her partition.
    set_sub_claim(&rs, proto, "alice").await;
    assert_eq!(
        read_todo_by_id(&rs, proto, 1).await,
        vec!["alice"],
        "alice sees her own row by id, not bob's cached empty result",
    );
    assert_dest(
        &rs,
        QueryDestination::ReadysetThenUpstream(None),
        "alice id=1 fills",
    )
    .await;
    assert_eq!(read_todo_by_id(&rs, proto, 1).await, vec!["alice"]);
    assert_dest(
        &rs,
        QueryDestination::ReadysetShallow(None),
        "alice id=1 hits",
    )
    .await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_cross_tenant_pk_simple() {
    run_cross_tenant_pk(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_cross_tenant_pk_extended() {
    run_cross_tenant_pk(Protocol::Extended).await;
}

/// A `BYPASSRLS` role (`service_role`) is not subject to policy: it sees every
/// row regardless of claims, and the result is cacheable and served from the
/// shared bypass partition on repeat (F12).
async fn run_bypass_role(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET ROLE service_role")
        .await
        .expect("set role");
    rs.simple_query("CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos")
        .await
        .expect("create cache");

    let all = vec!["alice", "alice", "bob"];
    assert_eq!(
        read_todos(&rs, proto).await,
        all,
        "bypass role sees all rows"
    );
    assert_dest(
        &rs,
        QueryDestination::ReadysetThenUpstream(None),
        "bypass fills",
    )
    .await;
    assert_eq!(read_todos(&rs, proto).await, all);
    assert_dest(&rs, QueryDestination::ReadysetShallow(None), "bypass hits").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_bypass_role_simple() {
    run_bypass_role(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_bypass_role_extended() {
    run_bypass_role(Protocol::Extended).await;
}

/// The unauthenticated `anon` role has no claim, so the policy resolves the
/// `sub` to NULL and scopes the read to zero rows -- a distinct partition that
/// never serves an authenticated tenant's rows (F15).
async fn run_anon_no_claims(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos")
        .await
        .expect("create cache");

    // anon: no claim -> NULL sub -> no rows.
    rs.simple_query("SET ROLE anon").await.expect("set anon");
    let empty: Vec<String> = vec![];
    assert_eq!(read_todos(&rs, proto).await, empty, "anon sees no rows");
    assert_dest(
        &rs,
        QueryDestination::ReadysetThenUpstream(None),
        "anon fills empty",
    )
    .await;

    // An authenticated tenant is a distinct partition and sees its own rows,
    // never served anon's (or anyone else's) result.
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set authenticated");
    set_sub_claim(&rs, proto, "bob").await;
    assert_eq!(
        read_todos(&rs, proto).await,
        vec!["bob"],
        "authenticated bob is isolated from anon",
    );
    assert_dest(
        &rs,
        QueryDestination::ReadysetThenUpstream(None),
        "bob fills",
    )
    .await;
    assert_eq!(read_todos(&rs, proto).await, vec!["bob"]);
    assert_dest(&rs, QueryDestination::ReadysetShallow(None), "bob hits").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_anon_no_claims_simple() {
    run_anon_no_claims(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_anon_no_claims_extended() {
    run_anon_no_claims(Protocol::Extended).await;
}

/// `set_config(..., false)` on the simple/text protocol mirrors the claim into
/// the session just like the namespaced `SET` form, so the scoped cache
/// partitions and hits (F4 / RLS-28).
#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_config_simple() {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    rs.simple_query("CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos")
        .await
        .expect("create cache");
    // set_config issued over the simple protocol (not the extended `query`).
    rs.simple_query("SELECT set_config('request.jwt.claims', '{\"sub\":\"bob\"}', false)")
        .await
        .expect("set_config (simple)");

    assert_eq!(read_todos(&rs, Protocol::Simple).await, vec!["bob"]);
    assert_dest(
        &rs,
        QueryDestination::ReadysetThenUpstream(None),
        "set_config simple fills",
    )
    .await;
    assert_eq!(read_todos(&rs, Protocol::Simple).await, vec!["bob"]);
    assert_dest(
        &rs,
        QueryDestination::ReadysetShallow(None),
        "set_config simple hits",
    )
    .await;

    shutdown_tx.shutdown().await;
}

/// A namespaced `SET request.jwt.claims = '...'` issued over the extended
/// protocol (Parse/Bind/Execute) mirrors the claim, so the scoped cache
/// partitions and hits (F3, the extended counterpart of the simple `SET`).
#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_namespaced_extended() {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    rs.simple_query("CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos")
        .await
        .expect("create cache");
    // Namespaced SET over the extended protocol.
    rs.execute("SET request.jwt.claims = '{\"sub\":\"bob\"}'", &[])
        .await
        .expect("SET namespaced (extended)");

    assert_eq!(read_todos(&rs, Protocol::Extended).await, vec!["bob"]);
    assert_dest(
        &rs,
        QueryDestination::ReadysetThenUpstream(None),
        "extended SET fills",
    )
    .await;
    assert_eq!(read_todos(&rs, Protocol::Extended).await, vec!["bob"]);
    assert_dest(
        &rs,
        QueryDestination::ReadysetShallow(None),
        "extended SET hits",
    )
    .await;

    shutdown_tx.shutdown().await;
}

/// `RESET ALL` keeps the role. The partition for the login role with alice's claims is filled
/// first, so a read keyed to it returns every row.
async fn run_reset_all_keeps_role(proto: Protocol) {
    init_test_logging();
    let (rs, _handle, shutdown_tx) = connect_as_bob_after_alice(proto).await;

    run_stmt(&rs, proto, "RESET ROLE").await;
    set_sub_claim(&rs, proto, "alice").await;
    assert_served_from_cache(&rs, proto, &["alice", "alice", "bob"], "login partition").await;
    run_stmt(&rs, proto, "SET ROLE authenticated").await;

    run_stmt(&rs, proto, "RESET ALL").await;
    set_sub_claim(&rs, proto, "alice").await;
    assert_served_from_cache(&rs, proto, &["alice", "alice"], "alice after RESET ALL").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_reset_all_keeps_role_simple() {
    run_reset_all_keeps_role(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_reset_all_keeps_role_extended() {
    run_reset_all_keeps_role(Protocol::Extended).await;
}

/// `RESET ROLE` reverts the effective role to the superuser login (leaving GUCs
/// intact), which bypasses RLS: the read re-bases to the bypass partition rather
/// than the prior role's scoped result (F2).
async fn run_reset_role(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    rs.simple_query("CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos")
        .await
        .expect("create cache");
    set_sub_claim(&rs, proto, "bob").await;
    assert_served_from_cache(&rs, proto, &["bob"], "bob scoped before RESET ROLE").await;

    run_stmt(&rs, proto, "RESET ROLE").await;
    assert_served_from_cache(
        &rs,
        proto,
        &["alice", "alice", "bob"],
        "RESET ROLE re-bases to the bypass login partition",
    )
    .await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_reset_role_simple() {
    run_reset_role(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_reset_role_extended() {
    run_reset_role(Protocol::Extended).await;
}

/// `DISCARD ALL` performs a full session reset (role + GUCs + trust state), as on
/// connection return-to-pool: the role reverts to the superuser login (bypass)
/// and the read re-bases to the bypass partition (F9).
async fn run_discard_all(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    rs.simple_query("CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos")
        .await
        .expect("create cache");
    set_sub_claim(&rs, proto, "bob").await;
    assert_served_from_cache(&rs, proto, &["bob"], "bob scoped before DISCARD ALL").await;

    run_stmt(&rs, proto, "DISCARD ALL").await;
    assert_served_from_cache(
        &rs,
        proto,
        &["alice", "alice", "bob"],
        "DISCARD ALL re-bases to the bypass login partition",
    )
    .await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_discard_all_simple() {
    run_discard_all(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_discard_all_extended() {
    run_discard_all(Protocol::Extended).await;
}

/// A `DISCARD ALL` that upstream rejects inside a transaction leaves the session's role and
/// settings in place. The login partition is filled first, so a read keyed to it returns alice's
/// rows.
async fn run_discard_all_in_transaction(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos")
        .await
        .expect("create cache");
    assert_served_from_cache(&rs, proto, &["alice", "alice", "bob"], "login partition").await;
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;
    assert_served_from_cache(&rs, proto, &["bob"], "bob scoped before DISCARD ALL").await;

    run_stmt(&rs, proto, "BEGIN").await;
    run_failing_stmt(&rs, proto, "DISCARD ALL").await;
    run_stmt(&rs, proto, "ROLLBACK").await;
    assert_served_from_cache(
        &rs,
        proto,
        &["bob"],
        "bob scoped after rejected DISCARD ALL",
    )
    .await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_discard_all_in_transaction_simple() {
    run_discard_all_in_transaction(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_discard_all_in_transaction_extended() {
    run_discard_all_in_transaction(Protocol::Extended).await;
}

/// Bring up an adapter with alice's and then bob's partitions filled on `proto`, leaving the
/// session scoped to bob. A read on `proto` keyed to alice's partition returns her rows from the
/// cache.
async fn connect_as_bob_after_alice(
    proto: Protocol,
) -> (Client, Handle, TestShutdownSender<PostgreSQLAdapter>) {
    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    rs.simple_query(
        "CREATE SHALLOW CACHE WITH (POLICY TTL 300 SECONDS, UNTIL WRITE) \
         FROM SELECT * FROM api.todos",
    )
    .await
    .expect("create cache");
    set_sub_claim(&rs, proto, "alice").await;
    assert_served_from_cache(&rs, proto, &["alice", "alice"], "alice scoped").await;
    set_sub_claim(&rs, proto, "bob").await;
    assert_served_from_cache(&rs, proto, &["bob"], "bob scoped").await;
    (rs, handle, shutdown_tx)
}

/// A `set_config` batch that upstream rejects leaves the session's claims in place, and one it
/// accepts changes them.
#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_rejected_set_config() {
    init_test_logging();
    let (rs, _handle, shutdown_tx) = connect_as_bob_after_alice(Protocol::Simple).await;

    rs.simple_query(
        r#"SELECT set_config('request.jwt.claims', '{"sub":"alice"}', false),
                  set_config('statement_timeout', 'not a duration', false)"#,
    )
    .await
    .expect_err("upstream rejects an invalid statement_timeout");
    assert_served_from_cache(
        &rs,
        Protocol::Simple,
        &["bob"],
        "bob scoped after rejected batch",
    )
    .await;
    rs.simple_query(r#"SELECT set_config('request.jwt.claims', '{"sub":"alice"}', false)"#)
        .await
        .expect("set_config batch");
    assert_served_from_cache(
        &rs,
        Protocol::Simple,
        &["alice", "alice"],
        "alice after batch",
    )
    .await;

    shutdown_tx.shutdown().await;
}

/// A session-scope claims change made inside a transaction applies after COMMIT.
async fn run_set_in_committed_transaction(proto: Protocol) {
    init_test_logging();
    let (rs, _handle, shutdown_tx) = connect_as_bob_after_alice(proto).await;

    run_stmt(&rs, proto, "BEGIN").await;
    set_sub_claim(&rs, proto, "alice").await;
    run_stmt(&rs, proto, "COMMIT").await;
    assert_served_from_cache(&rs, proto, &["alice", "alice"], "alice after COMMIT").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_in_committed_transaction_simple() {
    run_set_in_committed_transaction(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_in_committed_transaction_extended() {
    run_set_in_committed_transaction(Protocol::Extended).await;
}

/// A session-scope claims change made inside a transaction reverts at ROLLBACK.
async fn run_set_in_rolled_back_transaction(proto: Protocol) {
    init_test_logging();
    let (rs, _handle, shutdown_tx) = connect_as_bob_after_alice(proto).await;

    run_stmt(&rs, proto, "BEGIN").await;
    set_sub_claim(&rs, proto, "alice").await;
    run_stmt(&rs, proto, "ROLLBACK").await;
    assert_served_from_cache(&rs, proto, &["bob"], "bob after ROLLBACK").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_in_rolled_back_transaction_simple() {
    run_set_in_rolled_back_transaction(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_in_rolled_back_transaction_extended() {
    run_set_in_rolled_back_transaction(Protocol::Extended).await;
}

/// A `SET LOCAL` after a session-scope `SET` of the same setting lasts until the transaction ends.
/// After `end`, the claims are those for `expected`.
async fn run_set_then_set_local(proto: Protocol, end: &str, expected: &[&str]) {
    init_test_logging();
    let (rs, _handle, shutdown_tx) = connect_as_bob_after_alice(proto).await;

    run_stmt(&rs, proto, "BEGIN").await;
    set_sub_claim(&rs, proto, "alice").await;
    run_stmt(
        &rs,
        proto,
        r#"SET LOCAL request.jwt.claims = '{"sub":"carol"}'"#,
    )
    .await;
    run_stmt(&rs, proto, end).await;
    assert_served_from_cache(&rs, proto, expected, &format!("claims after {end}")).await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_then_set_local_commit_simple() {
    run_set_then_set_local(Protocol::Simple, "COMMIT", &["alice", "alice"]).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_then_set_local_commit_extended() {
    run_set_then_set_local(Protocol::Extended, "COMMIT", &["alice", "alice"]).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_then_set_local_rollback_simple() {
    run_set_then_set_local(Protocol::Simple, "ROLLBACK", &["bob"]).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_then_set_local_rollback_extended() {
    run_set_then_set_local(Protocol::Extended, "ROLLBACK", &["bob"]).await;
}

/// A claims change made after a savepoint reverts at ROLLBACK TO SAVEPOINT, and stays reverted
/// after COMMIT.
async fn run_set_after_savepoint_rolled_back(proto: Protocol) {
    init_test_logging();
    let (rs, _handle, shutdown_tx) = connect_as_bob_after_alice(proto).await;

    run_stmt(&rs, proto, "BEGIN").await;
    run_stmt(&rs, proto, "SAVEPOINT s").await;
    set_sub_claim(&rs, proto, "alice").await;
    run_stmt(&rs, proto, "ROLLBACK TO SAVEPOINT s").await;
    assert_served_from_cache(&rs, proto, &["bob"], "bob after ROLLBACK TO SAVEPOINT").await;
    run_stmt(&rs, proto, "COMMIT").await;
    assert_served_from_cache(&rs, proto, &["bob"], "bob after COMMIT").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_after_savepoint_rolled_back_simple() {
    run_set_after_savepoint_rolled_back(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_after_savepoint_rolled_back_extended() {
    run_set_after_savepoint_rolled_back(Protocol::Extended).await;
}

/// After a ROLLBACK TO SAVEPOINT that upstream rejects, the ROLLBACK that follows reverts the
/// claims change.
async fn run_failed_rollback_to_savepoint(proto: Protocol) {
    init_test_logging();
    let (rs, _handle, shutdown_tx) = connect_as_bob_after_alice(proto).await;

    run_stmt(&rs, proto, "BEGIN").await;
    set_sub_claim(&rs, proto, "alice").await;
    run_failing_stmt(&rs, proto, "ROLLBACK TO SAVEPOINT missing").await;
    run_stmt(&rs, proto, "ROLLBACK").await;
    assert_served_from_cache(&rs, proto, &["bob"], "bob after ROLLBACK").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_failed_rollback_to_savepoint_simple() {
    run_failed_rollback_to_savepoint(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_failed_rollback_to_savepoint_extended() {
    run_failed_rollback_to_savepoint(Protocol::Extended).await;
}

/// Run `stmts`, which roll back to a savepoint, in a transaction, and check that a read returns
/// `in_transaction` before COMMIT and bob's rows after it. The bypass partition is filled first, so
/// a read keyed to it returns alice's and bob's rows.
async fn run_rollback_to_savepoint(proto: Protocol, stmts: &[&str], in_transaction: &[&str]) {
    init_test_logging();
    let (rs, _handle, shutdown_tx) = connect_as_bob_after_alice(proto).await;

    run_stmt(&rs, proto, "SET ROLE service_role").await;
    assert_served_from_cache(&rs, proto, &["alice", "alice", "bob"], "bypass partition").await;
    run_stmt(&rs, proto, "SET ROLE authenticated").await;

    run_stmt(&rs, proto, "BEGIN").await;
    for stmt in stmts {
        run_stmt(&rs, proto, stmt).await;
    }
    let ctx = stmts.join("; ");
    assert_served_from_cache(&rs, proto, in_transaction, &ctx).await;
    run_stmt(&rs, proto, "COMMIT").await;
    assert_served_from_cache(&rs, proto, &["bob"], &format!("{ctx}; COMMIT")).await;

    shutdown_tx.shutdown().await;
}

/// A `SET ROLE` after a savepoint reverts at ROLLBACK TO SAVEPOINT to the `SET LOCAL ROLE` made
/// before the savepoint, which reverts at COMMIT.
const SET_ROLE_OVER_SET_LOCAL_ROLE: &[&str] = &[
    "SET LOCAL ROLE service_role",
    "SAVEPOINT s",
    "SET ROLE anon",
    "ROLLBACK TO SAVEPOINT s",
];

/// A claims change after a savepoint reverts at ROLLBACK TO SAVEPOINT to the `SET LOCAL` made
/// before the savepoint, which reverts at COMMIT.
const SET_OVER_SET_LOCAL: &[&str] = &[
    r#"SET LOCAL request.jwt.claims = '{"sub":"alice"}'"#,
    "SAVEPOINT s",
    r#"SET request.jwt.claims = '{"sub":"carol"}'"#,
    "ROLLBACK TO SAVEPOINT s",
];

/// A `SET LOCAL ROLE` after a savepoint reverts at ROLLBACK TO SAVEPOINT.
const SET_LOCAL_ROLE_AFTER_SAVEPOINT: &[&str] = &[
    "SAVEPOINT s",
    "SET LOCAL ROLE service_role",
    "ROLLBACK TO SAVEPOINT s",
];

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_role_over_set_local_role_simple() {
    run_rollback_to_savepoint(
        Protocol::Simple,
        SET_ROLE_OVER_SET_LOCAL_ROLE,
        &["alice", "alice", "bob"],
    )
    .await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_role_over_set_local_role_extended() {
    run_rollback_to_savepoint(
        Protocol::Extended,
        SET_ROLE_OVER_SET_LOCAL_ROLE,
        &["alice", "alice", "bob"],
    )
    .await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_over_set_local_simple() {
    run_rollback_to_savepoint(Protocol::Simple, SET_OVER_SET_LOCAL, &["alice", "alice"]).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_over_set_local_extended() {
    run_rollback_to_savepoint(Protocol::Extended, SET_OVER_SET_LOCAL, &["alice", "alice"]).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_local_role_after_savepoint_simple() {
    run_rollback_to_savepoint(Protocol::Simple, SET_LOCAL_ROLE_AFTER_SAVEPOINT, &["bob"]).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_local_role_after_savepoint_extended() {
    run_rollback_to_savepoint(Protocol::Extended, SET_LOCAL_ROLE_AFTER_SAVEPOINT, &["bob"]).await;
}

/// A COMMIT of a transaction where a statement failed rolls the transaction back, reverting its
/// claims change.
async fn run_commit_of_failed_transaction(proto: Protocol) {
    init_test_logging();
    let (rs, _handle, shutdown_tx) = connect_as_bob_after_alice(proto).await;

    run_stmt(&rs, proto, "BEGIN").await;
    set_sub_claim(&rs, proto, "alice").await;
    run_failing_stmt(&rs, proto, "SELECT 1 / 0").await;
    run_stmt(&rs, proto, "COMMIT").await;
    assert_served_from_cache(&rs, proto, &["bob"], "bob after COMMIT").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_commit_of_failed_transaction_simple() {
    run_commit_of_failed_transaction(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_commit_of_failed_transaction_extended() {
    run_commit_of_failed_transaction(Protocol::Extended).await;
}

/// A COMMIT that fails on a deferred constraint rolls the transaction back, reverting its claims
/// change.
async fn run_failed_commit(proto: Protocol) {
    init_test_logging();
    let (rs, _handle, shutdown_tx) = connect_as_bob_after_alice(proto).await;

    rs.simple_query("RESET ROLE").await.expect("reset role");
    rs.simple_query(
        "CREATE TABLE api.deferred (id int, UNIQUE (id) DEFERRABLE INITIALLY DEFERRED); \
         GRANT INSERT ON api.deferred TO authenticated",
    )
    .await
    .expect("create table");
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");

    run_stmt(&rs, proto, "BEGIN").await;
    set_sub_claim(&rs, proto, "alice").await;
    run_stmt(&rs, proto, "INSERT INTO api.deferred VALUES (1), (1)").await;
    run_failing_stmt(&rs, proto, "COMMIT").await;
    assert_served_from_cache(&rs, proto, &["bob"], "bob after failed COMMIT").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_failed_commit_simple() {
    run_failed_commit(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_failed_commit_extended() {
    run_failed_commit(Protocol::Extended).await;
}

/// A `RESET ALL` inside a transaction reverts at ROLLBACK, restoring the claims. The
/// partition for the login role with no claims is filled first, so a read keyed to it returns
/// alice's rows.
async fn run_reset_all_in_rolled_back_transaction(proto: Protocol) {
    init_test_logging();
    let (rs, _handle, shutdown_tx) = connect_as_bob_after_alice(proto).await;

    run_stmt(&rs, proto, "RESET ROLE").await;
    run_stmt(&rs, proto, "RESET request.jwt.claims").await;
    assert_served_from_cache(&rs, proto, &["alice", "alice", "bob"], "login partition").await;
    run_stmt(&rs, proto, "SET ROLE authenticated").await;
    set_sub_claim(&rs, proto, "bob").await;

    run_stmt(&rs, proto, "BEGIN").await;
    run_stmt(&rs, proto, "RESET ALL").await;
    run_stmt(&rs, proto, "ROLLBACK").await;
    assert_served_from_cache(&rs, proto, &["bob"], "bob after ROLLBACK").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_reset_all_in_rolled_back_transaction_simple() {
    run_reset_all_in_rolled_back_transaction(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_reset_all_in_rolled_back_transaction_extended() {
    run_reset_all_in_rolled_back_transaction(Protocol::Extended).await;
}

/// A `SET ROLE` inside a transaction reverts at ROLLBACK. The bypass partition is filled first, so
/// a read keyed to it returns alice's rows.
async fn run_set_role_in_rolled_back_transaction(proto: Protocol) {
    init_test_logging();
    let (rs, _handle, shutdown_tx) = connect_as_bob_after_alice(proto).await;

    run_stmt(&rs, proto, "SET ROLE service_role").await;
    assert_served_from_cache(&rs, proto, &["alice", "alice", "bob"], "bypass partition").await;
    run_stmt(&rs, proto, "SET ROLE authenticated").await;

    run_stmt(&rs, proto, "BEGIN").await;
    run_stmt(&rs, proto, "SET ROLE service_role").await;
    run_stmt(&rs, proto, "ROLLBACK").await;
    assert_served_from_cache(&rs, proto, &["bob"], "bob after ROLLBACK").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_role_in_rolled_back_transaction_simple() {
    run_set_role_in_rolled_back_transaction(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_set_role_in_rolled_back_transaction_extended() {
    run_set_role_in_rolled_back_transaction(Protocol::Extended).await;
}

/// A `SET SESSION AUTHORIZATION` inside a transaction reverts at ROLLBACK, leaving the session user
/// and the role it had. The login partition is filled first, so a read keyed to it returns alice's
/// rows.
async fn run_session_authorization_in_rolled_back_transaction(proto: Protocol) {
    init_test_logging();
    let (rs, _handle, shutdown_tx) = connect_as_bob_after_alice(proto).await;

    run_stmt(&rs, proto, "SET SESSION AUTHORIZATION DEFAULT").await;
    assert_served_from_cache(&rs, proto, &["alice", "alice", "bob"], "login partition").await;
    run_stmt(&rs, proto, "SET ROLE authenticated").await;

    run_stmt(&rs, proto, "BEGIN").await;
    run_stmt(&rs, proto, "SET SESSION AUTHORIZATION DEFAULT").await;
    run_stmt(&rs, proto, "ROLLBACK").await;
    assert_served_from_cache(&rs, proto, &["bob"], "bob after ROLLBACK").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_session_authorization_in_rolled_back_transaction_simple() {
    run_session_authorization_in_rolled_back_transaction(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_session_authorization_in_rolled_back_transaction_extended() {
    run_session_authorization_in_rolled_back_transaction(Protocol::Extended).await;
}

/// A prepared `SET` changes the session's claims only when it is executed.
#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_prepared_set_applies_at_execute() {
    init_test_logging();
    let (rs, _handle, shutdown_tx) = connect_as_bob_after_alice(Protocol::Simple).await;

    let set_alice = rs
        .prepare(r#"SET request.jwt.claims = '{"sub":"alice"}'"#)
        .await
        .expect("prepare SET");
    assert_served_from_cache(&rs, Protocol::Simple, &["bob"], "bob scoped after prepare").await;
    rs.execute(&set_alice, &[]).await.expect("execute SET");
    assert_served_from_cache(
        &rs,
        Protocol::Simple,
        &["alice", "alice"],
        "alice after execute",
    )
    .await;
    set_sub_claim(&rs, Protocol::Simple, "bob").await;
    rs.execute(&set_alice, &[])
        .await
        .expect("execute SET again");
    assert_served_from_cache(
        &rs,
        Protocol::Simple,
        &["alice", "alice"],
        "alice after re-execute",
    )
    .await;

    shutdown_tx.shutdown().await;
}

/// `RESET request.jwt.claims` clears the keyed claim while the role stays
/// `authenticated`, so the policy resolves the claim to NULL and scopes the read
/// to zero rows -- a distinct partition that does not serve the prior tenant's
/// rows (F7). Extended-protocol `RESET` does not clear the mirror yet, so only
/// the simple path is asserted.
async fn run_reset_claim(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    rs.simple_query("CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos")
        .await
        .expect("create cache");
    set_sub_claim(&rs, proto, "bob").await;
    assert_eq!(read_todos(&rs, proto).await, vec!["bob"], "bob scoped");
    assert_dest(
        &rs,
        QueryDestination::ReadysetThenUpstream(None),
        "bob fills",
    )
    .await;

    // Clear only the claim; role stays authenticated -> NULL claim -> no rows.
    run_stmt(&rs, proto, "RESET request.jwt.claims").await;
    let empty: Vec<String> = vec![];
    assert_eq!(
        read_todos(&rs, proto).await,
        empty,
        "cleared claim sees no rows, not bob's",
    );
    assert_dest(
        &rs,
        QueryDestination::ReadysetThenUpstream(None),
        "unset partition fills",
    )
    .await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
#[ignore = "RESET <guc> leaves an empty-string value that the JSON-cast policy \
            rejects (''::json); needs a claim-tolerant policy"]
async fn pg_rls_shallow_cache_reset_claim_simple() {
    run_reset_claim(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
#[ignore = "same empty-claim policy limitation as the simple case (''::json); \
            the extended path now proxies+mirrors RESET identically"]
async fn pg_rls_shallow_cache_reset_claim_extended() {
    run_reset_claim(Protocol::Extended).await;
}

/// `SET SESSION AUTHORIZATION <user>` is a first-class, mirrorable identity
/// change: after upstream accepts it, the adapter resolves the new role + bypass
/// and updates the session mirror (`session_user` is part of the partition key),
/// so reads serve a correctly-scoped cached partition rather than failing closed.
/// `authenticated` does not bypass RLS, so the claim still scopes the rows.
#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_session_authorization_mirrors_identity() {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    rs.simple_query("CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos")
        .await
        .expect("create cache");
    set_sub_claim(&rs, Protocol::Simple, "bob").await;
    assert_served_from_cache(&rs, Protocol::Simple, &["bob"], "bob served from cache").await;

    // SET SESSION AUTHORIZATION is mirrored after upstream accepts it: the
    // session stays trusted under the new identity rather than wedging off-cache.
    rs.simple_query("SET SESSION AUTHORIZATION authenticated")
        .await
        .expect("set session authorization");

    // Reads serve a scoped partition for the mirrored identity (still scoped to
    // bob's claim, since `authenticated` does not bypass RLS).
    assert_served_from_cache(
        &rs,
        Protocol::Simple,
        &["bob"],
        "scoped partition after SET SESSION AUTHORIZATION",
    )
    .await;

    shutdown_tx.shutdown().await;
}

/// `SET SESSION AUTHORIZATION DEFAULT` and `RESET SESSION AUTHORIZATION` both
/// parse (modeled as the `DEFAULT` case) and restore the startup identity. Since
/// that identity is mirrorable, the adapter resolves it (here the login role,
/// which bypasses RLS) and serves the corresponding partition from cache -- it no
/// longer wedges the session off-cache.
#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_reset_session_authorization() {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    rs.simple_query("CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos")
        .await
        .expect("create cache");
    set_sub_claim(&rs, Protocol::Simple, "bob").await;
    assert_served_from_cache(&rs, Protocol::Simple, &["bob"], "bob served from cache").await;

    // SET SESSION AUTHORIZATION DEFAULT restores the startup identity (the login
    // role, which bypasses RLS), mirrored after upstream accepts it: reads serve
    // the bypass partition (all rows) from cache, not fail closed.
    rs.simple_query("SET SESSION AUTHORIZATION DEFAULT")
        .await
        .expect("set session authorization default");
    assert_served_from_cache(
        &rs,
        Protocol::Simple,
        &["alice", "alice", "bob"],
        "bypass partition after SET SESSION AUTHORIZATION DEFAULT",
    )
    .await;

    // RESET SESSION AUTHORIZATION: same modeled AST, same restored identity.
    rs.simple_query("RESET SESSION AUTHORIZATION")
        .await
        .expect("reset session authorization");
    assert_served_from_cache(
        &rs,
        Protocol::Simple,
        &["alice", "alice", "bob"],
        "bypass partition after RESET SESSION AUTHORIZATION",
    )
    .await;

    shutdown_tx.shutdown().await;
}

/// `SET SESSION AUTHORIZATION` through the extended protocol
/// (Parse/Bind/Execute, as drivers send it) is mirrored at the
/// prepared-execute tail exactly as the simple path mirrors it at dispatch.
/// The final identity restore flips the session to the login role
/// (BYPASSRLS), so reads after it must serve the bypass partition (all
/// rows): serving `bob`'s cached partition there would mean the mirror
/// missed an upstream identity change and kept keying reads on a stale
/// security context.
#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_session_authorization_extended() {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    run_stmt(
        &rs,
        Protocol::Extended,
        "SET SESSION AUTHORIZATION authenticated",
    )
    .await;
    rs.simple_query("CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos")
        .await
        .expect("create cache");
    set_sub_claim(&rs, Protocol::Extended, "bob").await;
    assert_served_from_cache(
        &rs,
        Protocol::Extended,
        &["bob"],
        "scoped partition under prepared SET SESSION AUTHORIZATION",
    )
    .await;

    run_stmt(&rs, Protocol::Extended, "SET SESSION AUTHORIZATION DEFAULT").await;
    assert_served_from_cache(
        &rs,
        Protocol::Extended,
        &["alice", "alice", "bob"],
        "bypass partition after prepared SET SESSION AUTHORIZATION DEFAULT",
    )
    .await;

    shutdown_tx.shutdown().await;
}

/// `SET LOCAL SESSION AUTHORIZATION` reverts at the transaction boundary, which
/// the session mirror cannot model for `session_user`, so it fails closed
/// (transaction-scoped) until the transaction ends rather than serving a stale
/// partition. The `UNTIL WRITE` cache would otherwise serve reads inside the
/// transaction, so a fail-closed read here isolates the trust gate; COMMIT
/// clears the transaction-scoped gap and caching resumes.
#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_local_session_authorization_fails_closed() {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query(
        "CREATE SHALLOW CACHE WITH (POLICY TTL 300 SECONDS, UNTIL WRITE) \
         FROM SELECT * FROM api.todos",
    )
    .await
    .expect("create cache");

    rs.simple_query("BEGIN").await.expect("begin");
    run_stmt(&rs, Protocol::Simple, "SET LOCAL ROLE authenticated").await;
    set_sub_claim_local(&rs, Protocol::Simple, "bob").await;
    assert_served_from_cache(
        &rs,
        Protocol::Simple,
        &["bob"],
        "bob scoped inside the transaction",
    )
    .await;

    // Transaction-local identity change: marks the session transaction-untrusted,
    // so reads fail closed despite the UNTIL WRITE cache. The repeat read
    // confirms it is not a one-off miss.
    run_stmt(
        &rs,
        Protocol::Simple,
        "SET LOCAL SESSION AUTHORIZATION authenticated",
    )
    .await;
    assert_fails_closed(
        &rs,
        Protocol::Simple,
        "transaction-untrusted after SET LOCAL SESSION AUTHORIZATION",
    )
    .await;

    // COMMIT clears the transaction-scoped gap and reverts the trx-local context
    // to the bypass login: caching resumes (all rows).
    rs.simple_query("COMMIT").await.expect("commit");
    assert_served_from_cache(
        &rs,
        Protocol::Simple,
        &["alice", "alice", "bob"],
        "trust restored after COMMIT",
    )
    .await;

    shutdown_tx.shutdown().await;
}

/// A transaction-local claim (`set_config(..., true)`) scopes reads inside the
/// transaction and is fully discarded at COMMIT and at ROLLBACK: afterward the
/// connection reverts to its (bypass) login role, so the local tenant's scoped
/// view never persists (T1, T2 / F6 + F14).
async fn run_transaction_local_claim(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    // `UNTIL WRITE` lets the cache serve reads inside a (read-only) transaction.
    rs.simple_query(
        "CREATE SHALLOW CACHE WITH (POLICY TTL 300 SECONDS, UNTIL WRITE) \
         FROM SELECT * FROM api.todos",
    )
    .await
    .expect("create cache");

    // T1: the local context scopes reads inside the transaction (served from the
    // tenant's cached partition), and reverts after COMMIT -- outside the
    // transaction the superuser login bypasses RLS and the cache serves all rows.
    run_stmt(&rs, proto, "BEGIN").await;
    run_stmt(&rs, proto, "SET LOCAL ROLE authenticated").await;
    set_sub_claim_local(&rs, proto, "bob").await;
    assert_served_from_cache(&rs, proto, &["bob"], "bob scoped inside the transaction").await;
    run_stmt(&rs, proto, "COMMIT").await;
    assert_served_from_cache(
        &rs,
        proto,
        &["alice", "alice", "bob"],
        "reverted to bypass login after COMMIT",
    )
    .await;

    // T2: the local context is discarded on ROLLBACK, back to the bypass login.
    run_stmt(&rs, proto, "BEGIN").await;
    run_stmt(&rs, proto, "SET LOCAL ROLE authenticated").await;
    set_sub_claim_local(&rs, proto, "alice").await;
    assert_served_from_cache(
        &rs,
        proto,
        &["alice", "alice"],
        "alice scoped inside the transaction",
    )
    .await;
    run_stmt(&rs, proto, "ROLLBACK").await;
    assert_served_from_cache(
        &rs,
        proto,
        &["alice", "alice", "bob"],
        "discarded after ROLLBACK (back to bypass login)",
    )
    .await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_transaction_local_claim_simple() {
    run_transaction_local_claim(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_transaction_local_claim_extended() {
    run_transaction_local_claim(Protocol::Extended).await;
}

/// The canonical PostgREST request shape: a transaction that sets the role and
/// JWT claim transaction-locally, reads, and commits. Two tenants running the
/// identical flow are isolated, and the context does not survive COMMIT
/// (T4 + F14 + F6).
async fn run_golden_production_pattern(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    // `UNTIL WRITE` lets the cache serve reads inside a (read-only) transaction;
    // without it the default `Never` policy proxies every in-transaction read
    // upstream, so PostgREST's transactional reads would never hit the cache.
    rs.simple_query(
        "CREATE SHALLOW CACHE WITH (POLICY TTL 300 SECONDS, UNTIL WRITE) \
         FROM SELECT * FROM api.todos",
    )
    .await
    .expect("create cache");

    // One PostgREST-shaped request: a transaction that sets role + claim locally,
    // reads, and commits. Returns the rows and where the read was served.
    async fn request(rs: &Client, proto: Protocol, sub: &str) -> (Vec<String>, QueryDestination) {
        rs.simple_query("BEGIN").await.expect("begin");
        run_stmt(rs, proto, "SET LOCAL ROLE authenticated").await;
        set_sub_claim_local(rs, proto, sub).await;
        let rows = read_todos(rs, proto).await;
        let dest = psql_helpers::last_query_info(rs).await.destination;
        rs.simple_query("COMMIT").await.expect("commit");
        (rows, dest)
    }

    for (sub, expected) in [("bob", vec!["bob"]), ("alice", vec!["alice", "alice"])] {
        // First request fills the tenant's partition.
        let (rows, dest) = request(&rs, proto, sub).await;
        assert_eq!(rows, expected, "first request scopes to {sub}");
        assert_matches!(
            dest,
            QueryDestination::ReadysetThenUpstream(_),
            "first request fills from upstream"
        );

        // Second identical request must be served from the shallow cache.
        let (rows, dest) = request(&rs, proto, sub).await;
        assert_eq!(rows, expected, "second request returns {sub}'s cached rows");
        assert_matches!(
            dest,
            QueryDestination::ReadysetShallow(_),
            "second identical request must hit the shallow cache, not re-proxy upstream"
        );
    }

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_golden_production_pattern_simple() {
    run_golden_production_pattern(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_golden_production_pattern_extended() {
    run_golden_production_pattern(Protocol::Extended).await;
}

/// A multi-statement simple-query message mirrors each statement in order: a
/// `SET` of the claim followed by a read in one message. The follow-up reads
/// then prove the cache serves the partition the batch's `SET` established --
/// i.e. the batch's mutation was mirrored, not just executed upstream (T6).
/// Simple protocol only -- multi-statement batches are a simple-protocol feature.
#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_multistatement_batch_simple() {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    rs.simple_query("CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos")
        .await
        .expect("create cache");

    // One simple message carrying a session-level claim SET and a read. If the
    // batch's SET were not mirrored, the follow-up reads below would not scope to
    // bob.
    rs.simple_query("SET request.jwt.claims = '{\"sub\":\"bob\"}'; SELECT * FROM api.todos")
        .await
        .expect("multi-statement batch");

    // The claim the batch set persists; prove the cache serves bob's partition.
    assert_served_from_cache(
        &rs,
        Protocol::Simple,
        &["bob"],
        "cache serves the partition the batch's SET established",
    )
    .await;

    shutdown_tx.shutdown().await;
}

/// A join of an RLS-active table and a plain table is scoped by the RLS table's
/// policy: the plain side is filtered to rows that join to the tenant's visible
/// todos. The cached join partitions by the `sub` claim and is served from the
/// shallow cache, isolated per tenant (Q3).
async fn run_join_rls_plain(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    let join = "SELECT t.id, t.owner_id FROM api.todos t \
                JOIN api.projects p ON t.owner_id = p.owner_id";
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {join}"
    ))
    .await
    .expect("create cache");

    set_sub_claim(&rs, proto, "bob").await;
    assert_owner_ids_cached(&rs, proto, join, &["bob"], "bob's join scoped by RLS").await;

    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(
        &rs,
        proto,
        join,
        &["alice", "alice"],
        "alice's join is isolated",
    )
    .await;

    set_sub_claim(&rs, proto, "bob").await;
    assert_owner_ids_cached(&rs, proto, join, &["bob"], "bob's join partition intact").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_join_rls_plain_simple() {
    run_join_rls_plain(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_join_rls_plain_extended() {
    run_join_rls_plain(Protocol::Extended).await;
}

/// A join of two RLS-active tables is scoped by the *union* of both policies'
/// keyed GUCs (`sub` for `todos`, `tenant` for `orders`): changing either claim
/// is a distinct cached partition, so the cache never conflates contexts that
/// differ in only one of the two inputs (Q4).
async fn run_join_two_rls(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    // Cross join: visible(todos) x visible(orders). bob:1 / alice:2 todos;
    // acme:2 / globex:1 orders.
    let join = "SELECT count(*) FROM api.todos t, api.orders o";
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {join}"
    ))
    .await
    .expect("create cache");

    set_claims(&rs, proto, r#"{"sub":"bob","tenant":"acme"}"#).await;
    assert_count_cached(&rs, proto, join, 2, "bob+acme (1 todo x 2 orders)").await;

    // Same sub, different tenant -> distinct partition (orders side changes).
    set_claims(&rs, proto, r#"{"sub":"bob","tenant":"globex"}"#).await;
    assert_count_cached(&rs, proto, join, 1, "bob+globex: tenant is part of the key").await;

    // Different sub, same tenant -> distinct partition (todos side changes).
    set_claims(&rs, proto, r#"{"sub":"alice","tenant":"acme"}"#).await;
    assert_count_cached(&rs, proto, join, 4, "alice+acme: sub is part of the key").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_join_two_rls_simple() {
    run_join_two_rls(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_join_two_rls_extended() {
    run_join_two_rls(Protocol::Extended).await;
}

/// An aggregate over an RLS-active table counts only the partition's visible
/// rows: the per-tenant count is served from the shallow cache and never reveals
/// another tenant's cardinality (Q7).
async fn run_aggregate_count(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    let count = "SELECT count(*) FROM api.todos";
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {count}"
    ))
    .await
    .expect("create cache");

    set_sub_claim(&rs, proto, "bob").await;
    assert_count_cached(&rs, proto, count, 1, "bob counts only his row").await;

    set_sub_claim(&rs, proto, "alice").await;
    assert_count_cached(&rs, proto, count, 2, "alice counts only her rows").await;

    set_sub_claim(&rs, proto, "bob").await;
    assert_count_cached(&rs, proto, count, 1, "bob's count partition intact").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_aggregate_count_simple() {
    run_aggregate_count(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_aggregate_count_extended() {
    run_aggregate_count(Protocol::Extended).await;
}

/// A policy change must re-key the cache, not keep serving a partition pinned to
/// the create-time inputs. The policy's keyed claim is switched from `sub` to
/// `tenant` on the upstream; a session with crossed claims (`sub`=bob,
/// `tenant`=alice) sees bob's row before the change and alice's rows after the
/// poller picks it up -- proving the cache re-keyed to the new GUC rather than
/// serving the stale `sub`-keyed partition. The harness polls the catalog every
/// second so the change is observed within the test's timeout.
async fn run_policy_change_invalidation(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    // A separate upstream connection to mutate the policy mid-test.
    let mut upstream_cfg = psql_helpers::upstream_config();
    upstream_cfg.dbname(&test_name);
    let upstream = psql_helpers::connect(upstream_cfg).await;

    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    // Crossed claims: a `sub`-keyed policy resolves to bob; a `tenant`-keyed one
    // resolves to alice.
    set_claims(&rs, proto, r#"{"sub":"bob","tenant":"alice"}"#).await;
    rs.simple_query("CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM SELECT * FROM api.todos")
        .await
        .expect("create cache");

    // Before: the policy keys on `sub`, so the session sees bob's row from cache.
    assert_served_from_cache(&rs, proto, &["bob"], "before change: keyed on sub").await;

    // Switch the keyed claim from `sub` to `tenant` on the upstream.
    upstream
        .simple_query(
            "ALTER POLICY owner ON api.todos USING \
             (owner_id = ((current_setting('request.jwt.claims'::text, true))::json ->> 'tenant'::text))",
        )
        .await
        .expect("alter policy");

    // The poller detects the changed policy expression, bumps the generation, and
    // re-keys the cache to `tenant`. Poll until the same session reflects it:
    // tenant=alice now scopes to alice's rows (never the stale bob partition).
    let mut detected = false;
    for _ in 0..40 {
        if read_todos(&rs, proto).await == ["alice", "alice"] {
            detected = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        detected,
        "poller did not re-key the cache after the policy change (still serving stale partition)",
    );

    // After re-keying, the new (tenant-keyed) partition is served from cache.
    assert_served_from_cache(
        &rs,
        proto,
        &["alice", "alice"],
        "after change: re-keyed to tenant",
    )
    .await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_policy_change_invalidation_simple() {
    run_policy_change_invalidation(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_policy_change_invalidation_extended() {
    run_policy_change_invalidation(Protocol::Extended).await;
}

/// A cache created over a table with NO RLS is `Plain` -- it serves every row to
/// every session. When RLS is later enabled on that table, the poller must DROP
/// the Plain cache AND reset the query's migration status (a Plain cache over an
/// RLS-active table would serve all rows to all tenants -- the worst-case
/// bleed). The reset makes the next read re-migrate: in `--auto-cache` (Shallow)
/// mode InRequestPath re-analyzes the now-RLS-active table and re-creates a
/// scoped shallow cache, so bob sees only his row -- never the stale all-rows
/// result (RLS-6).
async fn run_enable_rls_drops_plain_cache(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    // A separate upstream connection to enable RLS mid-test.
    let mut upstream_cfg = psql_helpers::upstream_config();
    upstream_cfg.dbname(&test_name);
    let upstream = psql_helpers::connect(upstream_cfg).await;

    let docs = "SELECT * FROM api.docs";
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {docs}"
    ))
    .await
    .expect("create cache");

    // No RLS yet: the Plain cache serves every row, from Readyset (a repeat read
    // hits ReadysetShallow, proving it is cache-served, not an upstream
    // passthrough).
    assert_owner_ids_cached(
        &rs,
        proto,
        docs,
        &["alice", "bob"],
        "plain cache before RLS",
    )
    .await;

    // Enable RLS and add a sub-keyed policy on the upstream.
    upstream
        .simple_query("ALTER TABLE api.docs ENABLE ROW LEVEL SECURITY")
        .await
        .expect("enable rls");
    upstream
        .simple_query(
            "CREATE POLICY docs_owner ON api.docs FOR SELECT TO public USING \
             (owner_id = ((current_setting('request.jwt.claims'::text, true))::json ->> 'sub'::text))",
        )
        .await
        .expect("create policy");

    // The poller observes the RLS flag and drops the Plain cache. Poll until the
    // read is scoped to bob -- never erroring, never the stale all-rows result.
    let mut scoped = false;
    for _ in 0..40 {
        if try_read_owner_ids(&rs, proto, docs).await.ok() == Some(vec!["bob".to_string()]) {
            scoped = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        scoped,
        "after enabling RLS the read must re-migrate to a scoped cache (bob's row), not serve the stale all-rows result",
    );

    // The re-created scoped cache isolates per tenant.
    set_sub_claim(&rs, proto, "alice").await;
    assert_eq!(
        read_owner_ids(&rs, proto, docs).await,
        vec!["alice"],
        "after RLS, alice is scoped to her own row",
    );

    shutdown_tx.shutdown().await;
}

/// An unqualified relation must be analyzed against the session `search_path`,
/// not a hard-coded `public`. With `search_path = private, public`, a same-named
/// non-RLS `public.documents` decoy must NOT shadow the RLS-active
/// `private.documents`: `SELECT * FROM documents` reads `private.documents`
/// upstream, so it must be analyzed as RLS-active and cached *scoped*. A
/// public-defaulting analyzer would see the non-RLS decoy, build a Plain
/// (unpartitioned) cache, and leak one tenant's rows to every other tenant.
async fn run_search_path_resolution(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    // `private` first: `documents` resolves to the RLS-active `private.documents`.
    rs.simple_query("SET search_path = private, public")
        .await
        .expect("set search_path");
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    let docs = "SELECT * FROM documents";
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {docs}"
    ))
    .await
    .expect("create cache");

    // bob sees only his private row, served from a scoped cache.
    set_sub_claim(&rs, proto, "bob").await;
    assert_owner_ids_cached(&rs, proto, docs, &["bob"], "bob scoped via search_path").await;

    // alice is a distinct partition -- never bob's rows. If `documents` were
    // mis-analyzed as the non-RLS public decoy, the cache would be Plain and
    // alice would see bob's cached row (the leak this guards against).
    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(
        &rs,
        proto,
        docs,
        &["alice", "alice"],
        "alice isolated -- search_path-resolved RLS table is cached scoped, not Plain",
    )
    .await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_resolution_simple() {
    run_search_path_resolution(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_resolution_extended() {
    run_search_path_resolution(Protocol::Extended).await;
}

/// A `SET search_path` inside a transaction reverts at ROLLBACK, so `documents` still resolves to
/// the RLS-active `private.documents` and each tenant reads its own partition.
async fn run_search_path_in_rolled_back_transaction(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET search_path = private, public")
        .await
        .expect("set search_path");
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    let docs = "SELECT * FROM documents";
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {docs}"
    ))
    .await
    .expect("create cache");

    run_stmt(&rs, proto, "BEGIN").await;
    run_stmt(&rs, proto, "SET search_path = public").await;
    run_stmt(&rs, proto, "ROLLBACK").await;

    set_sub_claim(&rs, proto, "bob").await;
    assert_owner_ids_cached(&rs, proto, docs, &["bob"], "bob after ROLLBACK").await;
    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(
        &rs,
        proto,
        docs,
        &["alice", "alice"],
        "alice after ROLLBACK",
    )
    .await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_in_rolled_back_transaction_simple() {
    run_search_path_in_rolled_back_transaction(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_in_rolled_back_transaction_extended() {
    run_search_path_in_rolled_back_transaction(Protocol::Extended).await;
}

/// A `SET LOCAL search_path` reverts when its transaction ends and has no effect outside one, so
/// after `stmts` run, `documents` still resolves to the RLS-active `private.documents`. The entry
/// for `public.documents` is filled first, so a read that resolves `documents` with the `SET
/// LOCAL` path returns the decoy row.
async fn run_search_path_set_local(proto: Protocol, stmts: &[&str]) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET search_path = private, public")
        .await
        .expect("set search_path");
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    let docs = "SELECT * FROM documents";
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {docs}"
    ))
    .await
    .expect("create cache");
    set_sub_claim(&rs, proto, "bob").await;
    run_stmt(&rs, proto, "SET search_path = public").await;
    assert_owner_ids_cached(&rs, proto, docs, &["decoy"], "decoy before SET LOCAL").await;
    run_stmt(&rs, proto, "SET search_path = private, public").await;

    for stmt in stmts {
        run_stmt(&rs, proto, stmt).await;
    }

    set_sub_claim(&rs, proto, "bob").await;
    assert_owner_ids_cached(&rs, proto, docs, &["bob"], &stmts.join("; ")).await;

    shutdown_tx.shutdown().await;
}

const SET_LOCAL_COMMIT: &[&str] = &["BEGIN", "SET LOCAL search_path = public", "COMMIT"];
const SET_LOCAL_ROLLBACK: &[&str] = &["BEGIN", "SET LOCAL search_path = public", "ROLLBACK"];
const SET_LOCAL_OUTSIDE_TRANSACTION: &[&str] = &["SET LOCAL search_path = public"];

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_set_local_commit_simple() {
    run_search_path_set_local(Protocol::Simple, SET_LOCAL_COMMIT).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_set_local_commit_extended() {
    run_search_path_set_local(Protocol::Extended, SET_LOCAL_COMMIT).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_set_local_rollback_simple() {
    run_search_path_set_local(Protocol::Simple, SET_LOCAL_ROLLBACK).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_set_local_rollback_extended() {
    run_search_path_set_local(Protocol::Extended, SET_LOCAL_ROLLBACK).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_set_local_outside_transaction_simple() {
    run_search_path_set_local(Protocol::Simple, SET_LOCAL_OUTSIDE_TRANSACTION).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_set_local_outside_transaction_extended() {
    run_search_path_set_local(Protocol::Extended, SET_LOCAL_OUTSIDE_TRANSACTION).await;
}

/// `reset` returns `search_path` to its default, so `documents` resolves to `public.documents`.
/// The partition of `private.documents` for bob is filled first, so a read that resolves
/// `documents` with the old path returns bob's row.
async fn run_search_path_reset(proto: Protocol, reset: &str) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET search_path = private, public")
        .await
        .expect("set search_path");
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    let docs = "SELECT * FROM documents";
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {docs}"
    ))
    .await
    .expect("create cache");
    set_sub_claim(&rs, proto, "bob").await;
    assert_owner_ids_cached(&rs, proto, docs, &["bob"], "bob before reset").await;

    run_stmt(&rs, proto, reset).await;
    run_stmt(&rs, proto, "SET ROLE authenticated").await;
    set_sub_claim(&rs, proto, "bob").await;
    assert_eq!(read_owner_ids(&rs, proto, docs).await, ["decoy"], "{reset}");

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_reset_all_simple() {
    run_search_path_reset(Protocol::Simple, "RESET ALL").await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_reset_all_extended() {
    run_search_path_reset(Protocol::Extended, "RESET ALL").await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_discard_all_simple() {
    run_search_path_reset(Protocol::Simple, "DISCARD ALL").await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_discard_all_extended() {
    run_search_path_reset(Protocol::Extended, "DISCARD ALL").await;
}

/// A `RESET ALL` inside a transaction reverts at ROLLBACK, so `documents` still resolves to the
/// RLS-active `private.documents`.
async fn run_search_path_reset_all_in_rolled_back_transaction(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    rs.simple_query("SET search_path = private, public")
        .await
        .expect("set search_path");
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    let docs = "SELECT * FROM documents";
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {docs}"
    ))
    .await
    .expect("create cache");

    run_stmt(&rs, proto, "BEGIN").await;
    run_stmt(&rs, proto, "RESET ALL").await;
    run_stmt(&rs, proto, "ROLLBACK").await;

    set_sub_claim(&rs, proto, "bob").await;
    assert_owner_ids_cached(&rs, proto, docs, &["bob"], "bob after ROLLBACK").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_reset_all_in_rolled_back_transaction_simple() {
    run_search_path_reset_all_in_rolled_back_transaction(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_search_path_reset_all_in_rolled_back_transaction_extended() {
    run_search_path_reset_all_in_rolled_back_transaction(Protocol::Extended).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_enable_rls_drops_plain_cache_simple() {
    run_enable_rls_drops_plain_cache(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_enable_rls_drops_plain_cache_extended() {
    run_enable_rls_drops_plain_cache(Protocol::Extended).await;
}

/// A `security_invoker` view over an RLS-active table, created after Readyset has started, must
/// become cacheable once the poller observes it. `security_invoker` requires Postgres 15.
async fn run_view_created_after_startup(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;

    // Create the view upstream only after Readyset's initial catalog snapshot.
    let mut upstream_cfg = psql_helpers::upstream_config();
    upstream_cfg.dbname(&test_name);
    let upstream = psql_helpers::connect(upstream_cfg).await;
    for stmt in [
        "CREATE VIEW api.todos_view WITH (security_invoker = true) AS SELECT * FROM api.todos",
        "GRANT SELECT ON api.todos_view TO PUBLIC", // So that any role can access it.
    ] {
        upstream
            .simple_query(stmt)
            .await
            .unwrap_or_else(|e| panic!("upstream `{stmt}` failed: {e}"));
    }

    let view = "SELECT * FROM api.todos_view";
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;

    // Reads route upstream until the poller loads the view; in-request-path auto-caching then
    // creates the scoped cache. Poll until a read is served from it.
    let mut cached = false;
    for _ in 0..40 {
        let rows = read_owner_ids(&rs, proto, view).await;
        assert_eq!(rows, ["bob"], "bob sees only his row through the view");
        if matches!(
            psql_helpers::last_query_info(&rs).await.destination,
            QueryDestination::ReadysetShallow(_)
        ) {
            cached = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        cached,
        "a view created after startup never became cacheable"
    );

    // Check per-tenant isolation.
    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(&rs, proto, view, &["alice", "alice"], "alice via the view").await;
    set_sub_claim(&rs, proto, "bob").await;
    assert_owner_ids_cached(&rs, proto, view, &["bob"], "bob via the view").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_view_created_after_startup_simple() {
    run_view_created_after_startup(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_view_created_after_startup_extended() {
    run_view_created_after_startup(Protocol::Extended).await;
}

/// A plain cache over the top of a view hierarchy must be dropped when a view lower in the
/// hierarchy is redefined to read an RLS-active table. The cache is registered against the view
/// the query names, not the redefined one, so invalidation has to walk up from the changed view.
/// Without that, the plain cache keeps serving one result to every tenant. `security_invoker`
/// requires Postgres 15.
async fn run_nested_view_leaf_redefined(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;

    // v_top -> v_mid -> v_leaf -> api.docs (no RLS), created before Readyset's snapshot.
    let mut upstream_cfg = psql_helpers::upstream_config();
    upstream_cfg.dbname(&test_name);
    let upstream = psql_helpers::connect(upstream_cfg).await;
    for stmt in [
        "CREATE VIEW api.v_leaf WITH (security_invoker = true) AS \
         SELECT id, owner_id, body FROM api.docs",
        "CREATE VIEW api.v_mid WITH (security_invoker = true) AS SELECT * FROM api.v_leaf",
        "CREATE VIEW api.v_top WITH (security_invoker = true) AS SELECT * FROM api.v_mid",
        "GRANT SELECT ON api.v_leaf, api.v_mid, api.v_top TO PUBLIC",
    ] {
        upstream
            .simple_query(stmt)
            .await
            .unwrap_or_else(|e| panic!("upstream `{stmt}` failed: {e}"));
    }

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    let top = "SELECT * FROM api.v_top";
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {top}"
    ))
    .await
    .expect("create cache");

    // Nothing beneath v_top is RLS-active, so the cache is plain and serves every row.
    assert_owner_ids_cached(
        &rs,
        proto,
        top,
        &["alice", "bob"],
        "plain cache before redefine",
    )
    .await;

    // Redefine the leaf to read the RLS-active api.todos (same column names and types).
    upstream
        .simple_query(
            "CREATE OR REPLACE VIEW api.v_leaf WITH (security_invoker = true) AS \
             SELECT id, owner_id, title AS body FROM api.todos",
        )
        .await
        .expect("redefine leaf");

    let mut cached = false;
    for _ in 0..40 {
        if try_read_owner_ids(&rs, proto, top).await.ok() == Some(vec!["bob".to_string()])
            && matches!(
                psql_helpers::last_query_info(&rs).await.destination,
                QueryDestination::ReadysetShallow(_)
            )
        {
            cached = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        cached,
        "bob's scoped read after redefining the leaf never came from the cache"
    );

    assert_owner_ids_cached(&rs, proto, top, &["bob"], "bob after redefine").await;

    // The re-created cache isolates per tenant.
    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(&rs, proto, top, &["alice", "alice"], "alice after redefine").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_nested_view_leaf_redefined_simple() {
    run_nested_view_leaf_redefined(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_nested_view_leaf_redefined_extended() {
    run_nested_view_leaf_redefined(Protocol::Extended).await;
}

/// A plain cache over a view hierarchy must be dropped when RLS turns on for the plain base table
/// beneath it. The cache is registered against every relation the analyzer reached, so the
/// table's RLS-flag change finds it even though the query names only the top view.
/// `security_invoker` requires Postgres 15.
async fn run_rls_enabled_beneath_view_hierarchy(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;

    // v_top -> v_mid -> v_leaf -> api.docs (no RLS), created before Readyset's snapshot.
    let mut upstream_cfg = psql_helpers::upstream_config();
    upstream_cfg.dbname(&test_name);
    let upstream = psql_helpers::connect(upstream_cfg).await;
    for stmt in [
        "CREATE VIEW api.v_leaf WITH (security_invoker = true) AS \
         SELECT id, owner_id, body FROM api.docs",
        "CREATE VIEW api.v_mid WITH (security_invoker = true) AS SELECT * FROM api.v_leaf",
        "CREATE VIEW api.v_top WITH (security_invoker = true) AS SELECT * FROM api.v_mid",
        "GRANT SELECT ON api.v_leaf, api.v_mid, api.v_top TO PUBLIC",
    ] {
        upstream
            .simple_query(stmt)
            .await
            .unwrap_or_else(|e| panic!("upstream `{stmt}` failed: {e}"));
    }

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    let top = "SELECT * FROM api.v_top";
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {top}"
    ))
    .await
    .expect("create cache");
    assert_owner_ids_cached(&rs, proto, top, &["alice", "bob"], "plain cache before RLS").await;

    // Enable RLS and add the policy in one transaction, so no poll observes RLS without a policy.
    upstream
        .simple_query(
            "BEGIN; \
             ALTER TABLE api.docs ENABLE ROW LEVEL SECURITY; \
             CREATE POLICY docs_owner ON api.docs FOR SELECT TO public USING \
             (owner_id = ((current_setting('request.jwt.claims'::text, true))::json \
             ->> 'sub'::text)); \
             COMMIT",
        )
        .await
        .expect("enable rls");

    let mut cached = false;
    for _ in 0..40 {
        if try_read_owner_ids(&rs, proto, top).await.ok() == Some(vec!["bob".to_string()])
            && matches!(
                psql_helpers::last_query_info(&rs).await.destination,
                QueryDestination::ReadysetShallow(_)
            )
        {
            cached = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        cached,
        "bob's scoped read after enabling RLS never came from the cache"
    );
    assert_owner_ids_cached(&rs, proto, top, &["bob"], "bob after RLS").await;

    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(&rs, proto, top, &["alice"], "alice after RLS").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_rls_enabled_beneath_view_hierarchy_simple() {
    run_rls_enabled_beneath_view_hierarchy(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_rls_enabled_beneath_view_hierarchy_extended() {
    run_rls_enabled_beneath_view_hierarchy(Protocol::Extended).await;
}

/// Create `stmts` on the upstream database `test_name`, panicking on the first failure.
async fn run_upstream(test_name: &str, stmts: &[&str]) -> Client {
    let mut upstream_cfg = psql_helpers::upstream_config();
    upstream_cfg.dbname(test_name);
    let upstream = psql_helpers::connect(upstream_cfg).await;
    for stmt in stmts {
        upstream
            .simple_query(stmt)
            .await
            .unwrap_or_else(|e| panic!("upstream `{stmt}` failed: {e}"));
    }
    upstream
}

/// Poll `sql` until bob's read returns only his row from the shallow cache, after a change beneath
/// a cached view turned it from plain to scoped.
async fn wait_for_bob_scoped(rs: &Client, proto: Protocol, sql: &str, ctx: &str) {
    let mut cached = false;
    for _ in 0..40 {
        if try_read_owner_ids(rs, proto, sql).await.ok() == Some(vec!["bob".to_string()])
            && matches!(
                psql_helpers::last_query_info(rs).await.destination,
                QueryDestination::ReadysetShallow(_)
            )
        {
            cached = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(cached, "bob's scoped read never came from the cache {ctx}");
}

/// A plain cache over view -> function -> table must be dropped when RLS turns on for the table.
/// The view depends only on the function, so the cache has to be registered against the table the
/// function reads. `security_invoker` requires Postgres 15.
async fn run_rls_enabled_beneath_view_function(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let upstream = run_upstream(
        &test_name,
        &[
            "CREATE FUNCTION api.doc_owners() RETURNS SETOF text IMMUTABLE LANGUAGE sql \
             BEGIN ATOMIC SELECT owner_id FROM api.docs; END",
            "CREATE VIEW api.owners_v WITH (security_invoker = true) AS \
             SELECT 0 AS id, o AS owner_id FROM api.doc_owners() o",
            "GRANT SELECT ON api.owners_v TO PUBLIC",
        ],
    )
    .await;

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    let view = "SELECT * FROM api.owners_v";
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {view}"
    ))
    .await
    .expect("create cache");
    assert_owner_ids_cached(
        &rs,
        proto,
        view,
        &["alice", "bob"],
        "plain cache before RLS",
    )
    .await;

    // Enable RLS and add the policy in one transaction, so no poll observes RLS without a policy.
    upstream
        .simple_query(
            "BEGIN; \
             ALTER TABLE api.docs ENABLE ROW LEVEL SECURITY; \
             CREATE POLICY docs_owner ON api.docs FOR SELECT TO public USING \
             (owner_id = ((current_setting('request.jwt.claims'::text, true))::json \
             ->> 'sub'::text)); \
             COMMIT",
        )
        .await
        .expect("enable rls");

    wait_for_bob_scoped(&rs, proto, view, "after enabling RLS").await;
    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(&rs, proto, view, &["alice"], "alice after RLS").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_rls_enabled_beneath_view_function_simple() {
    run_rls_enabled_beneath_view_function(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_rls_enabled_beneath_view_function_extended() {
    run_rls_enabled_beneath_view_function(Protocol::Extended).await;
}

/// A plain cache over view -> function -> table must be dropped when the function is redefined to
/// read an RLS-active table. `CREATE OR REPLACE FUNCTION` keeps the function's OID and leaves the
/// view untouched, so only the function's own fingerprint observes the change. `security_invoker`
/// requires Postgres 15.
async fn run_function_redefined_beneath_view(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let upstream = run_upstream(
        &test_name,
        &[
            "CREATE FUNCTION api.owners() RETURNS SETOF text IMMUTABLE LANGUAGE sql \
             BEGIN ATOMIC SELECT owner_id FROM api.projects; END",
            "CREATE VIEW api.owners_v WITH (security_invoker = true) AS \
             SELECT 0 AS id, o AS owner_id FROM api.owners() o",
            "GRANT SELECT ON api.owners_v TO PUBLIC",
        ],
    )
    .await;

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    let view = "SELECT * FROM api.owners_v";
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {view}"
    ))
    .await
    .expect("create cache");
    // api.projects has no RLS, so the cache is plain and serves every row.
    assert_owner_ids_cached(
        &rs,
        proto,
        view,
        &["alice", "bob"],
        "plain cache before redefine",
    )
    .await;

    upstream
        .simple_query(
            "CREATE OR REPLACE FUNCTION api.owners() RETURNS SETOF text IMMUTABLE LANGUAGE sql \
             BEGIN ATOMIC SELECT owner_id FROM api.todos; END",
        )
        .await
        .expect("redefine function");

    wait_for_bob_scoped(&rs, proto, view, "after redefining the function").await;
    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(
        &rs,
        proto,
        view,
        &["alice", "alice"],
        "alice after redefine",
    )
    .await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_function_redefined_beneath_view_simple() {
    run_function_redefined_beneath_view(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_function_redefined_beneath_view_extended() {
    run_function_redefined_beneath_view(Protocol::Extended).await;
}

/// Assert that creating a cache over `query` is refused with `code`, and that reads of it keep
/// returning `expected` from the upstream.
async fn assert_cache_refused(
    rs: &Client,
    proto: Protocol,
    query: &str,
    code: &str,
    expected: &[&str],
) {
    let err = rs
        .simple_query(&format!(
            "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {query}"
        ))
        .await
        .expect_err("the cache must be refused");
    assert!(
        err.as_db_error()
            .is_some_and(|e| e.message().contains(&format!("code={code}"))),
        "{query}: unexpected refusal: {err:?}",
    );
    for read in ["first read", "repeat"] {
        assert_eq!(
            read_owner_ids(rs, proto, query).await,
            expected,
            "{query}: {read}"
        );
        assert_dest(rs, QueryDestination::Upstream, &format!("{query}: {read}")).await;
    }
}

/// A view over a VOLATILE function is refused and served upstream, even when the function reads
/// only a plain table. `security_invoker` requires Postgres 15.
async fn run_volatile_function_beneath_view(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    run_upstream(
        &test_name,
        &[
            "CREATE FUNCTION api.doc_owners() RETURNS SETOF text VOLATILE LANGUAGE sql \
             BEGIN ATOMIC SELECT owner_id FROM api.docs; END",
            "CREATE VIEW api.owners_v WITH (security_invoker = true) AS \
             SELECT 0 AS id, o AS owner_id FROM api.doc_owners() o",
            "GRANT SELECT ON api.owners_v TO PUBLIC",
        ],
    )
    .await;

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;
    assert_cache_refused(
        &rs,
        proto,
        "SELECT * FROM api.owners_v",
        "volatile_function",
        &["alice", "bob"],
    )
    .await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_volatile_function_beneath_view_simple() {
    run_volatile_function_beneath_view(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_volatile_function_beneath_view_extended() {
    run_volatile_function_beneath_view(Protocol::Extended).await;
}

/// A view without `security_invoker` over a SECURITY DEFINER function reads the function's table
/// as the function's owner. Over a plain table every caller gets the same rows, so the cache is
/// plain; over an RLS-active table the policies do not run as the caller, so the cache is refused.
/// `security_invoker` requires Postgres 15.
async fn run_security_definer_function_beneath_view(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    run_upstream(
        &test_name,
        &[
            "CREATE FUNCTION api.doc_owners() RETURNS SETOF text IMMUTABLE SECURITY DEFINER \
             LANGUAGE sql BEGIN ATOMIC SELECT owner_id FROM api.docs; END",
            "CREATE FUNCTION api.todo_owners() RETURNS SETOF text IMMUTABLE SECURITY DEFINER \
             LANGUAGE sql BEGIN ATOMIC SELECT owner_id FROM api.todos; END",
            "CREATE VIEW api.doc_owners_v AS \
             SELECT 0 AS id, o AS owner_id FROM api.doc_owners() o",
            "CREATE VIEW api.todo_owners_v AS \
             SELECT 0 AS id, o AS owner_id FROM api.todo_owners() o",
            "GRANT SELECT ON api.doc_owners_v, api.todo_owners_v TO PUBLIC",
        ],
    )
    .await;

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;

    let plain = "SELECT * FROM api.doc_owners_v";
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {plain}"
    ))
    .await
    .expect("create cache");
    assert_owner_ids_cached(
        &rs,
        proto,
        plain,
        &["alice", "bob"],
        "bob over a plain table",
    )
    .await;
    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(
        &rs,
        proto,
        plain,
        &["alice", "bob"],
        "alice over a plain table",
    )
    .await;

    // The function's owner is the superuser that created it, so upstream returns every row.
    set_sub_claim(&rs, proto, "bob").await;
    assert_cache_refused(
        &rs,
        proto,
        "SELECT * FROM api.todo_owners_v",
        "rls_table_in_owner_context",
        &["alice", "alice", "bob"],
    )
    .await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_security_definer_function_beneath_view_simple() {
    run_security_definer_function_beneath_view(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_security_definer_function_beneath_view_extended() {
    run_security_definer_function_beneath_view(Protocol::Extended).await;
}

/// A view over a STABLE function is refused and served upstream, whatever its body: one with a
/// string body that reads a table, and a SQL-standard one that reads session state. Both return
/// per-tenant rows, so a plain cache would leak them.
/// `security_invoker` requires Postgres 15.
async fn run_stable_functions_beneath_view(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    run_upstream(
        &test_name,
        &[
            "CREATE FUNCTION api.todo_owners() RETURNS SETOF text STABLE LANGUAGE sql AS \
             $$ SELECT owner_id FROM api.todos $$",
            "CREATE FUNCTION api.claim_sub() RETURNS text STABLE LANGUAGE sql \
             RETURN current_setting('request.jwt.claims', true)::json ->> 'sub'",
            "CREATE VIEW api.todo_owners_v WITH (security_invoker = true) AS \
             SELECT 0 AS id, o AS owner_id FROM api.todo_owners() o",
            "CREATE VIEW api.my_docs WITH (security_invoker = true) AS \
             SELECT id, owner_id, body FROM api.docs WHERE owner_id = api.claim_sub()",
            "GRANT SELECT ON api.todo_owners_v, api.my_docs TO PUBLIC",
        ],
    )
    .await;

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;
    for view in ["api.todo_owners_v", "api.my_docs"] {
        let query = format!("SELECT * FROM {view}");
        assert_cache_refused(&rs, proto, &query, "stable_function", &["bob"]).await;
    }

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_stable_functions_beneath_view_simple() {
    run_stable_functions_beneath_view(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_stable_functions_beneath_view_extended() {
    run_stable_functions_beneath_view(Protocol::Extended).await;
}

/// An IMMUTABLE function is trusted to read neither tables nor session state, so a view over a
/// plain table that calls one stays cacheable as plain even though Postgres records nothing its
/// body reads. `security_invoker` requires Postgres 15.
async fn run_immutable_function_beneath_view(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    run_upstream(
        &test_name,
        &[
            "CREATE FUNCTION api.shout(text) RETURNS text IMMUTABLE LANGUAGE sql AS \
             $$ SELECT upper($1) $$",
            "CREATE VIEW api.shout_v WITH (security_invoker = true) AS \
             SELECT id, owner_id, api.shout(body) AS body FROM api.docs",
            "GRANT SELECT ON api.shout_v TO PUBLIC",
        ],
    )
    .await;

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    let view = "SELECT * FROM api.shout_v";
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {view}"
    ))
    .await
    .expect("create cache");
    assert_owner_ids_cached(&rs, proto, view, &["alice", "bob"], "bob reads every row").await;
    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(&rs, proto, view, &["alice", "bob"], "alice reads every row").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_immutable_function_beneath_view_simple() {
    run_immutable_function_beneath_view(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_immutable_function_beneath_view_extended() {
    run_immutable_function_beneath_view(Protocol::Extended).await;
}

/// A view over a plain table that filters on the allowlisted `auth.uid()` is cached scoped on the
/// `sub` claim, though `auth.uid()` has a string body: each tenant reads only their own rows from
/// the cache. `security_invoker` requires Postgres 15.
async fn run_allowlisted_function_beneath_view(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    run_upstream(
        &test_name,
        &[
            "CREATE SCHEMA auth",
            "GRANT USAGE ON SCHEMA auth TO PUBLIC",
            "CREATE FUNCTION auth.uid() RETURNS text STABLE LANGUAGE sql AS \
             $$ SELECT current_setting('request.jwt.claims', true)::json ->> 'sub' $$",
            "CREATE VIEW api.my_docs WITH (security_invoker = true) AS \
             SELECT id, owner_id, body FROM api.docs WHERE owner_id = auth.uid()",
            "GRANT SELECT ON api.my_docs TO PUBLIC",
        ],
    )
    .await;

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    let view = "SELECT * FROM api.my_docs";
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {view}"
    ))
    .await
    .expect("create cache");
    assert_owner_ids_cached(&rs, proto, view, &["bob"], "bob reads his row").await;
    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(&rs, proto, view, &["alice"], "alice reads her row").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_allowlisted_function_beneath_view_simple() {
    run_allowlisted_function_beneath_view(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_allowlisted_function_beneath_view_extended() {
    run_allowlisted_function_beneath_view(Protocol::Extended).await;
}

/// A bypass role skips policies but still evaluates a view's own filter, so a view filtering on
/// `auth.uid()` must keep bypass sessions apart by their `sub` claim rather than sharing one
/// bypass entry.
async fn run_allowlisted_function_beneath_view_bypass(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    run_upstream(
        &test_name,
        &[
            "CREATE SCHEMA auth",
            "GRANT USAGE ON SCHEMA auth TO PUBLIC",
            "CREATE FUNCTION auth.uid() RETURNS text STABLE LANGUAGE sql AS \
             $$ SELECT current_setting('request.jwt.claims', true)::json ->> 'sub' $$",
            "CREATE VIEW api.my_docs AS \
             SELECT id, owner_id, body FROM api.docs WHERE owner_id = auth.uid()",
            "GRANT SELECT ON api.my_docs TO PUBLIC",
        ],
    )
    .await;

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    let view = "SELECT * FROM api.my_docs";
    rs.simple_query("SET ROLE service_role")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {view}"
    ))
    .await
    .expect("create cache");
    assert_owner_ids_cached(&rs, proto, view, &["bob"], "bob reads his row").await;
    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(&rs, proto, view, &["alice"], "alice reads her row").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_allowlisted_function_beneath_view_bypass_simple() {
    run_allowlisted_function_beneath_view_bypass(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_allowlisted_function_beneath_view_bypass_extended() {
    run_allowlisted_function_beneath_view_bypass(Protocol::Extended).await;
}

/// A view that reads the session only through the built-in `current_setting()` records no
/// function dependency, so its definition is the only place the read shows. It must still be
/// cached per `sub` claim rather than shared across sessions.
async fn run_builtin_session_read_in_view(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    run_upstream(
        &test_name,
        &[
            "CREATE VIEW api.my_docs AS \
             SELECT id, owner_id, body FROM api.docs \
             WHERE owner_id = (current_setting('request.jwt.claims', true)::json ->> 'sub')",
            "GRANT SELECT ON api.my_docs TO PUBLIC",
        ],
    )
    .await;

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    let view = "SELECT * FROM api.my_docs";
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {view}"
    ))
    .await
    .expect("create cache");
    assert_owner_ids_cached(&rs, proto, view, &["bob"], "bob reads his row").await;
    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(&rs, proto, view, &["alice"], "alice reads her row").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_builtin_session_read_in_view_simple() {
    run_builtin_session_read_in_view(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_builtin_session_read_in_view_extended() {
    run_builtin_session_read_in_view(Protocol::Extended).await;
}

/// A view the analyzer cannot key is refused and served upstream, since a plain cache would share
/// one session's rows with every other: one reading a setting outside the allowlist, one reading a
/// setting named by a non-literal, one calling an allowlisted name with arguments, and one whose
/// definition does not parse, where a session read would show nowhere else.
async fn run_unkeyable_view_is_refused(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    run_upstream(
        &test_name,
        &[
            "CREATE VIEW api.custom_setting_docs AS \
             SELECT id, owner_id, body FROM api.docs \
             WHERE owner_id = current_setting('app.owner_id', true)",
            "CREATE VIEW api.computed_setting_docs AS \
             SELECT id, owner_id, body FROM api.docs \
             WHERE owner_id = current_setting('app.owner_' || id, true)",
            "CREATE SCHEMA auth",
            "GRANT USAGE ON SCHEMA auth TO PUBLIC",
            "CREATE FUNCTION auth.uid(text) RETURNS text STABLE LANGUAGE sql AS $$ SELECT $1 $$",
            "CREATE VIEW api.argument_uid_docs AS \
             SELECT id, owner_id, body FROM api.docs WHERE owner_id = auth.uid('alice')",
            // TABLESAMPLE is outside the parser's grammar.
            "CREATE VIEW api.unparsable_docs AS \
             SELECT id, owner_id, body FROM api.docs TABLESAMPLE SYSTEM (100) REPEATABLE (0) \
             ORDER BY id",
            "GRANT SELECT ON api.custom_setting_docs, api.computed_setting_docs, \
             api.argument_uid_docs, api.unparsable_docs TO PUBLIC",
        ],
    )
    .await;

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    for (view, expected) in [
        ("api.custom_setting_docs", &[][..]),
        ("api.computed_setting_docs", &[][..]),
        ("api.argument_uid_docs", &["alice"][..]),
        ("api.unparsable_docs", &["alice", "bob"][..]),
    ] {
        let query = format!("SELECT * FROM {view}");
        assert_cache_refused(&rs, proto, &query, "policy_too_dynamic", expected).await;
    }

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_unkeyable_view_is_refused_simple() {
    run_unkeyable_view_is_refused(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_unkeyable_view_is_refused_extended() {
    run_unkeyable_view_is_refused(Protocol::Extended).await;
}

/// A view over a plain table that filters on `current_user` must be cached per role rather than
/// shared: each role reads only its own row from the cache. With `bypass`, both roles carry
/// BYPASSRLS, which skips policies but not the view's filter, so they must not share an entry
/// either.
async fn run_role_read_in_view(proto: Protocol, bypass: bool) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;
    let (first, second) = if bypass {
        ("view_bypass_a", "view_bypass_b")
    } else {
        ("view_role_a", "view_role_b")
    };
    let attr = if bypass { "BYPASSRLS" } else { "NOBYPASSRLS" };
    let mut stmts = Vec::new();
    for role in [first, second] {
        // Roles are cluster-wide and may survive a prior run.
        stmts.push(format!(
            "DO $$ BEGIN \
               IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{role}') THEN \
                 CREATE ROLE {role} NOLOGIN; \
               END IF; \
             END $$"
        ));
        stmts.push(format!("ALTER ROLE {role} WITH {attr} NOLOGIN"));
    }
    stmts.extend([
        format!("INSERT INTO api.docs VALUES (10, '{first}', 'first'), (11, '{second}', 'second')"),
        "CREATE VIEW api.my_docs AS \
         SELECT id, owner_id, body FROM api.docs WHERE owner_id = current_user"
            .to_string(),
        "GRANT SELECT ON api.my_docs TO PUBLIC".to_string(),
    ]);
    run_upstream(
        &test_name,
        &stmts.iter().map(String::as_str).collect::<Vec<_>>(),
    )
    .await;

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    let view = "SELECT * FROM api.my_docs";
    rs.simple_query(&format!("SET ROLE {first}"))
        .await
        .expect("set role");
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {view}"
    ))
    .await
    .expect("create cache");
    assert_owner_ids_cached(&rs, proto, view, &[first], "first role reads its row").await;
    rs.simple_query(&format!("SET ROLE {second}"))
        .await
        .expect("set role");
    assert_owner_ids_cached(&rs, proto, view, &[second], "second role reads its row").await;
    rs.simple_query(&format!("SET ROLE {first}"))
        .await
        .expect("set role");
    assert_owner_ids_cached(&rs, proto, view, &[first], "first role still reads its row").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_role_read_in_view_simple() {
    run_role_read_in_view(Protocol::Simple, false).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_role_read_in_view_extended() {
    run_role_read_in_view(Protocol::Extended, false).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_role_read_in_view_bypass_simple() {
    run_role_read_in_view(Protocol::Simple, true).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres)]
async fn pg_rls_shallow_cache_role_read_in_view_bypass_extended() {
    run_role_read_in_view(Protocol::Extended, true).await;
}

/// Toggling `security_invoker` on a view over an RLS-active table must be observed. Turning it off
/// makes the view owner-context, which is not representable per session, so reads must go
/// upstream; turning it back on must make the view cacheable per tenant again. `security_invoker`
/// requires Postgres 15.
async fn run_view_security_invoker_toggled(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;

    let mut upstream_cfg = psql_helpers::upstream_config();
    upstream_cfg.dbname(&test_name);
    let upstream = psql_helpers::connect(upstream_cfg).await;
    for stmt in [
        "CREATE VIEW api.todos_view WITH (security_invoker = true) AS SELECT * FROM api.todos",
        "GRANT SELECT ON api.todos_view TO PUBLIC",
    ] {
        upstream
            .simple_query(stmt)
            .await
            .unwrap_or_else(|e| panic!("upstream `{stmt}` failed: {e}"));
    }

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    let view = "SELECT * FROM api.todos_view";
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {view}"
    ))
    .await
    .expect("create cache");
    assert_owner_ids_cached(&rs, proto, view, &["bob"], "scoped before toggle").await;

    // Owner-context is not representable per session, so once the poller observes the change
    // the analyzer refuses the view and every read goes upstream, never to the cached per-tenant
    // entry. Wait on the routing rather than the rows: what Postgres returns for an owner-context
    // view depends on who owns it.
    upstream
        .simple_query("ALTER VIEW api.todos_view SET (security_invoker = false)")
        .await
        .expect("security_invoker off");
    let mut refused = false;
    for _ in 0..40 {
        read_owner_ids(&rs, proto, view).await;
        if matches!(
            psql_helpers::last_query_info(&rs).await.destination,
            QueryDestination::Upstream
        ) {
            refused = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(refused, "turning security_invoker off was never observed");

    // An upstream read only shows the old cache is gone; the analyzer must also refuse a new one.
    let err = rs
        .simple_query(&format!(
            "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {view}"
        ))
        .await
        .expect_err("a cache over an owner-context view must be refused");
    assert!(
        err.as_db_error()
            .is_some_and(|e| e.message().contains("code=rls_table_in_owner_context")),
        "unexpected refusal: {err:?}",
    );
    read_owner_ids(&rs, proto, view).await;
    assert_dest(
        &rs,
        QueryDestination::Upstream,
        "owner-context view stays upstream",
    )
    .await;

    // Back to invoker: Postgres scopes the rows at once, and once the poller observes the change
    // the next read re-creates a per-tenant cache. Wait on the routing, since the rows are already
    // right while the view is still refused.
    upstream
        .simple_query("ALTER VIEW api.todos_view SET (security_invoker = true)")
        .await
        .expect("security_invoker on");
    let mut cached = false;
    for _ in 0..40 {
        let rows = read_owner_ids(&rs, proto, view).await;
        assert_eq!(
            rows,
            ["bob"],
            "bob sees only his row through the invoker view"
        );
        if matches!(
            psql_helpers::last_query_info(&rs).await.destination,
            QueryDestination::ReadysetShallow(_)
        ) {
            cached = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        cached,
        "turning security_invoker back on was never observed"
    );
    assert_owner_ids_cached(&rs, proto, view, &["bob"], "bob after toggle back").await;
    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(
        &rs,
        proto,
        view,
        &["alice", "alice"],
        "alice after toggle back",
    )
    .await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_view_security_invoker_toggled_simple() {
    run_view_security_invoker_toggled(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_view_security_invoker_toggled_extended() {
    run_view_security_invoker_toggled(Protocol::Extended).await;
}

/// Renaming views so the name a cached query reads now resolves to a different view must drop the
/// cache.
async fn run_view_renamed_swap(proto: Protocol) {
    init_test_logging();

    let test_name = derive_test_name();
    PostgreSQLAdapter::recreate_database(&test_name).await;
    setup_todos_upstream(&test_name).await;

    let mut upstream_cfg = psql_helpers::upstream_config();
    upstream_cfg.dbname(&test_name);
    let upstream = psql_helpers::connect(upstream_cfg).await;
    for stmt in [
        "CREATE VIEW api.plain_v WITH (security_invoker = true) AS \
         SELECT id, owner_id, body FROM api.docs",
        "CREATE VIEW api.rls_v WITH (security_invoker = true) AS \
         SELECT id, owner_id, title AS body FROM api.todos",
        "GRANT SELECT ON api.plain_v, api.rls_v TO PUBLIC",
    ] {
        upstream
            .simple_query(stmt)
            .await
            .unwrap_or_else(|e| panic!("upstream `{stmt}` failed: {e}"));
    }

    let (rs, _handle, shutdown_tx) = connect_rls(&test_name).await;
    let query = "SELECT * FROM api.plain_v";
    rs.simple_query("SET ROLE authenticated")
        .await
        .expect("set role");
    set_sub_claim(&rs, proto, "bob").await;
    rs.simple_query(&format!(
        "CREATE SHALLOW CACHE POLICY TTL 300 SECONDS FROM {query}"
    ))
    .await
    .expect("create cache");

    // api.docs has no RLS, so the cache is plain and serves every row.
    let mut cached = false;
    for _ in 0..40 {
        if try_read_owner_ids(&rs, proto, query).await.ok()
            == Some(vec!["alice".to_string(), "bob".to_string()])
            && matches!(
                psql_helpers::last_query_info(&rs).await.destination,
                QueryDestination::ReadysetShallow(_)
            )
        {
            cached = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        cached,
        "read before swapping view names never came from the cache"
    );

    // Swap the names: api.plain_v now reads the RLS-active api.todos.
    upstream
        .simple_query(
            "BEGIN; \
             ALTER VIEW api.plain_v RENAME TO plain_old; \
             ALTER VIEW api.rls_v RENAME TO plain_v; \
             COMMIT",
        )
        .await
        .expect("swap view names");

    // Poll until bob's own row is served from the scoped cache.
    let mut cached = false;
    for _ in 0..40 {
        if try_read_owner_ids(&rs, proto, query).await.ok() == Some(vec!["bob".to_string()])
            && matches!(
                psql_helpers::last_query_info(&rs).await.destination,
                QueryDestination::ReadysetShallow(_)
            )
        {
            cached = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        cached,
        "bob's scoped read after swapping view names never came from the cache"
    );

    set_sub_claim(&rs, proto, "alice").await;
    assert_owner_ids_cached(&rs, proto, query, &["alice", "alice"], "alice after rename").await;

    shutdown_tx.shutdown().await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_view_renamed_swap_simple() {
    run_view_renamed_swap(Protocol::Simple).await;
}

#[test]
#[tags(serial)]
#[upstream(postgres, 15)]
async fn pg_rls_shallow_cache_view_renamed_swap_extended() {
    run_view_renamed_swap(Protocol::Extended).await;
}
