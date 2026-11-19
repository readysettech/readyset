//! `SET` handling: deciding what a session-level `SET` means for Readyset, and recording the
//! changes in Readyset's copy of the session state once the upstream accepts them.
//!
//! Both protocols route here. A `SET` the adapter accepts is forwarded upstream so the session
//! there stays authoritative; what varies is whether Readyset can model the change, and whether
//! the adapter has to remember it for cache keying. A `SET` it does not support is rejected or
//! ignored per `unsupported_set_mode`, and never reaches the upstream at all.

use std::collections::BTreeSet;
use std::mem;
use std::sync::Arc;

use metrics::counter;
use readyset_client_metrics::QueryExecutionEvent;
use readyset_data::encoding::Encoding;
use readyset_errors::{ReadySetError, ReadySetResult};
use readyset_sql::ast::{
    Literal, PostgresParameterScope, SessionAuthorizationValue, SetSessionAuthorization,
    SetStatement, SqlIdentifier,
};
use readyset_sql::{Dialect, DialectDisplay};
use readyset_util::SizeOf;
use tracing::{debug, error, trace, warn};

use super::noria_connector::NoriaConnector;
use super::routing::ProxyState;
use super::{Backend, BackendConnectors, BackendSettings, BackendState, UnsupportedSetMode};
use crate::query_handler::{
    Hold, SessionTimezone, SetBehavior, UpstreamSetRewrite, WAIT_ON_READ_SETTING,
    WAIT_ON_WRITE_SETTING, WaitOnWrite, WaitOnWriteSet, split_wait_on_write,
};
use crate::session_context::{SessionContext, SetSessionEffect};
use crate::session_mutation::SessionMutationTemplate;
use crate::{QueryHandler, UpstreamDatabase};

/// Changes a `SET` makes to Readyset's copy of the upstream session's state. Apply them only after
/// the upstream accepts the statement.
#[derive(Debug, Default, Clone)]
pub(super) struct PendingSetState {
    autocommit: Option<bool>,
    search_path: Option<Vec<SqlIdentifier>>,
    timezone: Option<SessionTimezone>,
    results_collation: Option<u16>,
    results_encoding: Option<Encoding>,
    client_encoding: Option<Encoding>,
    session_vars: Vec<(String, Option<Literal>)>,
    wait_on_write: Option<WaitOnWriteSet>,
}

impl PendingSetState {
    fn new(behavior: SetBehavior) -> Self {
        let SetBehavior {
            unsupported,
            set_autocommit,
            set_search_path,
            set_results_collation,
            set_results_encoding,
            set_client_encoding,
            set_session_vars,
            set_timezone,
            set_wait_on_write,
            ..
        } = behavior;
        Self {
            autocommit: set_autocommit,
            search_path: set_search_path,
            // The handler records `set_timezone` even for non-UTC values so a future eval-side fix
            // can read it unchanged. Only a UTC-equivalent zone is applied. Cached results are
            // UTC wall-clock times, so another zone would silently localize them.
            timezone: set_timezone.filter(|_| !unsupported),
            results_collation: set_results_collation,
            results_encoding: set_results_encoding,
            client_encoding: set_client_encoding,
            session_vars: set_session_vars,
            wait_on_write: set_wait_on_write,
        }
    }

    fn apply(self, noria: &mut NoriaConnector) {
        if let Some(search_path) = self.search_path {
            trace!(?search_path, "Setting search_path");
            noria.set_schema_search_path(search_path);
        }
        if let Some(tz) = self.timezone {
            trace!(?tz, "Setting timezone");
            noria.set_timezone(tz);
        }
        if let Some(collation) = self.results_collation {
            trace!(collation, "Setting results_collation");
            noria.set_results_collation(collation);
        }
        if let Some(encoding) = self.results_encoding {
            trace!(?encoding, "Setting results_encoding");
            noria.set_results_encoding(encoding);
        }
        if let Some(encoding) = self.client_encoding {
            trace!(?encoding, "Setting client_encoding");
            noria.set_client_encoding(encoding);
        }
        for (name, value) in self.session_vars {
            trace!(%name, ?value, "Setting session variable");
            noria.set_session_var(&name, value);
        }
    }
}

/// Names of the session settings a transaction changed. A rollback reverts them upstream, so
/// Readyset reads them back before the next statement. The end of the transaction reverts
/// transaction-local settings, so Readyset reads those back after a commit too. Also the write
/// hold limit, which Readyset keeps itself under the same rules.
#[derive(Debug, Default)]
pub(super) struct TransactionSettings {
    /// Settings the open transaction changed.
    changed: BTreeSet<String>,
    /// Settings to read back from upstream when the open transaction ends.
    local: BTreeSet<String>,
    /// Settings to read back from upstream before the next statement.
    reread: BTreeSet<String>,
    /// Whether Readyset's copy of the session variables should return to the values the session
    /// started with before the next statement.
    reset_session_vars: bool,
    wait_on_write: WaitOnWriteLimit,
}

/// How the session waits for its committed writes. Readyset keeps it for every upstream, under
/// the rules of a Postgres setting: a change a transaction makes is undone if the transaction
/// rolls back, and a transaction-local change lasts until the transaction ends.
#[derive(Debug, Default, Clone, Copy)]
struct WaitOnWriteLimit {
    /// The wait the deployment was started with.
    default: Option<Hold>,
    /// The wait outside a transaction.
    session: Option<Hold>,
    /// A change the open transaction made, which a commit keeps.
    trx: Option<Option<Hold>>,
    /// A transaction-local change, which lasts until the open transaction ends.
    local: Option<Option<Hold>>,
    /// Whether a `SET` or a reset left the session waiting for nothing since
    /// [`TransactionSettings::take_stopped_waiting`] last ran.
    stopped: bool,
}

impl WaitOnWriteLimit {
    fn current(&self) -> Option<Hold> {
        self.local.or(self.trx).unwrap_or(self.session)
    }

    fn set(&mut self, change: WaitOnWriteSet, in_trx: bool) {
        let limit = match change.wait {
            WaitOnWrite::Default => self.default,
            WaitOnWrite::Limit(hold) => hold,
        };
        match (change.local, in_trx) {
            (true, true) => self.local = Some(limit),
            // Outside a transaction, a transaction-local change has no effect.
            (true, false) => return,
            // A session change replaces a transaction-local one.
            (false, true) => {
                self.trx = Some(limit);
                self.local = None;
            }
            (false, false) => self.session = limit,
        }
        self.stopped |= self.current().is_none();
    }

    fn end_transaction(&mut self, committed: bool) {
        if let Some(limit) = self.trx.take()
            && committed
        {
            self.session = limit;
        }
        self.local = None;
    }
}

impl TransactionSettings {
    /// Settings that hold committed writes for `wait_on_write` unless the session sets its own
    /// limit.
    pub(super) fn new(wait_on_write: Option<Hold>) -> Self {
        Self {
            wait_on_write: WaitOnWriteLimit {
                default: wait_on_write,
                session: wait_on_write,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// How the session waits for its committed writes, if at all.
    pub(super) fn wait_on_write(&self) -> Option<Hold> {
        self.wait_on_write.current()
    }

    /// Apply a `SET` of the write hold limit.
    pub(super) fn set_wait_on_write(&mut self, proxy_state: ProxyState, change: WaitOnWriteSet) {
        self.wait_on_write.set(change, proxy_state.in_transaction());
    }

    /// The session was reset, as by `COM_RESET_CONNECTION` or a change of user, so the write
    /// hold limit returns to the deployment's.
    pub(super) fn reset_wait_on_write(&mut self) {
        let default = self.wait_on_write.default;
        self.wait_on_write = WaitOnWriteLimit {
            default,
            session: default,
            stopped: self.wait_on_write.stopped || default.is_none(),
            ..Default::default()
        };
    }

    /// Whether a `SET` or a reset left the session waiting for nothing since the last call. The
    /// end of a transaction that set its own wait does not count.
    pub(super) fn take_stopped_waiting(&mut self) -> bool {
        mem::take(&mut self.wait_on_write.stopped)
    }

    /// Note that an open transaction changed the setting `set` changes.
    pub(super) fn record<H>(&mut self, proxy_state: ProxyState, set: &SetStatement)
    where
        H: QueryHandler,
    {
        // Readyset keeps the write hold limit itself, so it is never read back.
        if proxy_state.in_transaction()
            && let Some(name) = H::setting_reverted_by_rollback(set)
            && !name.eq_ignore_ascii_case(WAIT_ON_WRITE_SETTING)
            && !name.eq_ignore_ascii_case(WAIT_ON_READ_SETTING)
        {
            self.changed.insert(name);
        }
        if let Some(name) = H::setting_reverted_at_transaction_end(set) {
            // Outside a transaction, a transaction-local change has no effect upstream.
            if proxy_state.in_transaction() {
                self.local.insert(name);
            } else {
                self.reread.insert(name);
            }
        }
    }

    /// Note that an open transaction changed the settings a `set_config(...)` batch sets.
    pub(super) fn record_set_config(
        &mut self,
        proxy_state: ProxyState,
        template: &SessionMutationTemplate,
    ) {
        if proxy_state.in_transaction() {
            let SessionMutationTemplate::SetConfig(calls) = template;
            self.changed
                .extend(calls.iter().map(|call| call.guc_name.to_ascii_lowercase()));
        }
    }

    /// Note that an open transaction ran `RESET ALL`, which changes the settings `session` holds.
    /// Call this before `session` is reset.
    pub(super) fn record_reset_all(&mut self, proxy_state: ProxyState, session: &SessionContext) {
        if proxy_state.in_transaction() {
            self.changed.extend(session.setting_names());
        }
    }

    /// Note that `RESET ALL` or `DISCARD ALL` reset the settings Readyset keeps outside the
    /// `SessionContext`, so they should be read back from upstream before the next statement, and
    /// the session variables and the write hold limit should return to the values the session
    /// started with.
    pub(super) fn record_reset<H>(&mut self, proxy_state: ProxyState)
    where
        H: QueryHandler,
    {
        let names = H::settings_reset_by_reset_all()
            .iter()
            .map(|&name| name.to_owned());
        self.reread.extend(names);
        self.reset_session_vars = true;
        let default = WaitOnWriteSet {
            wait: WaitOnWrite::Default,
            local: false,
        };
        self.set_wait_on_write(proxy_state, default);
    }

    /// The open transaction committed and keeps the settings it changed, except the
    /// transaction-local ones, which should be read back from upstream.
    pub(super) fn commit(&mut self) {
        self.changed.clear();
        self.reread.append(&mut self.local);
        self.wait_on_write.end_transaction(true);
    }

    /// The open transaction rolled back, so the settings it changed should be read back from
    /// upstream.
    pub(super) fn rollback(&mut self) {
        self.reread.append(&mut self.changed);
        self.reread.append(&mut self.local);
        self.wait_on_write.end_transaction(false);
    }

    /// The open transaction rolled back to a savepoint, so the settings it changed should be read
    /// back from upstream. They stay recorded, since the transaction can still roll back. A value
    /// read back inside a transaction can be transaction-local, so they are read back again when
    /// the transaction ends.
    pub(super) fn rollback_to_savepoint(&mut self) {
        self.local.extend(self.changed.iter().cloned());
        self.reread.extend(self.local.iter().cloned());
    }
}

impl<DB, Handler> Backend<DB, Handler>
where
    DB: 'static + UpstreamDatabase,
    DB::CacheEntry: SizeOf,
    Handler: 'static + QueryHandler,
{
    /// Return the effect of `set` on Readyset, with variables set to their default resolved to the
    /// upstream's default values.
    fn set_behavior(
        connectors: &BackendConnectors<DB>,
        state: &BackendState<DB>,
        set: &SetStatement,
    ) -> SetBehavior {
        let mut behavior = match split_wait_on_write(set) {
            Some((change, rest)) => Self::wait_on_write_behavior(change, rest),
            None => Handler::handle_set_statement(set),
        };
        // A variable set to its default takes the upstream's default value for the session.
        let mut defaults = None;
        for (name, value) in &mut behavior.set_session_vars {
            if value.is_none() {
                *value = defaults
                    .get_or_insert_with(|| Self::session_defaults(connectors, state))
                    .get(name)
                    .cloned();
            }
        }
        let set_values = behavior
            .set_session_vars
            .iter()
            .filter_map(|(name, value)| Some((name.clone(), value.clone()?)))
            .collect();
        behavior.unsupported |= Handler::unsupported_session_vars(&set_values);
        behavior
    }

    /// The effect of a `SET` that assigns the write hold limit, which Readyset handles itself:
    /// `change` to the limit, if valid, and the `rest` of the statement, which the handler
    /// handles.
    fn wait_on_write_behavior(
        change: Option<WaitOnWriteSet>,
        rest: Option<SetStatement>,
    ) -> SetBehavior {
        let mut behavior = match &rest {
            Some(rest) => Handler::handle_set_statement(rest),
            None => SetBehavior::default().upstream_rewrite(UpstreamSetRewrite::Skip),
        };
        // Only a MySQL statement assigns more than one variable.
        if let Some(rest) = rest
            && behavior.upstream_rewrite == UpstreamSetRewrite::ProxyVerbatim
        {
            let rest = rest.display(Dialect::MySQL).to_string();
            behavior.upstream_rewrite = UpstreamSetRewrite::Rewrite(rest);
        }
        match change {
            Some(change) => behavior.set_wait_on_write = Some(change),
            None => behavior.unsupported = true,
        }
        behavior
    }

    /// Handles a parsed set statement by deferring to `Handler::handle_set_statement` and
    /// respecting `BackendSettings::unsupported_set_mode`.
    ///
    /// - If upstream exists, valid set statements are forwarded to it.
    /// - If no upstream is present, statements are typically ignored.
    /// - Disallowed set statements always produce an error.
    ///
    /// The caller passes the returned [`PendingSetState`] to [`Self::apply_set`] after the
    /// statement succeeds.
    pub(super) fn handle_set(
        connectors: &BackendConnectors<DB>,
        settings: &BackendSettings,
        state: &mut BackendState<DB>,
        query: &str,
        set: &SetStatement,
        event: &mut QueryExecutionEvent,
    ) -> ReadySetResult<(UpstreamSetRewrite, PendingSetState)> {
        let mut behavior = Self::set_behavior(connectors, state, set);
        let unsupported = behavior.unsupported;

        // A compound SET like `SET autocommit=0, unknown_var=1` is rejected as a whole in Error
        // mode, so its autocommit change is never applied. This matches MySQL's all-or-nothing SET
        // semantics.
        if unsupported {
            // Readyset keeps the write hold limit itself, so a value it cannot use is an error
            // in every mode, and the session stays as it is.
            if let Some((None, _)) = split_wait_on_write(set) {
                return Err(ReadySetError::InvalidQuery(format!(
                    "{WAIT_ON_WRITE_SETTING} and {WAIT_ON_READ_SETTING} take a whole number of \
                     milliseconds or DEFAULT"
                )));
            }
            match settings.unsupported_set_mode {
                UnsupportedSetMode::Error => {
                    let e = ReadySetError::SetDisallowed {
                        statement: query.to_string(),
                    };
                    if connectors.upstream.is_some() {
                        event.set_noria_error(&e);
                    }
                    error!(
                        set = %set.display(settings.dialect),
                        "received unsupported SET statement."
                    );
                    return Err(e);
                }
                UnsupportedSetMode::Proxy => {
                    warn!(
                        set = %set.display(settings.dialect),
                        "received unsupported SET statement."
                    );
                    state.proxy_state = ProxyState::ProxyAlways;
                }
                UnsupportedSetMode::Allow => {}
            }
        }
        let upstream_rewrite = mem::take(&mut behavior.upstream_rewrite);
        Ok((upstream_rewrite, PendingSetState::new(behavior)))
    }

    /// Apply a `SET` that the upstream accepted to Readyset's copy of the session state. The
    /// SessionContext gets the settings, role and session authorization the RLS shallow cache keys
    /// on.
    pub(super) fn apply_set(
        pending: PendingSetState,
        noria: &mut NoriaConnector,
        session: Option<&SessionContext>,
        settings: &BackendSettings,
        state: &mut BackendState<DB>,
        set: &SetStatement,
    ) {
        if let Some(enabled) = pending.autocommit {
            state.write_tracker.on_set_autocommit(enabled);
            let prev = state.proxy_state;
            state.proxy_state.set_autocommit(enabled);
            if state.proxy_state != prev {
                // `SET autocommit=1` from a transactional state does an implicit COMMIT;
                // refresh `last_write_at` so any RYW window fires from now.
                if enabled && matches!(prev, ProxyState::InTransaction | ProxyState::AutocommitOff)
                {
                    state.write_tracker.on_commit();
                }
                if matches!(state.proxy_state, ProxyState::AutocommitOff) {
                    // Leaving autocommit mode starts an implicit transaction, as BEGIN does.
                    if !prev.in_transaction_or_implicit() {
                        state.write_tracker.on_start_transaction();
                    }
                    debug!(
                        set = %set.display(settings.dialect),
                        "Autocommit disabled; all queries will be proxied upstream"
                    );
                    counter!(metric::SET_AUTOCOMMIT_DISABLED).increment(1);
                } else if matches!(prev, ProxyState::AutocommitOff) {
                    debug!(
                        set = %set.display(settings.dialect),
                        "Autocommit re-enabled"
                    );
                    counter!(metric::SET_AUTOCOMMIT_ENABLED).increment(1);
                }
            }
        }
        if let Some(change) = pending.wait_on_write {
            (state.transaction_settings).set_wait_on_write(state.proxy_state, change);
        }
        pending.apply(noria);
        let Some(session) = session else {
            return;
        };
        let policy_registry = state.policy_registry.as_ref();
        match set {
            SetStatement::SessionAuthorization(auth) => {
                Self::mirror_session_authorization(session, policy_registry, auth)
            }
            _ => {
                if let SetSessionEffect::RoleSet { role, scope } = session.apply_set_statement(set)
                {
                    let bypass =
                        policy_registry.is_some_and(|reg| reg.bypass_rls_for_role(role.as_str()));
                    let local = matches!(scope, Some(PostgresParameterScope::Local));
                    session.set_effective_role_scoped(role, bypass, local);
                }
            }
        }
    }

    /// Read back from upstream the settings a rolled-back transaction reverted or a `RESET ALL` or
    /// `DISCARD ALL` reset, and apply them to Readyset's copy of the session state. If that fails,
    /// the copy can't be trusted, so RLS reads go upstream and the session proxies all queries.
    pub(super) async fn reread_settings(
        connectors: &mut BackendConnectors<DB>,
        settings: &BackendSettings,
        state: &mut BackendState<DB>,
    ) {
        if mem::take(&mut state.transaction_settings.reset_session_vars) {
            let defaults = Self::session_defaults(connectors, state);
            connectors.noria.extend_session_vars(defaults);
        }
        if state.transaction_settings.reread.is_empty() {
            return;
        }
        let names = mem::take(&mut state.transaction_settings.reread);
        let Some(upstream) = connectors.upstream.as_mut() else {
            return;
        };
        match upstream.current_settings(names).await {
            Ok(sets) => {
                for set in sets {
                    let pending = PendingSetState::new(Self::set_behavior(connectors, state, &set));
                    Self::apply_set(
                        pending,
                        &mut connectors.noria,
                        connectors.session.as_deref(),
                        settings,
                        state,
                        &set,
                    );
                }
            }
            Err(error) => {
                debug!(%error, "Failed to read session settings back from upstream");
                if let Some(session) = connectors.session.as_ref() {
                    session.mark_session_untrusted();
                }
                state.proxy_state = ProxyState::ProxyAlways;
            }
        }
    }

    /// Mirror a `SET [LOCAL] SESSION AUTHORIZATION` into the session context,
    /// called only after upstream accepted the statement.
    ///
    /// A session-scope change (`local = false`) resolves to a concrete identity
    /// -- `DEFAULT` (and `RESET SESSION AUTHORIZATION`) to the startup user, a
    /// named user directly -- with `bypass_rls` resolved against the policy
    /// registry, and updates the mirror so later reads partition by it. A
    /// transaction-local change (`local = true`) reverts at the transaction
    /// boundary, which the mirror cannot model for `session_user`, so it fails
    /// closed (transaction-scoped) until `COMMIT` / `ROLLBACK`.
    pub(super) fn mirror_session_authorization(
        session: &SessionContext,
        policy_registry: Option<&Arc<readyset_rls::PolicyRegistry>>,
        auth: &SetSessionAuthorization,
    ) {
        if auth.local {
            session.mark_transaction_untrusted();
            return;
        }
        let role = match &auth.value {
            SessionAuthorizationValue::Default => session.startup_user.clone(),
            SessionAuthorizationValue::User(user) => user.clone(),
        };
        let bypass = policy_registry.is_some_and(|reg| reg.bypass_rls_for_role(role.as_str()));
        session.apply_session_authorization(role, bypass);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query_handler::WaitOn;

    fn wait(millis: u64, local: bool) -> WaitOnWriteSet {
        wait_on(millis, local, WaitOn::Write)
    }

    fn wait_on(millis: u64, local: bool, on: WaitOn) -> WaitOnWriteSet {
        WaitOnWriteSet {
            wait: WaitOnWrite::Limit(Hold::from_millis(millis, on)),
            local,
        }
    }

    #[test]
    fn wait_on_write_follows_the_transaction() {
        let ms = |millis| Hold::from_millis(millis, WaitOn::Write);
        let mut settings = TransactionSettings::new(ms(100));
        assert_eq!(settings.wait_on_write(), ms(100));

        // A change in a transaction that rolls back is undone.
        settings.set_wait_on_write(ProxyState::InTransaction, wait(200, false));
        assert_eq!(settings.wait_on_write(), ms(200));
        settings.rollback();
        assert_eq!(settings.wait_on_write(), ms(100));

        // A transaction-local change lasts until the transaction ends; a session change in the
        // same transaction outlives it.
        settings.set_wait_on_write(ProxyState::InTransaction, wait(300, false));
        settings.set_wait_on_write(ProxyState::InTransaction, wait(400, true));
        assert_eq!(settings.wait_on_write(), ms(400));
        settings.commit();
        assert_eq!(settings.wait_on_write(), ms(300));

        // Outside a transaction, a transaction-local change has no effect, and 0 holds nothing.
        settings.set_wait_on_write(ProxyState::Fallback, wait(500, true));
        assert_eq!(settings.wait_on_write(), ms(300));
        settings.set_wait_on_write(ProxyState::Fallback, wait(0, false));
        assert_eq!(settings.wait_on_write(), None);

        // A reset session returns to the deployment's limit.
        settings.reset_wait_on_write();
        assert_eq!(settings.wait_on_write(), ms(100));
    }

    #[test]
    fn the_last_wait_set_replaces_the_other() {
        let read = Hold::from_millis(100, WaitOn::Read);
        let mut settings = TransactionSettings::new(read);

        settings.set_wait_on_write(ProxyState::Fallback, wait(200, false));
        assert_eq!(
            settings.wait_on_write(),
            Hold::from_millis(200, WaitOn::Write)
        );
        settings.set_wait_on_write(ProxyState::InTransaction, wait_on(300, true, WaitOn::Read));
        assert_eq!(
            settings.wait_on_write(),
            Hold::from_millis(300, WaitOn::Read)
        );
        settings.commit();
        assert_eq!(
            settings.wait_on_write(),
            Hold::from_millis(200, WaitOn::Write)
        );
        settings.set_wait_on_write(ProxyState::Fallback, wait_on(0, false, WaitOn::Read));
        assert_eq!(settings.wait_on_write(), None);
        settings.reset_wait_on_write();
        assert_eq!(settings.wait_on_write(), read);
    }

    #[test]
    fn only_a_set_or_a_reset_stops_the_wait() {
        let mut settings = TransactionSettings::new(None);
        settings.set_wait_on_write(ProxyState::InTransaction, wait(300, true));
        settings.commit();
        assert!(!settings.take_stopped_waiting());

        // A transaction-local change outside a transaction is ignored.
        settings.set_wait_on_write(ProxyState::Fallback, wait(300, true));
        assert!(!settings.take_stopped_waiting());

        settings.set_wait_on_write(ProxyState::Fallback, wait(300, false));
        settings.set_wait_on_write(ProxyState::Fallback, wait(0, false));
        assert!(settings.take_stopped_waiting());
        assert!(!settings.take_stopped_waiting());

        settings.set_wait_on_write(ProxyState::Fallback, wait(300, false));
        settings.reset_wait_on_write();
        assert!(settings.take_stopped_waiting());
    }

    /// Reset an untrusted session that has claims set inside a transaction, as `RESET ALL` does.
    fn reset_all_untrusted_session() -> (TransactionSettings, Arc<SessionContext>) {
        let session = SessionContext::new("alice".into());
        session.set_session_guc("request.jwt.claims", r#"{"sub":"bob"}"#);
        session.mark_session_untrusted();
        let mut settings = TransactionSettings::default();
        settings.record_reset_all(ProxyState::InTransaction, &session);
        session.reset_all();
        assert!(session.is_session_untrusted());
        (settings, session)
    }

    #[test]
    fn rolled_back_reset_all_rereads_settings() {
        let (mut settings, session) = reset_all_untrusted_session();
        settings.rollback();
        assert!(settings.reread.contains("request.jwt.claims"));
        assert!(session.is_session_untrusted());
    }

    #[test]
    fn reset_all_rolled_back_to_savepoint_rereads_settings() {
        let (mut settings, session) = reset_all_untrusted_session();
        settings.rollback_to_savepoint();
        assert!(settings.reread.contains("request.jwt.claims"));
        assert!(session.is_session_untrusted());
    }

    #[test]
    fn committed_reset_all_rereads_nothing() {
        let (mut settings, session) = reset_all_untrusted_session();
        settings.commit();
        settings.rollback();
        assert!(settings.reread.is_empty());
        assert!(session.is_session_untrusted());
    }

    #[test]
    fn committed_local_setting_is_reread() {
        let mut settings = TransactionSettings::default();
        settings.local.insert("search_path".to_owned());
        settings.commit();
        assert!(settings.reread.contains("search_path"));
        assert!(settings.local.is_empty());
    }

    #[test]
    fn rolled_back_local_setting_is_reread() {
        let mut settings = TransactionSettings::default();
        settings.local.insert("search_path".to_owned());
        settings.rollback();
        assert!(settings.reread.contains("search_path"));
        assert!(settings.local.is_empty());
    }

    #[test]
    fn setting_rolled_back_to_savepoint_is_reread_after_commit() {
        let mut settings = TransactionSettings::default();
        settings.changed.insert("role".to_owned());
        settings.rollback_to_savepoint();
        assert!(settings.reread.contains("role"));
        settings.reread.clear();
        settings.commit();
        assert!(settings.reread.contains("role"));
    }

    #[test]
    fn local_setting_rolled_back_to_savepoint_stays_recorded() {
        let mut settings = TransactionSettings::default();
        settings.local.insert("search_path".to_owned());
        settings.rollback_to_savepoint();
        assert!(settings.reread.contains("search_path"));
        assert!(settings.local.contains("search_path"));
    }
}
