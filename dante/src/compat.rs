//! Compatibility rules: tag-based rules and custom predicates.
//!
//! The compatibility system prevents conflicting patterns from being
//! combined in the same query.

use std::collections::HashSet;

use crate::constraint::{Constraint, DialectSupport, ScalarFn};
use crate::var::VarId;

/// A rule that declares when constraint sets are incompatible.
#[derive(Debug, Clone)]
pub struct CompatibilityRule {
    /// Stable identifier for the rule. Use this to look the rule up in
    /// tests instead of relying on its position in `default_rules()`.
    pub name: &'static str,
    /// The condition that triggers incompatibility.
    pub condition: CompatCondition,
    /// Human-readable reason for the incompatibility.
    pub reason: &'static str,
}

/// What condition makes a constraint set incompatible.
#[derive(Debug, Clone)]
pub enum CompatCondition {
    /// Two tags cannot coexist in the same recipe.
    TagConflict(&'static str, &'static str),
    /// A specific tag must not be present.
    TagPresent(&'static str),
    /// A tag can appear at most N times in a recipe.
    MaxOccurrences(&'static str, usize),
    /// Custom predicate over the full constraint set.
    /// Returns true if the constraint set is INCOMPATIBLE (should be rejected).
    Custom(fn(&[Constraint]) -> bool),
}

/// Filter for selecting patterns from the registry.
#[derive(Debug, Clone, Default)]
pub struct SelectionFilter {
    /// Tags that must be present on the pattern.
    pub required_tags: Vec<&'static str>,
    /// Tags that must NOT be present on the pattern.
    pub excluded_tags: Vec<&'static str>,
    /// When non-empty, the names a primary pattern must be one of. Composition partners are
    /// drawn without it.
    pub only_patterns: Vec<String>,
    /// Maximum allowed `min_depth` for a pattern. `None` means unlimited.
    pub max_depth: Option<usize>,
    /// If set, only patterns whose `dialect_support` exactly matches this
    /// value are eligible. `None` (the default) permits any dialect support.
    ///
    /// This is a targeted-testing axis, parallel to tags but separate from
    /// the swarm universe. It lets a user target e.g. only MySqlOnly patterns
    /// without polluting the swarm coin universe with dialect strings.
    pub dialect_support: Option<DialectSupport>,
}

impl SelectionFilter {
    /// Check if a pattern passes this filter.
    pub fn matches(&self, tags: &[&'static str], min_depth: usize) -> bool {
        for req in &self.required_tags {
            if !tags.contains(req) {
                return false;
            }
        }
        for exc in &self.excluded_tags {
            if tags.contains(exc) {
                return false;
            }
        }
        if let Some(max) = self.max_depth
            && min_depth > max
        {
            return false;
        }
        true
    }
}

impl CompatibilityRule {
    /// Check if the given constraint set violates this rule.
    /// Returns true if incompatible (i.e., the set should be rejected).
    pub fn is_violated(&self, constraints: &[Constraint], tags: &[&str]) -> bool {
        match &self.condition {
            CompatCondition::TagConflict(a, b) => tags.contains(a) && tags.contains(b),
            CompatCondition::TagPresent(tag) => tags.contains(tag),
            CompatCondition::MaxOccurrences(tag, max) => {
                let count = tags.iter().filter(|t| *t == tag).count();
                count > *max
            }
            CompatCondition::Custom(pred) => pred(constraints),
        }
    }
}

/// Check if any constraint in the set (non-recursively) matches a predicate.
pub fn has_constraint(constraints: &[Constraint], pred: fn(&Constraint) -> bool) -> bool {
    constraints.iter().any(pred)
}

/// True for any projection constraint that collapses the whole input to one
/// row per group (or one row overall, absent a `GroupBy`): `ProjectAggregate`
/// and `ProjectArrayToStringAgg` (`array_to_string(array_agg(...), ...)`).
/// Aggregate-awareness rules must treat both alike, or the ones that only
/// check for `ProjectAggregate` let `ProjectArrayToStringAgg` compose with
/// ungrouped projections that Postgres rejects (42803).
fn is_aggregate_projection(c: &Constraint) -> bool {
    matches!(
        c,
        Constraint::ProjectAggregate { .. } | Constraint::ProjectArrayToStringAgg { .. }
    )
}

/// True for any constraint that the compound-SELECT outer scope can't host.
/// `CompoundSelect` is a complete query shape; only `OrderBy` / `Limit` and
/// schema/unification metadata are valid alongside it at the outer level.
///
/// Exhaustive match over [`Constraint`] (no `_` arm) so adding a new variant
/// forces an explicit decision. **Adding a new `Constraint` variant?**
/// Update this match.
fn forbids_compound_compose(c: &Constraint) -> bool {
    match c {
        // OK alongside a CompoundSelect at outer level.
        Constraint::CompoundSelect { .. }
        | Constraint::OrderBy { .. }
        | Constraint::Limit { .. }
        | Constraint::BaseTable(_)
        | Constraint::AliasOf { .. }
        | Constraint::ColumnExists { .. }
        | Constraint::ColumnTypeClass { .. }
        | Constraint::TypeCompatible(_, _)
        | Constraint::Eq(_, _)
        | Constraint::SameColumnEq(_, _)
        | Constraint::NotEq(_, _) => false,
        // Anything else is a structural/projection/filter that would need a
        // wrapper SELECT around the compound, which we don't emit.
        Constraint::From(_)
        | Constraint::Join { .. }
        | Constraint::ProjectColumn { .. }
        | Constraint::ProjectAggregate { .. }
        | Constraint::ProjectArrayToStringAgg { .. }
        | Constraint::ProjectFunction { .. }
        | Constraint::ProjectBinaryOp { .. }
        | Constraint::ProjectCast { .. }
        | Constraint::WhereLookupBinaryOp { .. }
        | Constraint::ProjectLiteral { .. }
        | Constraint::SubqueryExpr { .. }
        | Constraint::SubqueryRelation { .. }
        | Constraint::ValuesRelation { .. }
        | Constraint::Or(_, _)
        | Constraint::WhereParam { .. }
        | Constraint::WhereInParam { .. }
        | Constraint::WhereRangeParam { .. }
        | Constraint::WhereLike { .. }
        | Constraint::WhereIsNull { .. }
        | Constraint::WhereBetweenParam { .. }
        | Constraint::WhereColumnCompare { .. }
        | Constraint::WhereOr { .. }
        | Constraint::GroupBy { .. }
        | Constraint::Having { .. }
        | Constraint::HavingKeyFilter { .. }
        | Constraint::Distinct
        | Constraint::WindowFunction { .. }
        // WhereLiteralEq is a structural WHERE constraint; it can't appear
        // alongside CompoundSelect at the outer level.
        | Constraint::WhereLiteralEq { .. }
        | Constraint::JoinUsing { .. } => true,
        // Examples are oracle-only metadata; they don't block compound composition.
        Constraint::Example { .. } => false,
        // ColumnUniqueNotNull is a schema-level constraint, not structural.
        Constraint::ColumnUniqueNotNull { .. } => false,
    }
}

/// Check if any subquery or CTE nested within these constraints
/// contains a constraint matching the predicate. Recurses into all nested scopes.
pub fn any_nested_contains(constraints: &[Constraint], pred: fn(&Constraint) -> bool) -> bool {
    for c in constraints {
        if let Constraint::SubqueryExpr {
            constraints: inner, ..
        }
        | Constraint::SubqueryRelation {
            constraints: inner, ..
        } = c
            && (inner.iter().any(pred) || any_nested_contains(inner, pred))
        {
            return true;
        }
    }
    false
}

/// Check if any top-level constraint is a SubqueryExpr/SubqueryRelation whose
/// inner constraints match the predicate. One level of nesting only.
pub fn has_subquery_containing(
    constraints: &[Constraint],
    pred: fn(&[Constraint]) -> bool,
) -> bool {
    for c in constraints {
        if let Constraint::SubqueryExpr {
            constraints: inner, ..
        }
        | Constraint::SubqueryRelation {
            constraints: inner, ..
        } = c
            && pred(inner)
        {
            return true;
        }
    }
    false
}

/// Count occurrences of constraints matching a predicate.
pub fn count_constraints(constraints: &[Constraint], pred: fn(&Constraint) -> bool) -> usize {
    constraints.iter().filter(|c| pred(c)).count()
}

// --- Default incompatibility rules ---

/// Returns the default set of incompatibility rules.
pub fn default_rules() -> Vec<CompatibilityRule> {
    vec![
        CompatibilityRule {
            name: "distinct_with_bare_aggregate",
            condition: CompatCondition::Custom(|constraints| {
                // Distinct + a bare aggregate (ProjectAggregate with no
                // corresponding GroupBy) is semantically dubious: the DB
                // would deduplicate the output of an aggregate that already
                // collapses all rows to one. Derived structurally so it
                // fires regardless of which tags the patterns carry.
                let has_distinct =
                    has_constraint(constraints, |c| matches!(c, Constraint::Distinct));
                if !has_distinct {
                    return false;
                }
                let has_aggregate = has_constraint(constraints, is_aggregate_projection);
                if !has_aggregate {
                    return false;
                }
                let has_group_by =
                    has_constraint(constraints, |c| matches!(c, Constraint::GroupBy { .. }));
                !has_group_by
            }),
            reason: "DISTINCT with bare aggregate (no GROUP BY) is semantically dubious",
        },
        CompatibilityRule {
            name: "max_subquery_nesting",
            condition: CompatCondition::MaxOccurrences("subquery", 2),
            reason: "limit subquery nesting depth to 2",
        },
        CompatibilityRule {
            name: "window_in_subquery",
            condition: CompatCondition::Custom(|constraints| {
                has_subquery_containing(constraints, |inner| {
                    has_constraint(inner, |c| matches!(c, Constraint::WindowFunction { .. }))
                })
            }),
            reason: "window functions not supported inside subqueries",
        },
        // Composition safety rules
        CompatibilityRule {
            name: "multiple_limits",
            condition: CompatCondition::Custom(|constraints| {
                count_constraints(constraints, |c| matches!(c, Constraint::Limit { .. })) > 1
            }),
            reason: "multiple LIMIT clauses",
        },
        CompatibilityRule {
            name: "aggregate_with_ungrouped_projection",
            condition: CompatCondition::Custom(|constraints| {
                // Reject if there are aggregate projections AND non-grouped
                // plain column projections. This catches composed queries like
                // SELECT COUNT(c1), c2 FROM t (without GROUP BY c2) which
                // are non-deterministic in MySQL and errors in Postgres.
                let has_aggregate = has_constraint(constraints, is_aggregate_projection);
                if !has_aggregate {
                    return false;
                }
                // Collect grouped column VarIds
                let grouped: std::collections::HashSet<VarId> = constraints
                    .iter()
                    .filter_map(|c| match c {
                        Constraint::GroupBy { col, .. } => Some(*col),
                        _ => None,
                    })
                    .collect();
                // Check if any non-aggregate projection references ungrouped columns
                constraints.iter().any(|c| match c {
                    Constraint::ProjectColumn { col, .. } => !grouped.contains(col),
                    Constraint::ProjectFunction { args, .. } => {
                        args.iter().any(|(col, _)| !grouped.contains(col))
                    }
                    Constraint::ProjectBinaryOp {
                        left_col,
                        right_col,
                        ..
                    } => !grouped.contains(left_col) || !grouped.contains(right_col),
                    Constraint::ProjectCast { col, .. } => !grouped.contains(col),
                    _ => false,
                })
            }),
            reason: "aggregate with non-grouped projected column",
        },
        CompatibilityRule {
            name: "aggregate_with_ungrouped_order_by",
            condition: CompatCondition::Custom(|constraints| {
                // The resolver orders an ungrouped aggregate by its aggregate expression, but
                // under GROUP BY it orders by the bare column, which must then be a grouping key.
                let grouped: HashSet<VarId> = constraints
                    .iter()
                    .filter_map(|c| match c {
                        Constraint::GroupBy { col, .. } => Some(*col),
                        _ => None,
                    })
                    .collect();
                let aggregated: HashSet<VarId> = constraints
                    .iter()
                    .filter_map(|c| match c {
                        Constraint::ProjectAggregate { col, .. }
                        | Constraint::ProjectArrayToStringAgg { col, .. } => Some(*col),
                        _ => None,
                    })
                    .collect();
                if grouped.is_empty() && aggregated.is_empty() {
                    return false;
                }
                let orderable = if grouped.is_empty() {
                    &aggregated
                } else {
                    &grouped
                };
                constraints.iter().any(|c| match c {
                    Constraint::OrderBy { col, .. } => !orderable.contains(col),
                    _ => false,
                })
            }),
            reason: "grouped or aggregated query ordered by a column that is neither grouped nor \
                     aggregated",
        },
        CompatibilityRule {
            name: "distinct_with_pg_json_projection",
            condition: CompatCondition::Custom(|constraints| {
                // DISTINCT compares rows, and Postgres has no equality operator for `json`
                // (unlike `jsonb`).
                has_constraint(constraints, |c| matches!(c, Constraint::Distinct))
                    && has_constraint(constraints, |c| {
                        matches!(
                            c,
                            Constraint::ProjectFunction {
                                function: ScalarFn::JsonBuildObject
                                    | ScalarFn::JsonBuildArray
                                    | ScalarFn::JsonStripNulls,
                                ..
                            }
                        )
                    })
            }),
            reason: "DISTINCT over a Postgres json projection, which has no equality operator",
        },
        CompatibilityRule {
            name: "max_cte_nesting",
            condition: CompatCondition::MaxOccurrences("cte", 2),
            reason: "limit CTE nesting depth to 2",
        },
        // Derived-relation sources (CTE alias, FROM-subquery alias) auto-expose
        // their inner projections as outer SELECT columns at resolve time  --
        // the resolver's `Cte` / `FromSubquery` arms synthesize outer column
        // refs from `inner_query.fields` rather than from outer
        // `ProjectColumn` constraints. This means the
        // "ungrouped projection with aggregate" rule above can't see the
        // exposed columns and won't catch a partner pattern that adds
        // aggregate constraints (`ProjectAggregate`, `ProjectArrayToStringAgg`,
        // `GroupBy`, `Having`, `HavingKeyFilter`). MySQL then rejects the
        // resolved query with
        // ERROR 42000 (1055): "Expression #N of SELECT list is not in GROUP BY"
        // or 1140: "In aggregated query without GROUP BY...".
        //
        // Reject any composition that mixes a derived-relation source with
        // aggregate-class constraints. Sole-aggregate uses (e.g.
        // `SELECT count(cte.c) FROM cte`) would be valid SQL but require
        // tracking which outer projections are aggregate-only at resolve
        // time; until that's modeled, the safer invariant is "derived
        // source ⇒ no aggregate".
        CompatibilityRule {
            name: "derived_source_with_aggregate",
            condition: CompatCondition::Custom(|constraints| {
                let has_derived_source = constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::SubqueryRelation { .. }));
                if !has_derived_source {
                    return false;
                }
                constraints.iter().any(|c| {
                    is_aggregate_projection(c)
                        || matches!(
                            c,
                            Constraint::GroupBy { .. }
                                | Constraint::Having { .. }
                                | Constraint::HavingKeyFilter { .. }
                        )
                })
            }),
            reason: "derived-relation source (CTE / FROM-subquery alias) auto-exposes inner \
                     projections that aren't tracked by the outer GROUP BY  -- composing with \
                     aggregate constraints produces queries MySQL rejects (only_full_group_by)",
        },
        // Hoisting patterns should not compose with each other.
        CompatibilityRule {
            name: "max_hoisting_per_query",
            condition: CompatCondition::MaxOccurrences("hoisting", 1),
            reason: "limit hoisting patterns to 1 per query",
        },
        // Window functions block the hoisting pass entirely.
        CompatibilityRule {
            name: "no_window_with_hoisting",
            condition: CompatCondition::TagConflict("hoisting", "window"),
            reason: "window functions block the hoisting pass",
        },
        CompatibilityRule {
            name: "max_loj_promotion_per_query",
            condition: CompatCondition::MaxOccurrences("loj_promotion", 1),
            reason: "limit LOJ promotion patterns to 1 per query",
        },
        CompatibilityRule {
            name: "no_loj_promotion_with_hoisting",
            condition: CompatCondition::TagConflict("loj_promotion", "hoisting"),
            reason: "LOJ promotion and hoisting patterns target different passes",
        },
        CompatibilityRule {
            name: "no_loj_promotion_with_subquery",
            condition: CompatCondition::TagConflict("loj_promotion", "subquery"),
            reason: "LOJ promotion pattern should stay simple for the optimizer",
        },
        // MySQL error 3065: ORDER BY columns must be in the SELECT list
        // when DISTINCT is used.
        CompatibilityRule {
            name: "distinct_with_unprojected_order_by",
            condition: CompatCondition::Custom(|constraints| {
                let has_distinct =
                    has_constraint(constraints, |c| matches!(c, Constraint::Distinct));
                if !has_distinct {
                    return false;
                }
                // Collect all projected column VarIds
                let projected: std::collections::HashSet<VarId> = constraints
                    .iter()
                    .filter_map(|c| match c {
                        Constraint::ProjectColumn { col, .. } => Some(*col),
                        _ => None,
                    })
                    .collect();
                // Check if any ORDER BY column is not projected
                constraints.iter().any(|c| match c {
                    Constraint::OrderBy { col, .. } => !projected.contains(col),
                    _ => false,
                })
            }),
            reason: "DISTINCT with ORDER BY on unprojected column (MySQL error 3065)",
        },
        // Compound patterns (UNION ALL, etc.) are complete query shapes that
        // cannot be composed with other patterns. Forbidden set is
        // `forbids_compound_compose` (exhaustive match) so it can't drift
        // as new variants are added.
        CompatibilityRule {
            name: "compound_select_no_compose",
            condition: CompatCondition::Custom(|constraints| {
                let has_compound = has_constraint(constraints, |c| {
                    matches!(c, Constraint::CompoundSelect { .. })
                });
                if !has_compound {
                    return false;
                }
                has_constraint(constraints, forbids_compound_compose)
            }),
            reason: "compound SELECT cannot be composed with other patterns",
        },
        // `HavingKeyFilter { col }` only makes sense when `col` is a
        // GROUP BY key  -- otherwise MySQL `only_full_group_by` rejects the
        // query at runtime. Reject the recipe at compose-time so the
        // failure is local to pattern composition rather than surfacing
        // as a remote MySQL error.
        CompatibilityRule {
            name: "having_key_filter_must_be_grouped",
            condition: CompatCondition::Custom(|constraints| {
                let group_by_cols: std::collections::HashSet<VarId> = constraints
                    .iter()
                    .filter_map(|c| match c {
                        Constraint::GroupBy { col, .. } => Some(*col),
                        _ => None,
                    })
                    .collect();
                constraints.iter().any(|c| match c {
                    Constraint::HavingKeyFilter { col, .. } => !group_by_cols.contains(col),
                    _ => false,
                })
            }),
            reason: "HavingKeyFilter requires its column to be a GROUP BY key",
        },
    ]
}

/// Returns incompatibility rules for Readyset deep-cache compatibility.
///
/// These rules reject query patterns that Readyset cannot deep-cache (i.e.,
/// queries that would fall back to shallow caching or upstream proxying).
/// Enable these when the goal is to maximize dataflow/reader-map coverage.
///
/// Known unsupported features for deep caching:
/// - Self-joins with same-column conditions (ENG-411)
/// - CROSS JOIN (no join condition for dataflow)
/// - DISTINCT combined with parameterized IN lists
/// - Window functions inside subqueries (already in default_rules)
pub fn readyset_compat_rules() -> Vec<CompatibilityRule> {
    vec![
        // Self-joins trigger problematic self-join detection (ENG-411).
        CompatibilityRule {
            name: "readyset_no_self_join",
            condition: CompatCondition::TagPresent("self_join"),
            reason: "Readyset: self-join not supported for deep caching",
        },
        // CROSS JOIN has no join condition, can't be represented in dataflow.
        CompatibilityRule {
            name: "readyset_no_cross_join",
            condition: CompatCondition::TagPresent("cross_join"),
            reason: "Readyset: cross join not supported for deep caching",
        },
        // DISTINCT + parameterized IN list triggers adapter rewrite error.
        CompatibilityRule {
            name: "readyset_no_distinct_in_param",
            condition: CompatCondition::Custom(|constraints| {
                let has_distinct =
                    has_constraint(constraints, |c| matches!(c, Constraint::Distinct));
                let has_in_param = has_constraint(constraints, |c| {
                    matches!(c, Constraint::WhereInParam { .. })
                });
                has_distinct && has_in_param
            }),
            reason: "Readyset: DISTINCT with parameterized IN list not supported",
        },
    ]
}

/// Check a constraint set against all provided rules.
/// Returns the first violated rule's reason, or None if all pass.
pub fn check_rules(
    rules: &[CompatibilityRule],
    constraints: &[Constraint],
    tags: &[&str],
) -> Option<&'static str> {
    for rule in rules {
        if rule.is_violated(constraints, tags) {
            return Some(rule.reason);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use readyset_sql::ast::OrderType;

    use super::*;
    use crate::constraint::{AggregateFn, SubqueryExprKind, WindowFn};

    #[test]
    fn tag_conflict_rejects_conflicting_tags() {
        let rule = CompatibilityRule {
            name: "test_tag_conflict",
            condition: CompatCondition::TagConflict("foo", "bar"),
            reason: "test conflict",
        };

        assert!(rule.is_violated(&[], &["foo", "bar"]));
        assert!(rule.is_violated(&[], &["baz", "foo", "bar"]));
        assert!(!rule.is_violated(&[], &["foo"]));
        assert!(!rule.is_violated(&[], &["bar"]));
        assert!(!rule.is_violated(&[], &[]));
    }

    #[test]
    fn max_occurrences_limits_tag_count() {
        let rule = CompatibilityRule {
            name: "test_max_occurrences",
            condition: CompatCondition::MaxOccurrences("subquery", 2),
            reason: "too many subqueries",
        };

        assert!(!rule.is_violated(&[], &["subquery"]));
        assert!(!rule.is_violated(&[], &["subquery", "subquery"]));
        assert!(rule.is_violated(&[], &["subquery", "subquery", "subquery"]));
        assert!(!rule.is_violated(&[], &[]));
    }

    #[test]
    fn default_rules_has_no_duplicate_tag_conflicts() {
        use std::collections::HashSet;
        let rules = default_rules();
        let mut seen: HashSet<(&'static str, &'static str)> = HashSet::new();
        for rule in &rules {
            if let CompatCondition::TagConflict(a, b) = rule.condition {
                // Normalize to canonical order so (a,b) and (b,a) collide.
                let key = if a <= b { (a, b) } else { (b, a) };
                assert!(
                    seen.insert(key),
                    "duplicate TagConflict rule for ({a:?}, {b:?})"
                );
            }
        }
    }

    #[test]
    fn custom_predicate_inspects_constraints() {
        let rule = CompatibilityRule {
            name: "test_custom",
            condition: CompatCondition::Custom(|constraints| {
                has_constraint(constraints, |c| matches!(c, Constraint::Distinct))
            }),
            reason: "no distinct",
        };

        assert!(rule.is_violated(&[Constraint::Distinct], &[]));
        assert!(!rule.is_violated(
            &[Constraint::Limit {
                limit: 10,
                offset: None
            }],
            &[]
        ));
    }

    #[test]
    fn selection_filter_required_tags() {
        let filter = SelectionFilter {
            required_tags: vec!["aggregate"],
            ..Default::default()
        };

        assert!(filter.matches(&["aggregate", "group_by"], 0));
        assert!(filter.matches(&["aggregate"], 0));
        assert!(!filter.matches(&["filter"], 0));
        assert!(!filter.matches(&[], 0));
    }

    #[test]
    fn selection_filter_excluded_tags() {
        let filter = SelectionFilter {
            excluded_tags: vec!["join"],
            ..Default::default()
        };

        assert!(filter.matches(&["filter"], 0));
        assert!(filter.matches(&[], 0));
        assert!(!filter.matches(&["join"], 0));
        assert!(!filter.matches(&["filter", "join"], 0));
    }

    #[test]
    fn selection_filter_combined() {
        let filter = SelectionFilter {
            required_tags: vec!["filter"],
            excluded_tags: vec!["join"],
            ..Default::default()
        };

        assert!(filter.matches(&["filter"], 0));
        assert!(filter.matches(&["filter", "string"], 0));
        assert!(!filter.matches(&["filter", "join"], 0));
        assert!(!filter.matches(&["join"], 0));
        assert!(!filter.matches(&[], 0));
    }

    #[test]
    fn selection_filter_max_depth() {
        let filter = SelectionFilter {
            max_depth: Some(1),
            ..Default::default()
        };

        assert!(filter.matches(&[], 0));
        assert!(filter.matches(&[], 1));
        assert!(!filter.matches(&[], 2));
    }

    #[test]
    fn has_constraint_finds_match() {
        let constraints = vec![
            Constraint::Distinct,
            Constraint::Limit {
                limit: 10,
                offset: None,
            },
        ];

        assert!(has_constraint(&constraints, |c| matches!(
            c,
            Constraint::Distinct
        )));
        assert!(has_constraint(&constraints, |c| matches!(
            c,
            Constraint::Limit { .. }
        )));
        assert!(!has_constraint(&constraints, |c| matches!(
            c,
            Constraint::BaseTable(_)
        )));
    }

    #[test]
    fn any_nested_contains_finds_in_subquery() {
        let constraints = vec![Constraint::SubqueryExpr {
            kind: SubqueryExprKind::ExistsUncorrelated,
            constraints: vec![Constraint::Distinct],
            shared_vars: vec![],
        }];

        assert!(any_nested_contains(&constraints, |c| matches!(
            c,
            Constraint::Distinct
        )));
        // Top-level doesn't have Distinct directly
        assert!(!has_constraint(&constraints, |c| matches!(
            c,
            Constraint::Distinct
        )));
    }

    #[test]
    fn cross_scope_window_in_subquery_detected() {
        let constraints = vec![Constraint::SubqueryExpr {
            kind: SubqueryExprKind::ExistsUncorrelated,
            constraints: vec![Constraint::WindowFunction {
                function: WindowFn::RowNumber,
                partition_col: None,
                order_col: None,
                order_type: None,
            }],
            shared_vars: vec![],
        }];

        let rules = default_rules();
        let rule = rules
            .iter()
            .find(|r| r.name == "window_in_subquery")
            .expect("window_in_subquery rule should be registered");
        assert!(rule.is_violated(&constraints, &[]));
    }

    #[test]
    fn window_function_at_top_level_allowed() {
        let constraints = vec![Constraint::WindowFunction {
            function: WindowFn::RowNumber,
            partition_col: None,
            order_col: None,
            order_type: None,
        }];

        let rules = default_rules();
        let rule = rules
            .iter()
            .find(|r| r.name == "window_in_subquery")
            .expect("window_in_subquery rule should be registered");
        assert!(!rule.is_violated(&constraints, &[]));
    }

    #[test]
    fn distinct_with_bare_aggregate_tag_never_fires() {
        // The old TagConflict("distinct", "aggregate_without_group_by") rule
        // is dead because no registered pattern carries "aggregate_without_group_by".
        // Prove it by showing the constraint set that SHOULD trigger it (Distinct
        // + ProjectAggregate, no GroupBy) is not caught by the old tag rule.
        use crate::constraint::AggregateFn;

        let rules = default_rules();
        // These are the constraints a composed distinct + bare-aggregate recipe
        // actually carries. With the old tag rule, this passes because neither
        // pattern would have the "aggregate_without_group_by" tag.
        let constraints = vec![
            Constraint::Distinct,
            Constraint::ProjectAggregate {
                function: AggregateFn::Count { distinct: false },
                col: crate::var::VarId(1),
                table: crate::var::VarId(0),
            },
        ];
        // The structural predicate must catch this combination.
        let result = check_rules(&rules, &constraints, &["distinct", "aggregate"]);
        assert!(
            result.is_some(),
            "DISTINCT + bare ProjectAggregate (no GroupBy) must be rejected by \
             the structural predicate"
        );
        assert!(
            result.expect("should have violation").contains("DISTINCT"),
            "violation reason should mention DISTINCT"
        );
    }

    #[test]
    fn check_rules_returns_first_violation() {
        use crate::constraint::AggregateFn;

        let rules = default_rules();
        // DISTINCT with a bare ProjectAggregate (no GroupBy) triggers the
        // structural predicate.
        let constraints = vec![
            Constraint::Distinct,
            Constraint::ProjectAggregate {
                function: AggregateFn::Count { distinct: false },
                col: crate::var::VarId(1),
                table: crate::var::VarId(0),
            },
        ];
        let result = check_rules(&rules, &constraints, &["distinct", "aggregate"]);
        assert!(result.is_some());
        assert!(result.expect("should have violation").contains("DISTINCT"));
    }

    #[test]
    fn check_rules_passes_clean_set() {
        let rules = default_rules();
        let result = check_rules(&rules, &[Constraint::Distinct], &["filter", "ordering"]);
        assert!(result.is_none());
    }

    #[test]
    fn derived_relation_source_with_aggregate_rejected() {
        use crate::constraint::{AggregateFn, SubqueryRelationKind};

        // A `Cte` or FROM-subquery alias auto-exposes its inner projections as
        // outer SELECT columns at resolve time  -- those columns aren't tracked
        // by `Constraint::ProjectColumn` at the outer level, so the
        // "ungrouped projection with aggregate" rule misses them. Mixing a
        // derived-relation source with aggregate constraints from a partner
        // pattern produces SQL like
        //
        //   SELECT count(t0.c1), sq.c0 FROM t0 CROSS JOIN sq GROUP BY t0.c1
        //
        // where `sq.c0` is auto-exposed but not in GROUP BY  -- MySQL rejects
        // with code 1055.
        let rules = default_rules();

        let cte_constraints = vec![
            Constraint::SubqueryRelation {
                kind: SubqueryRelationKind::Cte,
                alias: VarId(0),
                constraints: vec![
                    Constraint::From(VarId(1)),
                    Constraint::ProjectColumn {
                        col: VarId(2),
                        table: VarId(1),
                    },
                ],
                shared_vars: vec![],
            },
            Constraint::ProjectAggregate {
                function: AggregateFn::Count { distinct: false },
                col: VarId(3),
                table: VarId(4),
            },
            Constraint::GroupBy {
                col: VarId(5),
                table: VarId(4),
            },
        ];
        assert!(
            check_rules(&rules, &cte_constraints, &[]).is_some(),
            "CTE + ProjectAggregate must be rejected  -- derived alias auto-exposes \
             inner projections that won't be in GROUP BY"
        );

        let from_subquery_constraints = vec![
            Constraint::SubqueryRelation {
                kind: SubqueryRelationKind::FromSubquery,
                alias: VarId(0),
                constraints: vec![
                    Constraint::From(VarId(1)),
                    Constraint::ProjectColumn {
                        col: VarId(2),
                        table: VarId(1),
                    },
                ],
                shared_vars: vec![],
            },
            Constraint::ProjectAggregate {
                function: AggregateFn::Count { distinct: false },
                col: VarId(3),
                table: VarId(4),
            },
        ];
        assert!(
            check_rules(&rules, &from_subquery_constraints, &[]).is_some(),
            "FROM-subquery + ProjectAggregate must be rejected (same reason as CTE)"
        );
    }

    #[test]
    fn derived_relation_source_without_aggregate_allowed() {
        use crate::constraint::SubqueryRelationKind;

        // A derived-relation source by itself  -- no aggregate composition  --
        // is fine. The auto-exposed inner projections are the only outer
        // SELECT items, and there's no GROUP BY violation.
        let rules = default_rules();
        let constraints = vec![
            Constraint::SubqueryRelation {
                kind: SubqueryRelationKind::FromSubquery,
                alias: VarId(0),
                constraints: vec![
                    Constraint::From(VarId(1)),
                    Constraint::ProjectColumn {
                        col: VarId(2),
                        table: VarId(1),
                    },
                ],
                shared_vars: vec![],
            },
            Constraint::From(VarId(0)),
        ];
        assert!(
            check_rules(&rules, &constraints, &[]).is_none(),
            "FROM-subquery without aggregate constraints must be allowed"
        );
    }

    #[test]
    fn array_to_string_agg_with_ungrouped_projection_rejected() {
        // `array_to_string_agg`'s ProjectArrayToStringAgg is an
        // aggregate-class projection just like ProjectAggregate: composing
        // it with a plain ungrouped column projection collapses the whole
        // table to one row for the aggregate while still asking for a
        // per-row value for the plain column. Postgres rejects with 42803
        // ("column must appear in the GROUP BY clause or be used in an
        // aggregate function").
        let rules = default_rules();
        let constraints = vec![
            Constraint::ProjectArrayToStringAgg {
                col: VarId(1),
                table: VarId(0),
            },
            Constraint::ProjectColumn {
                col: VarId(2),
                table: VarId(0),
            },
        ];
        assert!(
            check_rules(&rules, &constraints, &[]).is_some(),
            "ProjectArrayToStringAgg + ungrouped ProjectColumn must be rejected, \
             same as ProjectAggregate"
        );
    }

    #[test]
    fn distinct_with_array_to_string_agg_rejected() {
        // Sibling of `distinct_with_bare_aggregate_tag_never_fires`: DISTINCT
        // over a bare ProjectArrayToStringAgg (no GROUP BY) is the same
        // semantically-dubious composition as DISTINCT + ProjectAggregate.
        let rules = default_rules();
        let constraints = vec![
            Constraint::Distinct,
            Constraint::ProjectArrayToStringAgg {
                col: VarId(1),
                table: VarId(0),
            },
        ];
        assert!(
            check_rules(&rules, &constraints, &[]).is_some(),
            "DISTINCT + bare ProjectArrayToStringAgg (no GroupBy) must be rejected"
        );
    }

    #[test]
    fn derived_relation_source_with_array_to_string_agg_rejected() {
        // Sibling of `derived_relation_source_with_aggregate_rejected`: a
        // derived-relation source (CTE / FROM-subquery alias) auto-exposes
        // its inner projections, which the outer GROUP BY can't track --
        // composing with ProjectArrayToStringAgg has the same
        // untracked-column problem as ProjectAggregate.
        use crate::constraint::SubqueryRelationKind;
        let rules = default_rules();
        let constraints = vec![
            Constraint::SubqueryRelation {
                kind: SubqueryRelationKind::FromSubquery,
                alias: VarId(0),
                constraints: vec![
                    Constraint::From(VarId(1)),
                    Constraint::ProjectColumn {
                        col: VarId(2),
                        table: VarId(1),
                    },
                ],
                shared_vars: vec![],
            },
            Constraint::ProjectArrayToStringAgg {
                col: VarId(3),
                table: VarId(4),
            },
        ];
        assert!(
            check_rules(&rules, &constraints, &[]).is_some(),
            "FROM-subquery + ProjectArrayToStringAgg must be rejected (same reason as \
             ProjectAggregate)"
        );
    }

    #[test]
    fn distinct_with_unprojected_order_by_rejected() {
        use readyset_sql::ast::OrderType;

        let rules = default_rules();

        // ORDER BY col (VarId(2)) is NOT in the projection  -- should be rejected
        let constraints = vec![
            Constraint::ProjectColumn {
                col: VarId(1),
                table: VarId(0),
            },
            Constraint::OrderBy {
                col: VarId(2),
                table: VarId(0),
                direction: OrderType::OrderDescending,
                null_order: None,
            },
            Constraint::Distinct,
        ];
        let result = check_rules(&rules, &constraints, &["distinct", "ordering"]);
        assert!(
            result.is_some(),
            "DISTINCT + ORDER BY with unprojected column should be rejected"
        );
    }

    #[test]
    fn distinct_with_projected_order_by_allowed() {
        use readyset_sql::ast::OrderType;

        let rules = default_rules();

        // ORDER BY col (VarId(1)) IS in the projection  -- should be allowed
        let constraints = vec![
            Constraint::ProjectColumn {
                col: VarId(1),
                table: VarId(0),
            },
            Constraint::OrderBy {
                col: VarId(1),
                table: VarId(0),
                direction: OrderType::OrderDescending,
                null_order: None,
            },
            Constraint::Distinct,
        ];
        let result = check_rules(&rules, &constraints, &["distinct", "ordering"]);
        assert!(
            result.is_none(),
            "DISTINCT + ORDER BY with projected column should be allowed"
        );
    }

    fn rule(name: &str) -> CompatibilityRule {
        default_rules()
            .into_iter()
            .find(|r| r.name == name)
            .expect("rule exists")
    }

    fn order_by(col: VarId) -> Constraint {
        Constraint::OrderBy {
            col,
            table: VarId(0),
            direction: OrderType::OrderDescending,
            null_order: None,
        }
    }

    #[test]
    fn aggregate_with_ungrouped_order_by() {
        let rule = rule("aggregate_with_ungrouped_order_by");
        let count = Constraint::ProjectAggregate {
            function: AggregateFn::Count { distinct: false },
            col: VarId(1),
            table: VarId(0),
        };
        let group_by = Constraint::GroupBy {
            col: VarId(2),
            table: VarId(0),
        };

        // A bare aggregate ordered by its own column resolves to ORDER BY count(c1).
        assert!(!rule.is_violated(&[count.clone(), order_by(VarId(1))], &[]));
        // A composed GROUP BY turns that into ORDER BY c1, which is not grouped.
        assert!(rule.is_violated(&[count.clone(), group_by.clone(), order_by(VarId(1))], &[]));
        assert!(!rule.is_violated(&[count.clone(), group_by.clone(), order_by(VarId(2))], &[]));
        assert!(rule.is_violated(&[group_by, order_by(VarId(3))], &[]));
        assert!(rule.is_violated(&[count, order_by(VarId(3))], &[]));
        assert!(!rule.is_violated(&[order_by(VarId(3))], &[]));
    }

    #[test]
    fn distinct_with_pg_json_projection() {
        let rule = rule("distinct_with_pg_json_projection");
        let project = |function| Constraint::ProjectFunction {
            function,
            args: vec![(VarId(1), VarId(0))],
        };

        assert!(rule.is_violated(
            &[Constraint::Distinct, project(ScalarFn::JsonStripNulls)],
            &[]
        ));
        assert!(!rule.is_violated(
            &[Constraint::Distinct, project(ScalarFn::JsonbBuildObject)],
            &[]
        ));
        assert!(!rule.is_violated(&[project(ScalarFn::JsonBuildObject)], &[]));
    }

    #[test]
    fn having_key_filter_without_matching_group_by_is_rejected() {
        // HavingKeyFilter on a column NOT in GROUP BY would trigger MySQL
        // `only_full_group_by` at runtime; reject it locally instead.
        let rules = default_rules();
        let constraints = vec![
            Constraint::HavingKeyFilter {
                col: VarId(1),
                table: VarId(0),
                op: readyset_sql::ast::BinaryOperator::Equal,
                param: VarId(3),
            },
            // Different column in GROUP BY  -- does NOT match the key filter.
            Constraint::GroupBy {
                col: VarId(2),
                table: VarId(0),
            },
        ];
        assert!(
            check_rules(&rules, &constraints, &[]).is_some(),
            "HavingKeyFilter without matching GroupBy must be rejected"
        );
    }

    #[test]
    fn having_key_filter_with_matching_group_by_is_allowed() {
        let rules = default_rules();
        let constraints = vec![
            Constraint::HavingKeyFilter {
                col: VarId(1),
                table: VarId(0),
                op: readyset_sql::ast::BinaryOperator::Equal,
                param: VarId(3),
            },
            // Same column appears in GROUP BY -> key filter is well-formed.
            Constraint::GroupBy {
                col: VarId(1),
                table: VarId(0),
            },
        ];
        assert!(
            check_rules(&rules, &constraints, &[]).is_none(),
            "HavingKeyFilter on a GROUP BY column must be allowed"
        );
    }

    #[test]
    fn forbids_compound_compose_fires_on_outer_filter() {
        // CompoundSelect + outer WhereColumnCompare -> reject. This variant
        // was missing from the old hand-listed allowlist and would have
        // been silently dropped.
        let rules = default_rules();
        let constraints = vec![
            Constraint::CompoundSelect {
                operator: readyset_sql::ast::CompoundSelectOperator::UnionAll,
                branches: vec![vec![Constraint::From(VarId(0))]],
            },
            Constraint::WhereColumnCompare {
                left_col: VarId(0),
                left_table: VarId(0),
                op: readyset_sql::ast::BinaryOperator::Equal,
                right_col: VarId(0),
                right_table: VarId(0),
            },
        ];
        assert!(
            check_rules(&rules, &constraints, &[]).is_some(),
            "CompoundSelect + WhereColumnCompare should be rejected (was a \
             gap in the old hand-listed allowlist)"
        );
    }

    #[test]
    fn forbids_compound_compose_allows_order_by_and_limit() {
        // CompoundSelect + outer ORDER BY / LIMIT is supported by the
        // resolver and must NOT trigger the rule.
        use readyset_sql::ast::OrderType;
        let rules = default_rules();
        let constraints = vec![
            Constraint::CompoundSelect {
                operator: readyset_sql::ast::CompoundSelectOperator::UnionAll,
                branches: vec![vec![Constraint::From(VarId(0))]],
            },
            Constraint::OrderBy {
                col: VarId(0),
                table: VarId(0),
                direction: OrderType::OrderAscending,
                null_order: None,
            },
            Constraint::Limit {
                limit: 10,
                offset: None,
            },
        ];
        assert!(
            check_rules(&rules, &constraints, &[]).is_none(),
            "CompoundSelect + outer ORDER BY / LIMIT must be allowed"
        );
    }

    #[test]
    fn aggregate_with_ungrouped_binary_op_projection_rejected() {
        // Reproduces qp:ecymxbrywuyy: the failing Buildkite 563/564 pattern
        // `max+min_in_list+count_distinct+binary_op_int_int_modulo+min_max`
        // emitted `SELECT max(c1), min(c2), count(distinct c0), (c3 % c3), min(c0)`
        // without GROUP BY -- the `(c3 % c3)` ProjectBinaryOp expression
        // references a non-grouped column alongside aggregates. Postgres
        // rejects with `column "t0.c3" must appear in the GROUP BY clause
        // or be used in an aggregate function`.
        use crate::constraint::AggregateFn;
        let rules = default_rules();
        let constraints = vec![
            Constraint::ProjectAggregate {
                function: AggregateFn::Max,
                col: VarId(1),
                table: VarId(0),
            },
            Constraint::ProjectBinaryOp {
                left_col: VarId(2),
                left_table: VarId(0),
                op: readyset_sql::ast::BinaryOperator::Modulo,
                right_col: VarId(2),
                right_table: VarId(0),
            },
        ];
        assert!(
            check_rules(&rules, &constraints, &[]).is_some(),
            "ProjectAggregate + ProjectBinaryOp on a non-grouped column must be rejected"
        );
    }

    #[test]
    fn aggregate_with_grouped_binary_op_projection_allowed() {
        // Same composition is fine if both sides of the binary op are in
        // GROUP BY.
        use crate::constraint::AggregateFn;
        let rules = default_rules();
        let constraints = vec![
            Constraint::ProjectAggregate {
                function: AggregateFn::Max,
                col: VarId(1),
                table: VarId(0),
            },
            Constraint::ProjectBinaryOp {
                left_col: VarId(2),
                left_table: VarId(0),
                op: readyset_sql::ast::BinaryOperator::Modulo,
                right_col: VarId(3),
                right_table: VarId(0),
            },
            Constraint::GroupBy {
                col: VarId(2),
                table: VarId(0),
            },
            Constraint::GroupBy {
                col: VarId(3),
                table: VarId(0),
            },
        ];
        assert!(
            check_rules(&rules, &constraints, &[]).is_none(),
            "ProjectBinaryOp on grouped columns must be allowed alongside aggregates"
        );
    }

    #[test]
    fn aggregate_with_ungrouped_cast_projection_rejected() {
        // ProjectCast wraps a single column; the same rule must catch it.
        use crate::constraint::AggregateFn;
        use readyset_sql::ast::SqlType;
        let rules = default_rules();
        let constraints = vec![
            Constraint::ProjectAggregate {
                function: AggregateFn::Count { distinct: false },
                col: VarId(1),
                table: VarId(0),
            },
            Constraint::ProjectCast {
                col: VarId(2),
                table: VarId(0),
                target_ty: SqlType::Text,
            },
        ];
        assert!(
            check_rules(&rules, &constraints, &[]).is_some(),
            "ProjectAggregate + ProjectCast on a non-grouped column must be rejected"
        );
    }

    #[test]
    fn count_constraints_works() {
        let constraints = vec![
            Constraint::Distinct,
            Constraint::Distinct,
            Constraint::Limit {
                limit: 10,
                offset: None,
            },
        ];

        assert_eq!(
            count_constraints(&constraints, |c| matches!(c, Constraint::Distinct)),
            2
        );
        assert_eq!(
            count_constraints(&constraints, |c| matches!(c, Constraint::Limit { .. })),
            1
        );
        assert_eq!(
            count_constraints(&constraints, |c| matches!(c, Constraint::BaseTable(_))),
            0
        );
    }

    // --- Readyset compatibility rules ---

    #[test]
    fn readyset_compat_rejects_self_join() {
        let rules = readyset_compat_rules();
        // self_join tag should be rejected
        let result = check_rules(&rules, &[], &["join", "self_join"]);
        assert!(result.is_some());
        assert!(
            result.expect("should have violation").contains("self-join"),
            "reason should mention self-join"
        );
    }

    #[test]
    fn readyset_compat_allows_regular_join() {
        let rules = readyset_compat_rules();
        let result = check_rules(&rules, &[], &["join"]);
        assert!(result.is_none(), "regular joins should be allowed");
    }

    #[test]
    fn readyset_compat_rejects_cross_join() {
        let rules = readyset_compat_rules();
        let result = check_rules(&rules, &[], &["join", "cross_join"]);
        assert!(result.is_some());
        assert!(
            result
                .expect("should have violation")
                .contains("cross join"),
            "reason should mention cross join"
        );
    }

    #[test]
    fn readyset_compat_rejects_distinct_with_in_param() {
        use crate::constraint::Constraint;
        let rules = readyset_compat_rules();
        let constraints = vec![
            Constraint::Distinct,
            Constraint::WhereInParam {
                col: VarId(1),
                table: VarId(0),
                num_values: 3,
                params: vec![VarId(2), VarId(3), VarId(4)],
            },
        ];
        let result = check_rules(&rules, &constraints, &["distinct"]);
        assert!(result.is_some());
        assert!(
            result.expect("should have violation").contains("DISTINCT"),
            "reason should mention DISTINCT"
        );
    }

    #[test]
    fn readyset_compat_allows_distinct_without_in_param() {
        let rules = readyset_compat_rules();
        let constraints = vec![Constraint::Distinct];
        let result = check_rules(&rules, &constraints, &["distinct"]);
        assert!(result.is_none(), "DISTINCT alone should be fine");
    }

    #[test]
    fn readyset_compat_combined_with_default_rules() {
        use crate::constraint::AggregateFn;

        // When both default + readyset rules are active, both should apply.
        let mut rules = default_rules();
        rules.extend(readyset_compat_rules());

        // Default rule: DISTINCT with bare ProjectAggregate (structural predicate).
        let bare_agg_constraints = vec![
            Constraint::Distinct,
            Constraint::ProjectAggregate {
                function: AggregateFn::Count { distinct: false },
                col: crate::var::VarId(1),
                table: crate::var::VarId(0),
            },
        ];
        let result = check_rules(&rules, &bare_agg_constraints, &["distinct", "aggregate"]);
        assert!(result.is_some());

        // Readyset rule: self_join
        let result = check_rules(&rules, &[], &["self_join"]);
        assert!(result.is_some());

        // Neither: basic filter
        let result = check_rules(&rules, &[], &["filter"]);
        assert!(result.is_none());
    }

    #[test]
    fn readyset_compat_allows_subquery() {
        let rules = readyset_compat_rules();
        let result = check_rules(&rules, &[], &["subquery"]);
        assert!(
            result.is_none(),
            "subqueries should be allowed in readyset compat mode"
        );
    }

    #[test]
    fn readyset_compat_allows_group_concat() {
        let rules = readyset_compat_rules();
        let result = check_rules(&rules, &[], &["aggregate", "group_concat"]);
        assert!(
            result.is_none(),
            "GROUP_CONCAT should be allowed now that truncation is implemented"
        );
    }
}
