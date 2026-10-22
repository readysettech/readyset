//! Core Generator and ConstraintRegistry.
//!
//! The `Generator` is the main entry point for producing random SQL queries.
//! `ConstraintRegistry` holds the library of registered patterns.

use readyset_sql::Dialect;

use crate::bias::{self, TagBias};
use crate::compat::{
    CompatibilityRule, SelectionFilter, check_rules, default_rules, readyset_compat_rules,
};
use crate::entropy::Entropy;
use crate::pattern::Pattern;
use crate::resolver::{self, DdlStep, ResolverOutput};
use crate::state::{ColumnMeta, GenerationState, GeneratorConfig, TableSchema};

/// Error returned when a malformed pattern is passed to
/// [`ConstraintRegistry::register`].
#[derive(Debug, thiserror::Error)]
pub enum PatternRegistrationError {
    #[error(
        "Constraint::Example cell in pattern `{pattern}`: \
         var {var:?} (cell index {cell_index}) out of range \
         (pattern has {num_vars} vars)"
    )]
    ExampleCellVarOutOfRange {
        pattern: &'static str,
        cell_index: usize,
        var: crate::var::VarId,
        num_vars: usize,
    },
    #[error(
        "Constraint::Example cell in pattern `{pattern}`: \
         var {var:?} (cell index {cell_index}) has VarKind::{kind}; \
         cells must reference VarKind::Column or VarKind::Param"
    )]
    ExampleCellWrongVarKind {
        pattern: &'static str,
        cell_index: usize,
        var: crate::var::VarId,
        kind: &'static str,
    },
    #[error(
        "Constraint::Example cell in pattern `{pattern}`: \
         column var {var:?} (cell index {cell_index}) has no ColumnTypeClass \
         constraint; an example-pinned column must be type-pinned so its \
         literal can't land on a randomly-chosen incompatible type"
    )]
    ExampleColumnNotTyped {
        pattern: &'static str,
        cell_index: usize,
        var: crate::var::VarId,
    },
    #[error(
        "Constraint::Example cell in pattern `{pattern}`: \
         literal {literal:?} (cell index {cell_index}) is not valid for \
         column var {var:?} pinned to {type_class:?}"
    )]
    ExampleLiteralTypeMismatch {
        pattern: &'static str,
        cell_index: usize,
        var: crate::var::VarId,
        literal: &'static str,
        type_class: crate::constraint::TypeClass,
    },
}

/// Error type for query generation.
#[derive(Debug, thiserror::Error)]
pub enum GenerateError {
    #[error("no compatible pattern found (attempted {attempted:?})")]
    NoCompatiblePattern { attempted: Vec<String> },
    #[error("resolution failed for pattern {pattern}: {reason}")]
    ResolutionFailed { pattern: String, reason: String },
    #[error("max retries ({retries}) exceeded")]
    MaxRetriesExceeded { retries: usize },
    #[error("no existing schema available for Mode 3")]
    NoExistingSchema,
    #[error("table {name} disappeared between pick_random_table and table_mut lookup")]
    TableLookupFailed { name: String },
}

/// The output of a successful query generation.
#[derive(Debug)]
pub struct QueryOutput {
    /// The generated query (simple SELECT or compound SELECT).
    pub query: readyset_sql::ast::SelectSpecification,
    /// DDL steps needed before executing the query.
    pub ddl: Vec<resolver::DdlStep>,
    /// Parameter metadata for data generation.
    pub params: Vec<resolver::ParamMeta>,
    /// Name of the pattern that generated this query.
    pub pattern_name: String,
    /// Resolved examples from `Constraint::Example` constraints, filtered
    /// to the running dialect.
    pub examples: Vec<resolver::ResolvedExample>,
}

/// The output of a Mode 2 DDL-only generation.
#[derive(Debug)]
pub struct DdlOutput {
    /// DDL steps generated.
    pub ddl: Vec<DdlStep>,
    /// Optional query generated with the expanded schema.
    pub query: Option<QueryOutput>,
}

impl QueryOutput {
    pub fn from_resolver(
        ro: ResolverOutput,
        pattern_name: String,
        dialect: readyset_sql::Dialect,
    ) -> Self {
        let examples = ro
            .examples
            .into_iter()
            .filter(|ex| ex.dialect.supports(dialect))
            .collect();
        Self {
            query: ro.query,
            ddl: ro.ddl,
            params: ro.params,
            pattern_name,
            examples,
        }
    }
}

/// Registry of constraint patterns available for query generation.
#[derive(Debug)]
pub struct ConstraintRegistry {
    patterns: Vec<Pattern>,
    rules: Vec<CompatibilityRule>,
}

impl Default for ConstraintRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ConstraintRegistry {
    /// Create an empty registry with no patterns.
    pub fn new() -> Self {
        Self {
            patterns: Vec::new(),
            rules: Vec::new(),
        }
    }

    /// Register a pattern.
    ///
    /// Returns `Err` if any `Constraint::Example` cell references a var that
    /// is out of range or has the wrong `VarKind`.
    ///
    /// # Panics (debug builds)
    ///
    /// Panics if the pattern carries a `"mysql_only"` or `"postgres_only"` tag.
    /// Dialect is structural metadata expressed via `Pattern::dialect_support`;
    /// dialect tags in the swarm universe would become coins that silently
    /// restrict dialect-specific patterns from campaigns that roll them off.
    pub fn register(&mut self, pattern: Pattern) -> Result<(), PatternRegistrationError> {
        debug_assert!(
            !pattern.tags.contains(&"mysql_only") && !pattern.tags.contains(&"postgres_only"),
            "pattern {:?} carries a dialect tag; use set_dialect_support instead",
            pattern.name
        );
        Self::validate_examples(&pattern)?;
        self.patterns.push(pattern);
        Ok(())
    }

    fn validate_examples(pattern: &Pattern) -> Result<(), PatternRegistrationError> {
        use crate::constraint::{Constraint, ExampleValue};
        use crate::var::VarKind;

        for constraint in &pattern.constraints {
            let Constraint::Example { cells, .. } = constraint else {
                continue;
            };
            for (cell_index, cell) in cells.iter().enumerate() {
                if cell.var.0 >= pattern.vars.len() {
                    return Err(PatternRegistrationError::ExampleCellVarOutOfRange {
                        pattern: pattern.name,
                        cell_index,
                        var: cell.var,
                        num_vars: pattern.vars.len(),
                    });
                }
                let kind = &pattern.vars[cell.var.0];
                if !matches!(kind, VarKind::Column { .. } | VarKind::Param { .. }) {
                    return Err(PatternRegistrationError::ExampleCellWrongVarKind {
                        pattern: pattern.name,
                        cell_index,
                        var: cell.var,
                        kind: kind.discriminant_name(),
                    });
                }
                // A column cell's literal is materialized into seed data against
                // the column's resolved type. Require the column to be type-pinned
                // and the literal to be valid for that class, so an authoring bug
                // fails here rather than panicking the oracle mid-run.
                if matches!(kind, VarKind::Column { .. }) {
                    let type_class = pattern.constraints.iter().find_map(|c| match c {
                        Constraint::ColumnTypeClass { col, type_class } if *col == cell.var => {
                            Some(type_class)
                        }
                        _ => None,
                    });
                    let Some(type_class) = type_class else {
                        return Err(PatternRegistrationError::ExampleColumnNotTyped {
                            pattern: pattern.name,
                            cell_index,
                            var: cell.var,
                        });
                    };
                    let ExampleValue::Literal(literal) = &cell.value;
                    if !type_class.accepts_literal(literal) {
                        return Err(PatternRegistrationError::ExampleLiteralTypeMismatch {
                            pattern: pattern.name,
                            cell_index,
                            var: cell.var,
                            literal,
                            type_class: type_class.clone(),
                        });
                    }
                }
            }
        }
        Ok(())
    }

    /// Add a compatibility rule.
    pub fn add_rule(&mut self, rule: CompatibilityRule) {
        self.rules.push(rule);
    }

    /// Returns the number of registered patterns.
    pub fn len(&self) -> usize {
        self.patterns.len()
    }

    /// Returns true if no patterns are registered.
    pub fn is_empty(&self) -> bool {
        self.patterns.is_empty()
    }

    /// Returns all registered pattern names.
    pub fn pattern_names(&self) -> Vec<String> {
        self.patterns.iter().map(|p| p.name.to_string()).collect()
    }

    /// Returns every distinct tag carried by a registered pattern, sorted.
    /// Callers validate user-supplied tag filters against this set.
    pub fn all_tags(&self) -> std::collections::BTreeSet<&'static str> {
        self.patterns
            .iter()
            .flat_map(|p| p.tags.iter().copied())
            .collect()
    }

    /// Returns the compatibility rules.
    pub fn rules(&self) -> &[CompatibilityRule] {
        &self.rules
    }

    /// Pick a random pattern matching the given filter and dialect.
    ///
    /// Returns `None` if no pattern matches the filter or if all matching
    /// patterns have weight 0.
    pub fn pick_random<'a>(
        &'a self,
        entropy: &mut Entropy<'_>,
        filter: &SelectionFilter,
        dialect: Dialect,
    ) -> Option<&'a Pattern> {
        self.pick_random_excluding(entropy, filter, &TagBias::default(), dialect, &[])
            .map(|(_, p)| p)
    }

    /// Pick a random pattern matching the filter and dialect, excluding patterns at the given
    /// registry indices and scaling each candidate's static weight by `bias` (see
    /// [`TagBias::weight_for_tags`]). Returns the chosen pattern's registry index and a
    /// reference to it, or `None` if no candidate has positive effective weight.
    pub fn pick_random_excluding<'a>(
        &'a self,
        entropy: &mut Entropy<'_>,
        filter: &SelectionFilter,
        bias: &TagBias,
        dialect: Dialect,
        excluded_indices: &[usize],
    ) -> Option<(usize, &'a Pattern)> {
        // Build a HashSet so the exclusion check is O(1) per pattern. The
        // caller re-invokes this in an O(target) retry loop, so an O(patterns
        // × excluded) inner check compounds badly under heavy composition.
        let excluded: std::collections::HashSet<usize> = excluded_indices.iter().copied().collect();

        let candidates: Vec<(usize, &Pattern)> = self
            .patterns
            .iter()
            .enumerate()
            .filter(|(i, p)| {
                !excluded.contains(i)
                    && filter.matches(&p.tags, p.min_depth)
                    && (filter.only_patterns.is_empty()
                        || filter.only_patterns.iter().any(|n| n == p.name))
                    && p.dialect_support.supports(dialect)
                    && filter
                        .dialect_support
                        .as_ref()
                        .is_none_or(|ds| *ds == p.dialect_support)
            })
            .collect();

        let weights: Vec<f64> = candidates
            .iter()
            .map(|(_, p)| f64::from(p.weight) * bias.weight_for_tags(&p.tags))
            .collect();
        bias::choose_weighted_f64(entropy, &candidates, &weights).copied()
    }

    /// Create a registry with all default patterns and rules.
    pub fn default_registry() -> Self {
        Self::try_default_registry().expect("dante's default patterns are well formed")
    }

    /// [`Self::default_registry`], or the first default pattern that fails to register.
    fn try_default_registry() -> Result<Self, PatternRegistrationError> {
        use crate::registry::*;
        use readyset_sql::ast::SqlType;

        let mut reg = Self::new();

        // Basic patterns
        reg.register(basic::single_table())?;
        reg.register(basic::single_parameter())?;
        reg.register(basic::project_literal())?;

        // Example-pinned bait patterns (exercise the full example pipeline)
        reg.register(examples::int_int_divide_bait())?;

        // Aggregate patterns
        reg.register(aggregates::count())?;
        reg.register(aggregates::sum())?;
        reg.register(aggregates::avg())?;
        reg.register(aggregates::min_max())?;
        reg.register(aggregates::count_distinct())?;
        reg.register(aggregates::aggregate_with_group_by())?;
        reg.register(aggregates::having_clause())?;
        // Bare `group_concat()` and bare `array_agg()` yield
        // non-deterministic per-group ordering without an inner `ORDER BY`,
        // so they're skipped until `AggregateFn` carries an
        // `inner_order_by: Option<_>`. The grouped-by-PK variant uses each
        // row's unique PK as the GROUP BY key, so every group has exactly
        // one input row and the concat order is trivially fixed — that
        // pattern still emits `MirNodeInner::Accumulator` so the
        // Antithesis `Create dataflow node::Accumulator` reachability
        // assertion fires on MySQL.
        reg.register(aggregates::array_agg())?;
        reg.register(aggregates::group_concat_grouped())?;
        reg.register(aggregates::multi_aggregate())?;
        // Multi-aggregate without GROUP BY or parameters targets the
        // JoinAggregates empty group_by Antithesis assertion.
        reg.register(aggregates::multi_aggregate_no_group_by())?;
        reg.register(aggregates::in_list_aggregate())?;
        // Max as a bare aggregate and as a post-lookup aggregate.
        reg.register(aggregates::max())?;
        reg.register(aggregates::max_in_list())?;
        reg.register(aggregates::min_in_list())?;
        reg.register(aggregates::avg_in_list())?;
        reg.register(aggregates::count_in_list())?;
        // JsonObjectAgg accumulation (Antithesis Accumulation: JsonObjectAgg) and
        // post-lookup (Post-lookup aggregate: JsonObjectAgg); GroupConcat
        // post-lookup (Post-lookup aggregate: GroupConcat). All MySQL-only.
        reg.register(aggregates::json_object_agg_grouped())?;
        reg.register(aggregates::json_object_agg_in_list())?;
        reg.register(aggregates::group_concat_in_list())?;
        // StringAgg accumulation (Antithesis Accumulation: StringAgg) and
        // post-lookup (Post-lookup aggregate: StringAgg). PostgreSQL-only.
        reg.register(aggregates::string_agg_grouped())?;
        reg.register(aggregates::string_agg_in_list())?;
        // CountStar post-lookup (Post-lookup aggregate::CountStar). Both dialects.
        reg.register(aggregates::count_star_in_list())?;
        // ArrayAgg post-lookup (Post-lookup aggregate::ArrayAgg). PostgreSQL-only.
        reg.register(aggregates::array_agg_in_list())?;
        // array_to_string(ARRAY_AGG(col), ',') — scalar over aggregate. PostgreSQL-only.
        reg.register(aggregates::array_to_string_agg())?;
        // normalize_topk_with_aggregate: aggregate without GROUP BY + ORDER BY/LIMIT.
        reg.register(aggregates::aggregate_no_group_by_with_topk())?;

        // Filter patterns
        reg.register(filters::between())?;
        reg.register(filters::in_list())?;
        reg.register(filters::like())?;
        reg.register(filters::is_null())?;
        reg.register(filters::compound_where())?;
        reg.register(filters::pg_overlong_key(
            "pg_overlong_char_key",
            SqlType::Char(Some(3)),
        ))?;
        reg.register(filters::pg_overlong_key(
            "pg_overlong_varchar_key",
            SqlType::VarChar(Some(3)),
        ))?;
        reg.register(filters::pg_char_text_compare())?;

        // Join patterns
        reg.register(joins::inner_join())?;
        reg.register(joins::pg_char_varchar_join("pg_char_varchar_join", Some(5)))?;
        reg.register(joins::pg_char_varchar_join(
            "pg_char_unbounded_varchar_join",
            None,
        ))?;
        reg.register(joins::left_join())?;
        reg.register(joins::self_join())?;
        reg.register(joins::self_join_with_filter())?;
        reg.register(joins::self_join_same_column())?;
        reg.register(joins::cross_join())?;
        reg.register(joins::left_join_with_rhs_filter())?;
        reg.register(joins::straddled_inner_join_with_both_filters())?;
        reg.register(joins::values_join())?;
        reg.register(joins::inner_join_using())?;
        reg.register(joins::redundant_join_on_unique_key())?;
        // lateral_join pass: LATERAL correlated subquery (PostgreSQL-only).
        reg.register(joins::lateral_correlated_subquery())?;

        // Ordering patterns
        reg.register(ordering::topk())?;
        reg.register(ordering::order_by())?;
        reg.register(ordering::paginate())?;
        reg.register(ordering::paginate_whole_page())?;
        reg.register(ordering::topk_unique_key_eq())?;

        // Subquery patterns
        reg.register(subqueries::exists_subquery())?;
        reg.register(subqueries::in_subquery())?;
        reg.register(subqueries::scalar_subquery())?;
        reg.register(subqueries::join_subquery())?;
        reg.register(subqueries::not_in_subquery())?;

        // CTE patterns
        reg.register(ctes::simple_cte())?;
        reg.register(ctes::cte_with_join())?;
        reg.register(ctes::cte_with_param())?;

        // Hoisting patterns (exercise HoistParametrizableFilters pass)
        reg.register(hoisting::aggregated_join_subquery_eq_filter())?;
        reg.register(hoisting::aggregated_join_subquery_having_filter())?;
        reg.register(hoisting::having_to_where_promotion())?;
        reg.register(hoisting::from_subquery_filter())?;
        reg.register(hoisting::from_aggregated_subquery_join())?;

        // Compound patterns
        reg.register(compound::union_all_same_table())?;
        for class in [
            crate::constraint::TypeClass::Integer,
            crate::constraint::TypeClass::String,
            crate::constraint::TypeClass::DateTime,
        ] {
            reg.register(compound::union_all_two_tables(class))?;
        }
        reg.register(compound::union_all_cross_type())?;

        // Advanced patterns
        reg.register(advanced::window_function())?;
        reg.register(advanced::window_rank())?;
        reg.register(advanced::window_dense_rank())?;
        reg.register(advanced::window_row_number_in_list())?;
        reg.register(advanced::window_rank_in_list())?;
        reg.register(advanced::window_dense_rank_in_list())?;
        reg.register(advanced::distinct())?;
        reg.register(advanced::multi_join())?;

        // Scalar function patterns
        reg.register(functions::coalesce())?;
        reg.register(functions::ifnull())?;
        reg.register(functions::ifnull_datetime())?;
        reg.register(functions::concat())?;
        reg.register(functions::substring())?;
        reg.register(functions::round())?;
        reg.register(functions::length())?;
        reg.register(functions::month())?;
        reg.register(functions::dayofweek())?;
        reg.register(functions::greatest())?;
        reg.register(functions::concat_ws())?;
        reg.register(functions::least())?;
        for pattern in functions::pg_int_bigint_extrema() {
            reg.register(pattern)?;
        }
        reg.register(functions::ascii())?;
        reg.register(functions::split_part())?;
        reg.register(functions::date_trunc())?;
        reg.register(functions::upper())?;
        reg.register(functions::lower())?;
        reg.register(functions::upper_in_list())?;
        reg.register(functions::lower_in_list())?;
        reg.register(functions::substring_in_list())?;
        reg.register(functions::json_object())?;
        reg.register(functions::json_quote())?;
        reg.register(functions::json_overlaps())?;
        reg.register(functions::json_valid())?;
        reg.register(functions::json_depth())?;
        reg.register(functions::json_build_object())?;
        reg.register(functions::jsonb_build_object())?;
        reg.register(functions::json_strip_nulls())?;
        reg.register(functions::json_typeof())?;
        reg.register(functions::json_extract_path_text())?;
        reg.register(functions::date_format())?;
        reg.register(functions::timediff())?;
        reg.register(functions::addtime())?;
        reg.register(functions::convert_tz())?;
        reg.register(functions::hex())?;
        reg.register(functions::jsonb_strip_nulls())?;
        reg.register(functions::jsonb_pretty())?;
        reg.register(functions::jsonb_extract_path())?;
        reg.register(functions::jsonb_set())?;
        reg.register(functions::jsonb_set_lax())?;
        reg.register(functions::jsonb_insert())?;
        reg.register(functions::st_astext())?;
        reg.register(functions::st_asewkt())?;
        reg.register(functions::json_array_length())?;
        reg.register(functions::jsonb_array_length())?;

        // Expression-eval patterns (tagged `expr_eval`)
        reg.register(expressions::binary_op_int_int_add())?;
        reg.register(expressions::binary_op_int_int_subtract())?;
        reg.register(expressions::binary_op_int_int_multiply())?;
        reg.register(expressions::binary_op_int_int_divide())?;
        reg.register(expressions::binary_op_int_int_modulo())?;
        reg.register(expressions::binary_op_signed_unsigned_modulo())?;
        reg.register(expressions::binary_op_float_double_add())?;
        reg.register(expressions::binary_op_float_double_subtract())?;
        reg.register(expressions::binary_op_float_double_multiply())?;
        reg.register(expressions::binary_op_float_double_divide())?;
        reg.register(expressions::cast_decimal_widen_to_narrow())?;
        reg.register(expressions::cast_decimal_to_bigint())?;
        reg.register(expressions::cast_float_to_double())?;
        reg.register(expressions::where_lookup_decimal_eq_int_div_int())?;

        // Default compatibility rules
        for rule in default_rules() {
            reg.add_rule(rule);
        }

        Ok(reg)
    }
}

/// Maximum number of retries when resolution fails.
const MAX_RETRIES: usize = 10;

/// The core generator for producing random SQL queries.
#[derive(Debug)]
pub struct Generator {
    state: GenerationState,
    registry: ConstraintRegistry,
}

impl Generator {
    /// Create a new generator with the default registry.
    pub fn new(dialect: Dialect, config: GeneratorConfig) -> Self {
        let mut registry = ConstraintRegistry::default_registry();
        if config.readyset_compatible {
            for rule in readyset_compat_rules() {
                registry.add_rule(rule);
            }
        }
        Self {
            state: GenerationState::new(dialect, config),
            registry,
        }
    }

    /// Create a new generator with a custom registry.
    pub fn new_with_registry(
        dialect: Dialect,
        config: GeneratorConfig,
        registry: ConstraintRegistry,
    ) -> Self {
        Self {
            state: GenerationState::new(dialect, config),
            registry,
        }
    }

    /// Access the generation state.
    pub fn state(&self) -> &GenerationState {
        &self.state
    }

    /// Access the generation state mutably.
    pub fn state_mut(&mut self) -> &mut GenerationState {
        &mut self.state
    }

    /// Access the registry.
    pub fn registry(&self) -> &ConstraintRegistry {
        &self.registry
    }

    /// Mode 1: Generate a query plus any DDL needed to support it.
    ///
    /// Algorithm:
    /// 1. Pick a random pattern from the registry
    /// 2. Convert it to a Recipe
    /// 3. Resolve the Recipe against current state (with synthesis enabled)
    /// 4. On failure, retry with a different pattern (up to MAX_RETRIES)
    /// 5. Return QueryOutput with query, DDL, and param metadata
    pub fn generate_with_ddl(
        &mut self,
        entropy: &mut Entropy<'_>,
    ) -> Result<QueryOutput, GenerateError> {
        self.generate_with_ddl_filtered(entropy, &SelectionFilter::default())
    }

    /// Mode 1 with a filter: generate a query matching the filter.
    pub fn generate_with_ddl_filtered(
        &mut self,
        entropy: &mut Entropy<'_>,
        filter: &SelectionFilter,
    ) -> Result<QueryOutput, GenerateError> {
        self.generate_with_ddl_biased(entropy, filter, &TagBias::default())
    }

    /// Mode 1 with a filter and a tag bias: generate a query matching the
    /// filter, drawing the primary pattern in proportion to `bias`.
    ///
    /// The bias weights the primary pick only; composition partners follow
    /// the filter's hard exclusions, so a zero-weighted tag can still appear
    /// composed onto a differently-tagged primary. Hard exclusion belongs to
    /// the filter.
    pub fn generate_with_ddl_biased(
        &mut self,
        entropy: &mut Entropy<'_>,
        filter: &SelectionFilter,
        bias: &TagBias,
    ) -> Result<QueryOutput, GenerateError> {
        if self.registry.is_empty() {
            return Err(GenerateError::NoCompatiblePattern { attempted: vec![] });
        }

        let mut filter = filter.clone();
        filter.max_depth = Some(self.state.config().max_subquery_depth);

        let mut attempted = Vec::new();

        for _ in 0..MAX_RETRIES {
            // Pick a pattern
            let dialect = self.state.dialect();
            let pattern = match self
                .registry
                .pick_random_excluding(entropy, &filter, bias, dialect, &[])
                .map(|(_, p)| p)
            {
                Some(p) => p,
                None => {
                    return Err(GenerateError::NoCompatiblePattern { attempted });
                }
            };

            let pattern_name = pattern.name.to_string();

            // Check compatibility rules
            if let Some(reason) =
                check_rules(&self.registry.rules, &pattern.constraints, &pattern.tags)
            {
                attempted.push(format!("{pattern_name}: {reason}"));
                continue;
            }

            // Convert to recipe and compose with other patterns.
            let mut recipe = pattern.to_recipe(0);
            let mut composed_names = vec![pattern_name.clone()];

            // Always attempt composition if the pattern has variables to
            // compose with. The target depth is drawn from a geometric
            // distribution (no artificial ceiling). Bare queries only happen
            // when the target is 0 or all partners fail compatibility.
            // Compound SELECT patterns (UNION ALL, etc.) are complete query
            // shapes that cannot be composed with other patterns; the
            // structural check (Constraint::CompoundSelect) avoids
            // accidentally excluding filter patterns like `compound_where`
            // that share the descriptive "compound" tag but are not
            // compound SELECTs.
            if !pattern.vars.is_empty() && !pattern.is_compound() {
                let partners =
                    self.pick_composition_partners(entropy, pattern, &filter.excluded_tags);
                for partner in &partners {
                    recipe = recipe.compose(partner);
                    composed_names.push(partner.name.to_string());
                }
            }

            let full_name = composed_names.join("+");

            match resolver::try_resolve(&recipe, &mut self.state, entropy) {
                Ok(mut output) => {
                    let dialect = self.state.dialect();
                    crate::recase::vary_mysql_identifier_case(&mut output.query, dialect, entropy);
                    return Ok(QueryOutput::from_resolver(output, full_name, dialect));
                }
                Err(e) => {
                    attempted.push(format!("{full_name}: {e}"));
                    continue;
                }
            }
        }

        Err(GenerateError::MaxRetriesExceeded {
            retries: MAX_RETRIES,
        })
    }

    /// Mode 2: Generate DDL only, optionally with a query.
    ///
    /// Creates new tables or adds columns to existing tables to expand
    /// the schema. Optionally generates a Mode 1 query using the expanded
    /// schema.
    pub fn generate_ddl_only(
        &mut self,
        entropy: &mut Entropy<'_>,
        with_query: bool,
    ) -> Result<DdlOutput, GenerateError> {
        let ddl = self.generate_ddl_step(entropy)?;

        let query = if with_query {
            Some(self.generate_with_ddl(entropy)?)
        } else {
            None
        };

        Ok(DdlOutput { ddl, query })
    }

    /// Generate a single DDL step (create table or add column).
    fn generate_ddl_step(
        &mut self,
        entropy: &mut Entropy<'_>,
    ) -> Result<Vec<DdlStep>, GenerateError> {
        let mut steps = Vec::new();

        // If no tables exist, always create one
        let should_create_table = self.state.tables().is_empty() || entropy.probability(0.3);

        if should_create_table {
            let name = self.state.fresh_table_name();
            let mut schema = TableSchema::new(name.clone());

            // Add 3-8 columns with random types
            let num_cols = entropy.range(3..9usize);
            let dialect = self.state.dialect();
            for _ in 0..num_cols {
                let col_name = schema.fresh_column_name();
                let sql_type = crate::resolver::schema::pick_random_type(entropy, dialect);
                let meta = ColumnMeta {
                    sql_type,
                    gen_spec: self.state.config().default_gen_spec.clone(),
                };
                schema.add_column(col_name.clone(), meta.clone());
                steps.push(DdlStep::AddColumn {
                    table: name.clone(),
                    column_name: col_name,
                    meta,
                });
            }

            // Set first column as primary key
            if let Some((pk_name, _)) = schema.columns.first() {
                schema.primary_key = Some(pk_name.clone());
            }

            steps.insert(
                0,
                DdlStep::CreateTable {
                    name: name.clone(),
                    schema: schema.clone(),
                },
            );
            self.state.add_table(schema);
        } else {
            // Add a column to a random existing table
            let table = self
                .state
                .pick_random_table(entropy)
                .ok_or(GenerateError::NoExistingSchema)?;
            let table_name = table.name.clone();
            let default_gen_spec = self.state.config().default_gen_spec.clone();
            let dialect = self.state.dialect();

            let table_schema = self.state.table_mut(&table_name).ok_or_else(|| {
                GenerateError::TableLookupFailed {
                    name: table_name.to_string(),
                }
            })?;
            let col_name = table_schema.fresh_column_name();
            let sql_type = crate::resolver::schema::pick_random_type(entropy, dialect);
            let meta = ColumnMeta {
                sql_type,
                gen_spec: default_gen_spec,
            };
            table_schema.add_column(col_name.clone(), meta.clone());

            steps.push(DdlStep::AddColumn {
                table: table_name,
                column_name: col_name,
                meta,
            });
        }

        Ok(steps)
    }

    /// Mode 3: Generate a query using only existing schema (no new DDL).
    ///
    /// Picks patterns and resolves them against the current state. If
    /// resolution produces DDL steps (meaning it needed to synthesize
    /// tables/columns), the result is rejected and another pattern is tried.
    pub fn generate_for_existing_schema(
        &mut self,
        entropy: &mut Entropy<'_>,
    ) -> Result<QueryOutput, GenerateError> {
        if self.state.tables().is_empty() {
            return Err(GenerateError::NoExistingSchema);
        }

        if self.registry.is_empty() {
            return Err(GenerateError::NoCompatiblePattern { attempted: vec![] });
        }

        let filter = SelectionFilter {
            max_depth: Some(self.state.config().max_subquery_depth),
            ..Default::default()
        };

        let mut attempted = Vec::new();

        for _ in 0..MAX_RETRIES {
            let dialect = self.state.dialect();
            let pattern = match self.registry.pick_random(entropy, &filter, dialect) {
                Some(p) => p,
                None => {
                    return Err(GenerateError::NoCompatiblePattern { attempted });
                }
            };

            let pattern_name = pattern.name.to_string();

            // Check compatibility rules
            if let Some(reason) =
                check_rules(&self.registry.rules, &pattern.constraints, &pattern.tags)
            {
                attempted.push(format!("{pattern_name}: {reason}"));
                continue;
            }

            let recipe = pattern.to_recipe(0);

            // Checkpoint state before resolution so we can roll back
            // if the pattern requires new DDL
            let state_cp = self.state.checkpoint();

            match resolver::resolve_named(
                &recipe.constraints,
                &recipe.var_kinds,
                &mut self.state,
                entropy,
                recipe.name,
            ) {
                Ok(mut output) => {
                    if output.ddl.is_empty() {
                        let dialect = self.state.dialect();
                        crate::recase::vary_mysql_identifier_case(
                            &mut output.query,
                            dialect,
                            entropy,
                        );
                        return Ok(QueryOutput::from_resolver(output, pattern_name, dialect));
                    }
                    // Resolution produced DDL -- pattern needs new tables/columns.
                    // Roll back state since Mode 3 shouldn't modify schema.
                    self.state.restore(state_cp);
                    attempted.push(format!(
                        "{pattern_name}: required new DDL ({} steps)",
                        output.ddl.len()
                    ));
                    continue;
                }
                Err(e) => {
                    self.state.restore(state_cp);
                    attempted.push(format!("{pattern_name}: {e}"));
                    continue;
                }
            }
        }

        Err(GenerateError::MaxRetriesExceeded {
            retries: MAX_RETRIES,
        })
    }

    /// Pick composition partners for a base pattern.
    ///
    /// Draws a random target number of partners from a geometric distribution
    /// (p=0.5, so mean ~1, but unbounded — can reach 5, 10, or more). Then
    /// keeps trying to add different compatible partners until the target is
    /// reached or all candidate patterns have been tried.
    ///
    /// Compatibility is checked via `CompatibilityRules` on the merged
    /// constraint set. VarIds are offset before merging so that rules
    /// (especially the aggregate+non-grouped-column check) see distinct
    /// VarId namespaces per pattern, matching what `Recipe::compose` does.
    fn pick_composition_partners<'a>(
        &'a self,
        entropy: &mut Entropy<'_>,
        base: &Pattern,
        excluded_tags: &[&'static str],
    ) -> Vec<&'a Pattern> {
        if base.tags.contains(&"no-compose") {
            return Vec::new();
        }

        // Geometric distribution: keep flipping until we get tails.
        // p=0.8 gives ~20% bare, ~16% depth-2, ~13% depth-3, and ~33%
        // depth-5+. Higher targets naturally saturate when the registry
        // runs out of compatible partners.
        let mut target = 0usize;
        while target < 20 && entropy.probability(0.8) {
            target += 1;
        }

        if target == 0 {
            return Vec::new();
        }

        let dialect = self.state.dialect();
        let mut partners = Vec::new();

        // Accumulate tags and constraints for incremental compatibility checking.
        let mut combined_tags: Vec<&str> = base.tags.to_vec();
        let mut combined_constraints = base.constraints.clone();
        let mut total_vars = base.num_vars();

        // Track indices of patterns we've already tried (compatible or not)
        // to avoid re-picking the same pattern.
        let mut tried_indices: Vec<usize> = Vec::new();

        // Honor the run's excluded tags for partners too: an excluded pattern must never appear,
        // as a base OR a composed partner. Standalone patterns never compose either way.
        // (required_tags is intentionally NOT applied -- partners stay diverse; dialect is
        // enforced via the `dialect` arg below.)
        let mut excluded_tags = excluded_tags.to_vec();
        excluded_tags.push("no-compose");
        let filter = SelectionFilter {
            excluded_tags,
            ..Default::default()
        };
        while partners.len() < target {
            let candidate = self.registry.pick_random_excluding(
                entropy,
                &filter,
                &TagBias::default(),
                dialect,
                &tried_indices,
            );

            let Some((idx, partner)) = candidate else {
                // No more candidates available
                break;
            };

            tried_indices.push(idx);

            // Check compatibility of the trial combination.
            let mut trial_tags = combined_tags.clone();
            trial_tags.extend_from_slice(&partner.tags);

            let offset_recipe = partner.to_recipe(total_vars);
            let mut trial_constraints = combined_constraints.clone();
            trial_constraints.extend(offset_recipe.constraints.iter().cloned());

            if check_rules(&self.registry.rules, &trial_constraints, &trial_tags).is_some() {
                continue;
            }

            partners.push(partner);
            combined_tags.extend_from_slice(&partner.tags);
            combined_constraints = trial_constraints;
            total_vars += partner.num_vars();
        }

        partners
    }
}

#[cfg(test)]
mod tests {
    use rand::SeedableRng;
    use rand::rngs::SmallRng;
    use readyset_sql::ast::SqlType;
    use readyset_sql::{Dialect, DialectDisplay};

    use super::*;
    use crate::constraint::{Constraint, TypeClass};

    // --- ConstraintRegistry tests ---

    #[test]
    fn empty_registry() {
        let reg = ConstraintRegistry::new();
        assert!(reg.is_empty());
        assert_eq!(reg.len(), 0);
    }

    #[test]
    fn register_patterns() {
        let mut reg = ConstraintRegistry::new();
        reg.register(crate::registry::basic::single_table())
            .expect("pattern is malformed");
        reg.register(crate::registry::basic::single_parameter())
            .expect("pattern is malformed");
        assert_eq!(reg.len(), 2);
        assert!(!reg.is_empty());
    }

    /// Every default pattern registers; a malformed one is an error the registry returns, not a
    /// panic at its own registration.
    #[test]
    fn every_default_pattern_registers() {
        let reg = ConstraintRegistry::try_default_registry().expect("well-formed patterns");
        assert_eq!(reg.len(), ConstraintRegistry::default_registry().len());
    }

    #[test]
    fn default_registry_has_patterns() {
        let reg = ConstraintRegistry::default_registry();
        // Should have all patterns from all registry modules
        assert!(
            reg.len() >= 30,
            "expected >= 30 patterns, got {}",
            reg.len()
        );
        assert!(!reg.rules().is_empty());
    }

    #[test]
    fn all_tags_collects_distinct_pattern_tags() {
        let reg = ConstraintRegistry::default_registry();
        let tags = reg.all_tags();
        assert!(tags.contains("expr_eval"), "expected expr_eval in {tags:?}");
        assert!(!tags.contains("definitely_not_a_real_tag"));
    }

    #[test]
    fn no_compose_patterns_neither_base_nor_partner_a_composition() {
        let mut standalone = crate::registry::basic::single_table();
        standalone.tags.push("no-compose");
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let mut registry = ConstraintRegistry::new();
        registry.patterns.push(standalone.clone());
        let generator =
            Generator::new_with_registry(Dialect::PostgreSQL, GeneratorConfig::default(), registry);
        let plain = crate::registry::basic::single_table();
        for _ in 0..12 {
            assert!(
                generator
                    .pick_composition_partners(&mut entropy, &plain, &[])
                    .is_empty()
            );
        }

        let mut registry = ConstraintRegistry::new();
        registry.patterns.push(plain);
        let generator =
            Generator::new_with_registry(Dialect::PostgreSQL, GeneratorConfig::default(), registry);
        for _ in 0..12 {
            assert!(
                generator
                    .pick_composition_partners(&mut entropy, &standalone, &[])
                    .is_empty()
            );
        }
    }

    fn resolve_pg_type_reproducer(name: &str) -> ResolverOutput {
        let registry = ConstraintRegistry::default_registry();
        let pattern = registry
            .patterns
            .iter()
            .find(|p| p.name == name)
            .expect(name);
        let focused = SelectionFilter {
            required_tags: vec!["type_reproducer"],
            ..Default::default()
        };
        let nightly = SelectionFilter {
            excluded_tags: vec!["values", "exclude-nightly"],
            ..Default::default()
        };
        assert!(focused.matches(&pattern.tags, pattern.min_depth));
        assert!(!nightly.matches(&pattern.tags, pattern.min_depth));
        assert_eq!(
            pattern.dialect_support,
            crate::constraint::DialectSupport::PostgresOnly
        );
        let config = GeneratorConfig {
            reuse_preference: 0.0,
            ..Default::default()
        };
        let mut state = GenerationState::new(Dialect::PostgreSQL, config);
        let mut rng = SmallRng::seed_from_u64(42);
        resolver::resolve(
            &pattern.constraints,
            &pattern.vars,
            &mut state,
            &mut Entropy::new(&mut rng),
        )
        .expect("type reproducer should resolve")
    }

    #[test]
    fn postgres_char_comparisons_seed_padding_and_overlong_binds() {
        use crate::constraint::ExampleValue::Literal;
        use readyset_sql::ast::SqlType;

        for (name, expected_key_type) in [
            ("pg_overlong_char_key", SqlType::Char(Some(3))),
            ("pg_overlong_varchar_key", SqlType::VarChar(Some(3))),
        ] {
            let output = resolve_pg_type_reproducer(name);
            assert_eq!(output.params.len(), 1);
            assert_eq!(output.params[0].sql_type, expected_key_type);
            assert!(
                output
                    .query
                    .display(Dialect::PostgreSQL)
                    .to_string()
                    .contains(" = $1)")
            );
            let [bait, control] = output.examples.as_slice() else {
                panic!("{name}: expected two probes");
            };
            assert_eq!(bait.row_overrides[0].value, Literal("abc"));
            assert_eq!(bait.param_overrides[0].placeholder_index, 0);
            assert_eq!(bait.param_overrides[0].value, Literal("abcd"));
            assert_eq!(control.param_overrides[0].value, Literal("abc"));
        }

        let output = resolve_pg_type_reproducer("pg_char_text_compare");
        let sql = output.query.display(Dialect::PostgreSQL).to_string();
        assert!(sql.contains(" WHERE (") && sql.contains(" = "), "{sql}");
        let values: Vec<_> = output
            .examples
            .iter()
            .map(|e| e.row_overrides.iter().map(|r| &r.value).collect::<Vec<_>>())
            .collect();
        assert_eq!(
            values,
            [
                vec![&Literal("ab"), &Literal("ab")],
                vec![&Literal("ab"), &Literal("ab ")]
            ]
        );
        let DdlStep::CreateTable { schema, .. } = &output.ddl[0] else {
            panic!("missing seed table");
        };
        let columns = &output.examples[0].row_overrides;
        assert_eq!(
            schema.columns[&columns[0].column].sql_type,
            SqlType::Char(Some(3))
        );
        assert_eq!(schema.columns[&columns[1].column].sql_type, SqlType::Text);
    }

    #[test]
    fn postgres_extrema_reproducers_seed_a_winning_bigint_outside_int() {
        use crate::constraint::ExampleValue::Literal;
        use readyset_sql::ast::SqlType;

        for (name, function, bigint) in [
            ("pg_greatest_int_bigint", "GREATEST", "5000000000"),
            ("pg_least_int_bigint", "LEAST", "-5000000000"),
        ] {
            let output = resolve_pg_type_reproducer(name);
            let sql = output.query.display(Dialect::PostgreSQL).to_string();
            assert!(sql.contains(&format!("{function}(")), "{sql}");
            let DdlStep::CreateTable { schema, .. } = &output.ddl[0] else {
                panic!("missing seed table");
            };
            let [int_seed, bigint_seed] = output.examples[0].row_overrides.as_slice() else {
                panic!("expected both operands to be seeded");
            };
            assert_eq!(
                schema.columns[&int_seed.column].sql_type,
                SqlType::Int(None)
            );
            assert_eq!(int_seed.value, Literal("1"));
            assert_eq!(
                schema.columns[&bigint_seed.column].sql_type,
                SqlType::BigInt(None)
            );
            assert_eq!(bigint_seed.value, Literal(bigint));
        }

        let filter = SelectionFilter {
            required_tags: vec!["type_reproducer"],
            excluded_tags: vec!["spatial"],
            ..Default::default()
        };
        let expected: std::collections::BTreeSet<_> = [
            "pg_char_varchar_join",
            "pg_char_unbounded_varchar_join",
            "pg_overlong_char_key",
            "pg_overlong_varchar_key",
            "pg_char_text_compare",
            "pg_greatest_int_bigint",
            "pg_least_int_bigint",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);
        let mut reached = std::collections::BTreeSet::new();
        for _ in 0..64 {
            let config = GeneratorConfig {
                readyset_compatible: true,
                ..Default::default()
            };
            let mut generator = Generator::new(Dialect::PostgreSQL, config);
            let out = generator
                .generate_with_ddl_filtered(&mut entropy, &filter)
                .expect("focused draw");
            assert!(!out.pattern_name.contains('+'), "{}", out.pattern_name);
            reached.insert(out.pattern_name);
        }
        assert_eq!(reached, expected);
    }

    #[test]
    fn postgres_char_varchar_joins_draw_both_widths_and_project_both_keys() {
        use crate::constraint::{DialectSupport, ExampleValue};
        use readyset_sql::ast::SqlType;

        let dialect = Dialect::PostgreSQL;
        let registry = ConstraintRegistry::default_registry();
        let focused = SelectionFilter {
            required_tags: vec!["type_reproducer", "join"],
            ..Default::default()
        };
        let nightly = SelectionFilter {
            excluded_tags: vec!["values", "exclude-nightly"],
            ..Default::default()
        };
        for (name, width) in [
            ("pg_char_varchar_join", Some(5)),
            ("pg_char_unbounded_varchar_join", None),
        ] {
            let pattern = registry
                .patterns
                .iter()
                .find(|p| p.name == name)
                .expect(name);
            assert_eq!(pattern.dialect_support, DialectSupport::PostgresOnly);
            assert!(focused.matches(&pattern.tags, pattern.min_depth));
            assert!(!nightly.matches(&pattern.tags, pattern.min_depth));
            let config = GeneratorConfig {
                reuse_preference: 0.0,
                ..Default::default()
            };
            let mut state = GenerationState::new(dialect, config);
            let mut rng = SmallRng::seed_from_u64(42);
            let out = resolver::resolve(
                &pattern.constraints,
                &pattern.vars,
                &mut state,
                &mut Entropy::new(&mut rng),
            )
            .expect("join should resolve");
            let sql = out.query.display(dialect).to_string();
            let (projection, _) = sql.split_once(" FROM ").expect("projection");
            let (_, on) = sql.split_once(" ON (").expect("join condition");
            let (left, right) = on
                .trim_end_matches(')')
                .split_once(" = ")
                .expect("equality keys");
            assert!(
                projection.contains(left) && projection.contains(right),
                "{sql}"
            );
            for (ty, lit) in [
                (SqlType::Char(Some(5)), "dd"),
                (SqlType::VarChar(width), "dd "),
            ] {
                assert!(
                    out.examples
                        .iter()
                        .flat_map(|e| &e.row_overrides)
                        .any(|row| {
                            row.value == ExampleValue::Literal(lit)
                                && out.ddl.iter().any(|step| {
                                    matches!(
                                        step,
                                        DdlStep::CreateTable { name, schema }
                                            if *name == row.table
                                                && schema.columns[&row.column].sql_type == ty
                                    )
                                })
                        }),
                    "{name}: missing seeded {ty:?} value {lit:?}, {:?}, {:?}",
                    out.examples,
                    out.ddl,
                );
            }
        }

        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);
        let mut names = std::collections::BTreeSet::new();
        for _ in 0..12 {
            let mut generator = Generator::new(dialect, GeneratorConfig::default());
            let output = generator
                .generate_with_ddl_filtered(&mut entropy, &focused)
                .expect("focused draw");
            names.insert(
                output
                    .pattern_name
                    .split('+')
                    .next()
                    .expect("base pattern")
                    .to_owned(),
            );
        }
        assert!(
            names.contains("pg_char_varchar_join")
                && names.contains("pg_char_unbounded_varchar_join"),
            "{names:?}"
        );
    }

    #[test]
    fn no_registered_pattern_carries_dialect_tags() {
        // Dialect is expressed via Pattern::dialect_support (structural) and
        // filtered via pick_random (structural). Dialect strings in the tag
        // universe become swarm coins: a MySQL-connected campaign that rolls
        // "mysql_only" off silently restricts itself to Both-dialect patterns.
        // This test is the regression guard: dialect selection must never be a
        // swarm coin.
        let reg = ConstraintRegistry::default_registry();
        let dialect_tags = ["mysql_only", "postgres_only"];
        for p in reg.patterns.iter() {
            for dt in &dialect_tags {
                assert!(
                    !p.tags.contains(dt),
                    "pattern {:?} carries dialect tag {:?}; use \
                     set_dialect_support instead",
                    p.name,
                    dt
                );
            }
        }
        // Also verify they don't appear in the swarm universe.
        let universe = reg.all_tags();
        for dt in &dialect_tags {
            assert!(
                !universe.contains(*dt),
                "dialect tag {:?} must not appear in all_tags() swarm universe",
                dt
            );
        }
    }

    /// True when `constraints` (or a nested subquery, compound branch, or OR group) carries a
    /// constraint that mints a bind parameter.
    fn mints_a_parameter(constraints: &[Constraint]) -> bool {
        constraints.iter().any(|c| match c {
            Constraint::WhereParam { .. }
            | Constraint::WhereInParam { .. }
            | Constraint::WhereRangeParam { .. }
            | Constraint::WhereLike { .. }
            | Constraint::WhereBetweenParam { .. }
            | Constraint::HavingKeyFilter { .. }
            | Constraint::Having { .. } => true,
            Constraint::WhereOr { conditions } => mints_a_parameter(conditions),
            Constraint::SubqueryExpr { constraints, .. }
            | Constraint::SubqueryRelation { constraints, .. } => mints_a_parameter(constraints),
            Constraint::CompoundSelect { branches, .. } => {
                branches.iter().any(|b| mints_a_parameter(b))
            }
            _ => false,
        })
    }

    /// A lookup key is where comparison, indexing, and range semantics get exercised end to
    /// end, so every type family the resolver can synthesize has to be reachable as one. The
    /// temporal family is the one a parameter-target default is most likely to filter out by
    /// accident, and its loss is invisible without this test.
    #[test]
    fn generated_parameters_reach_temporal_types() {
        let reg = ConstraintRegistry::default_registry();
        let config = GeneratorConfig {
            reuse_preference: 0.0,
            ..Default::default()
        };
        let mut temporal = 0usize;
        for dialect in [Dialect::MySQL, Dialect::PostgreSQL] {
            for pattern in reg
                .patterns
                .iter()
                .filter(|p| p.dialect_support.supports(dialect))
                .filter(|p| mints_a_parameter(&p.constraints))
            {
                for seed in 0..64u64 {
                    let mut state = GenerationState::new(dialect, config.clone());
                    let mut rng = SmallRng::seed_from_u64(seed);
                    let mut entropy = Entropy::new(&mut rng);
                    let Ok(out) = resolver::resolve_named(
                        &pattern.constraints,
                        &pattern.vars,
                        &mut state,
                        &mut entropy,
                        pattern.name,
                    ) else {
                        continue;
                    };
                    temporal += out
                        .params
                        .iter()
                        .filter(|p| TypeClass::DateTime.matches(&p.sql_type))
                        .count();
                }
            }
        }
        assert!(temporal > 0, "no generated parameter drew a temporal type");
    }

    /// A bind parameter's value is minted from the resolved type of the column it is compared
    /// against (`ParamMeta::sql_type`), so that type must be one the upstream can encode on the
    /// wire. A geometry parameter has no bind representation at all.
    ///
    /// Every parameter-bearing pattern must also keep resolving: the resolver-applied
    /// `TypeClass::ParamComparable` default must never turn a satisfiable pattern into a
    /// `ResolveError`, so resolution failures are tallied rather than skipped. Column reuse
    /// is switched off so that tally stays exact -- a reused schema lets two `NotEq` columns
    /// collapse onto one physical column, which fails resolution for reasons of its own. The
    /// reuse half of the type default has its own test in `resolver::schema`.
    #[test]
    fn no_generated_parameter_draws_a_geometry_type() {
        let reg = ConstraintRegistry::default_registry();
        let config = GeneratorConfig {
            reuse_preference: 0.0,
            ..Default::default()
        };
        let mut failures: Vec<String> = Vec::new();
        for dialect in [Dialect::MySQL, Dialect::PostgreSQL] {
            for pattern in reg
                .patterns
                .iter()
                .filter(|p| p.dialect_support.supports(dialect))
                .filter(|p| mints_a_parameter(&p.constraints))
            {
                for seed in 0..64u64 {
                    let mut state = GenerationState::new(dialect, config.clone());
                    let mut rng = SmallRng::seed_from_u64(seed);
                    let mut entropy = Entropy::new(&mut rng);
                    let out = match resolver::resolve_named(
                        &pattern.constraints,
                        &pattern.vars,
                        &mut state,
                        &mut entropy,
                        pattern.name,
                    ) {
                        Ok(out) => out,
                        Err(e) => {
                            failures.push(format!(
                                "{} ({dialect:?}) seed {seed}: resolve failed: {e:?}",
                                pattern.name
                            ));
                            continue;
                        }
                    };
                    for p in &out.params {
                        if TypeClass::Geometry.matches(&p.sql_type) {
                            failures.push(format!(
                                "{} ({dialect:?}) seed {seed}: parameter typed {:?}",
                                pattern.name, p.sql_type
                            ));
                        }
                    }
                }
            }
        }
        assert!(
            failures.is_empty(),
            "{} parameter/resolution failures; first 20: {:#?}",
            failures.len(),
            &failures[..failures.len().min(20)]
        );
    }

    // Pin the tag universe. If this test fails, update the expected set below
    // and the taxonomy doc in
    // aidoc/projects/sql-generator-rewrite/design/tag-taxonomy.md.
    #[test]
    fn pick_random_pins_the_primary_to_the_named_patterns() {
        let reg = ConstraintRegistry::default_registry();
        let mut rng = SmallRng::seed_from_u64(7);
        let mut entropy = Entropy::new(&mut rng);
        let filter = SelectionFilter {
            only_patterns: vec!["inner_join_using".to_owned(), "cross_join".to_owned()],
            ..Default::default()
        };
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..100 {
            let p = reg
                .pick_random(&mut entropy, &filter, Dialect::MySQL)
                .expect("a pinned pattern is registered");
            seen.insert(p.name);
        }
        assert_eq!(
            seen,
            ["inner_join_using", "cross_join"].into_iter().collect()
        );
    }

    #[test]
    fn tag_universe_is_pinned() {
        let reg = ConstraintRegistry::default_registry();
        let got = reg.all_tags();
        let expected: std::collections::BTreeSet<&str> = [
            "3vl",
            "accumulator",
            "advanced",
            "aggregate",
            "base",
            "cast",
            "compound",
            "correlated",
            "cross_join",
            "cte",
            "datetime",
            "distinct",
            "drop_redundant_join",
            "exclude-nightly",
            "expr_eval",
            "filter",
            "float",
            "float_widen",
            "function",
            "group_by",
            "group_concat",
            "having",
            "hoisting",
            "inline_leading",
            "join",
            "json",
            "lateral",
            "json_object_agg",
            "limit",
            "literal",
            "loj_promotion",
            "lookup_key",
            "mixed_precision",
            "mixed_type",
            "multi_aggregate",
            "multi_join",
            "no-compose",
            "normalize_topk",
            "not_in",
            "numeric",
            "numeric_scale",
            "numeric_to_int",
            "order_limit_removal",
            "ordering",
            "paginate",
            "parameter",
            "post_lookup",
            "same_column",
            "self_join",
            "self_join_filter",
            "signedness",
            "spatial",
            "straddled",
            "string",
            "subquery",
            "topk",
            "type_reproducer",
            "union",
            "using",
            "values",
            "window",
        ]
        .into_iter()
        .collect();
        let extra: Vec<_> = got.difference(&expected).collect();
        let missing: Vec<_> = expected.difference(&got).collect();
        assert!(
            extra.is_empty() && missing.is_empty(),
            "tag universe mismatch\n  extra (in registry, not expected): {extra:?}\n  \
             missing (expected, not in registry): {missing:?}"
        );
    }

    #[test]
    fn selection_filter_dialect_support_restricts_patterns() {
        use crate::constraint::DialectSupport;

        // The SelectionFilter::dialect_support field, when set, restricts
        // pick_random to patterns whose DialectSupport exactly matches.
        let reg = ConstraintRegistry::default_registry();

        // A filter for MySqlOnly patterns: every picked pattern must have
        // dialect_support == MySqlOnly.
        let mysql_filter = SelectionFilter {
            dialect_support: Some(DialectSupport::MySqlOnly),
            ..Default::default()
        };
        // Run enough picks to get a non-trivial sample.
        let mut saw_mysql_only = false;
        for seed in 0u64..50 {
            let mut rng2 = SmallRng::seed_from_u64(seed);
            let mut e2 = Entropy::new(&mut rng2);
            if let Some(p) = reg.pick_random(&mut e2, &mysql_filter, Dialect::MySQL) {
                assert_eq!(
                    p.dialect_support,
                    DialectSupport::MySqlOnly,
                    "pick_random with dialect_support=MySqlOnly must only return MySqlOnly \
                     patterns; got {:?} with support {:?}",
                    p.name,
                    p.dialect_support,
                );
                saw_mysql_only = true;
            }
        }
        assert!(
            saw_mysql_only,
            "at least one MySqlOnly pattern must be picked with the dialect filter"
        );
    }

    #[test]
    fn pick_random_from_empty_returns_none() {
        let reg = ConstraintRegistry::new();
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);
        assert!(
            reg.pick_random(&mut entropy, &SelectionFilter::default(), Dialect::MySQL)
                .is_none()
        );
    }

    #[test]
    fn pick_random_returns_pattern() {
        let mut reg = ConstraintRegistry::new();
        reg.register(crate::registry::basic::single_table())
            .expect("pattern is malformed");
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);
        let p = reg.pick_random(&mut entropy, &SelectionFilter::default(), Dialect::MySQL);
        assert!(p.is_some());
        assert_eq!(p.expect("should have pattern").name, "single_table");
    }

    #[test]
    fn pick_random_with_filter() {
        let reg = ConstraintRegistry::default_registry();
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        // Filter for aggregates only
        let filter = SelectionFilter {
            required_tags: vec!["aggregate"],
            ..Default::default()
        };

        for _ in 0..20 {
            let p = reg
                .pick_random(&mut entropy, &filter, Dialect::MySQL)
                .expect("should find aggregate pattern");
            assert!(
                p.tags.contains(&"aggregate"),
                "expected aggregate tag, got {:?}",
                p.tags
            );
        }
    }

    #[test]
    fn pick_random_excludes_wrong_dialect() {
        let reg = ConstraintRegistry::default_registry();
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let filter = SelectionFilter {
            required_tags: vec!["aggregate"],
            ..Default::default()
        };

        // MySQL should never pick array_agg (PostgresOnly)
        for _ in 0..100 {
            let p = reg
                .pick_random(&mut entropy, &filter, Dialect::MySQL)
                .expect("should find aggregate pattern");
            assert_ne!(
                p.name, "array_agg",
                "MySQL should not pick PostgresOnly pattern"
            );
        }

        // PostgreSQL should never pick group_concat (MySqlOnly)
        for _ in 0..100 {
            let p = reg
                .pick_random(&mut entropy, &filter, Dialect::PostgreSQL)
                .expect("should find aggregate pattern");
            assert_ne!(
                p.name, "group_concat",
                "PostgreSQL should not pick MySqlOnly pattern"
            );
        }
    }

    #[test]
    fn pick_random_with_excluded_tag() {
        let reg = ConstraintRegistry::default_registry();
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let filter = SelectionFilter {
            excluded_tags: vec!["subquery", "cte", "window", "join"],
            ..Default::default()
        };

        for _ in 0..20 {
            let p = reg
                .pick_random(&mut entropy, &filter, Dialect::MySQL)
                .expect("should find pattern");
            assert!(
                !p.tags.contains(&"subquery"),
                "should not contain subquery tag"
            );
        }
    }

    #[test]
    fn pick_random_excluding_respects_bias_weight() {
        let reg = ConstraintRegistry::default_registry();
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        // A zero-weighted tag must exclude every pattern that carries it, over
        // many draws; unweighted patterns stay selectable.
        let zero_weighted = TagBias {
            weights: std::collections::BTreeMap::from([("aggregate".to_string(), 0.0)]),
            ..TagBias::default()
        };
        for _ in 0..200 {
            let p = reg
                .pick_random_excluding(
                    &mut entropy,
                    &SelectionFilter::default(),
                    &zero_weighted,
                    Dialect::MySQL,
                    &[],
                )
                .map(|(_, p)| p)
                .expect("non-aggregate patterns stay selectable");
            assert!(
                !p.tags.contains(&"aggregate"),
                "zero-weighted tag must exclude pattern {:?}",
                p.name
            );
        }

        // A 0.0 default_weight restricts the draw to explicitly weighted tags
        // (the TagBias::default_weight contract): the weighted equivalent of
        // required_tags.
        let only_weighted = TagBias {
            default_weight: 0.0,
            weights: std::collections::BTreeMap::from([("aggregate".to_string(), 2.0)]),
        };
        for _ in 0..50 {
            let p = reg
                .pick_random_excluding(
                    &mut entropy,
                    &SelectionFilter::default(),
                    &only_weighted,
                    Dialect::MySQL,
                    &[],
                )
                .map(|(_, p)| p)
                .expect("aggregate patterns are selectable");
            assert!(
                p.tags.contains(&"aggregate"),
                "only the weighted tag may be picked, got {:?}",
                p.name
            );
        }

        // Nothing selectable when default_weight is 0 and no tag carries a weight.
        let nothing_selectable = TagBias {
            default_weight: 0.0,
            weights: std::collections::BTreeMap::new(),
        };
        assert!(
            reg.pick_random_excluding(
                &mut entropy,
                &SelectionFilter::default(),
                &nothing_selectable,
                Dialect::MySQL,
                &[],
            )
            .is_none()
        );
    }

    #[test]
    fn generate_with_ddl_biased_surfaces_unselectable_bias() {
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);
        let bias = TagBias {
            default_weight: 0.0,
            weights: std::collections::BTreeMap::new(),
        };
        let result =
            generator.generate_with_ddl_biased(&mut entropy, &SelectionFilter::default(), &bias);
        assert!(
            matches!(result, Err(GenerateError::NoCompatiblePattern { .. })),
            "a bias selecting nothing must surface as NoCompatiblePattern"
        );
    }

    #[test]
    fn generate_with_ddl_biased_steers_primary_pattern() {
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);
        let bias = TagBias {
            default_weight: 0.0,
            weights: std::collections::BTreeMap::from([("aggregate".to_string(), 1.0)]),
        };
        let reg = ConstraintRegistry::default_registry();
        let mut generated = 0;
        for _ in 0..20 {
            if let Ok(out) =
                generator.generate_with_ddl_biased(&mut entropy, &SelectionFilter::default(), &bias)
            {
                generated += 1;
                let primary = out.pattern_name.split('+').next().expect("primary name");
                let tags = &reg
                    .patterns
                    .iter()
                    .find(|p| p.name == primary)
                    .unwrap_or_else(|| panic!("unknown primary pattern {primary}"))
                    .tags;
                assert!(
                    tags.contains(&"aggregate"),
                    "bias must steer the primary pick; got {primary} with tags {tags:?}"
                );
            }
        }
        assert!(generated > 0, "biased generation must produce queries");
    }

    #[test]
    fn composition_honors_excluded_tags() {
        // Regression for REA-6683: an excluded tag must also be kept out of
        // composition partners, not just base selection. The values_join
        // pattern (tag "values") lowers to a Constant node that panics Readyset
        // under left-join composition, so a run excluding "values" must never
        // emit it -- as a base pattern OR as a composed partner.
        let mut generator = Generator::new(Dialect::PostgreSQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);
        let filter = SelectionFilter {
            excluded_tags: vec!["values"],
            ..Default::default()
        };
        for _ in 0..300 {
            if let Ok(out) = generator.generate_with_ddl_filtered(&mut entropy, &filter) {
                assert!(
                    !out.pattern_name.contains("values_join"),
                    "excluded 'values' pattern composed into recipe: {}",
                    out.pattern_name
                );
            }
        }
    }

    // --- Generator tests ---

    #[test]
    fn generator_new_creates_valid_generator() {
        let generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        assert!(!generator.registry().is_empty());
        assert!(generator.state().tables().is_empty());
    }

    #[test]
    fn generator_new_with_empty_registry() {
        let reg = ConstraintRegistry::new();
        let generator =
            Generator::new_with_registry(Dialect::MySQL, GeneratorConfig::default(), reg);
        assert!(generator.registry().is_empty());
    }

    #[test]
    fn generate_with_ddl_empty_registry_returns_error() {
        let reg = ConstraintRegistry::new();
        let mut generator =
            Generator::new_with_registry(Dialect::MySQL, GeneratorConfig::default(), reg);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let result = generator.generate_with_ddl(&mut entropy);
        assert!(result.is_err());
        match result.expect_err("should error") {
            GenerateError::NoCompatiblePattern { attempted } => {
                assert!(attempted.is_empty());
            }
            other => panic!("expected NoCompatiblePattern, got {other:?}"),
        }
    }

    #[test]
    fn identifier_case_varies_only_in_mysql_queries_with_ddl() {
        check_generated_identifier_case(Generator::generate_with_ddl);
    }

    #[test]
    fn identifier_case_varies_only_in_mysql_queries_for_existing_schema() {
        check_generated_identifier_case(Generator::generate_for_existing_schema);
    }

    fn check_generated_identifier_case(
        generate: fn(&mut Generator, &mut Entropy<'_>) -> Result<QueryOutput, GenerateError>,
    ) {
        use readyset_sql::analysis::visit::{self, Visitor};
        use readyset_sql::ast::{Column, SelectSpecification, TableExpr};
        use std::convert::Infallible;

        #[derive(Default)]
        struct RecasedNames {
            column: bool,
            alias: bool,
        }

        impl<'ast> Visitor<'ast> for RecasedNames {
            type Error = Infallible;

            fn visit_column(&mut self, column: &'ast Column) -> Result<(), Self::Error> {
                self.column |= column.name.bytes().any(|b| b.is_ascii_uppercase());
                Ok(())
            }

            fn visit_table_expr(&mut self, table: &'ast TableExpr) -> Result<(), Self::Error> {
                if let Some(alias) = &table.alias {
                    self.alias |= alias.bytes().any(|b| b.is_ascii_uppercase());
                }
                visit::walk_table_expr(self, table)
            }
        }

        for dialect in [Dialect::PostgreSQL, Dialect::MySQL] {
            let mut generator = Generator::new(dialect, GeneratorConfig::default());
            let mut rng = SmallRng::seed_from_u64(3);
            let mut entropy = Entropy::new(&mut rng);
            for _ in 0..32 {
                generator
                    .generate_with_ddl(&mut entropy)
                    .expect("seed schema");
            }
            let mut names = RecasedNames::default();
            let mut generated = 0;
            for output in (0..96).filter_map(|_| generate(&mut generator, &mut entropy).ok()) {
                generated += 1;
                match &output.query {
                    SelectSpecification::Simple(stmt) => names.visit_select_statement(stmt),
                    SelectSpecification::Compound(stmt) => {
                        names.visit_compound_select_statement(stmt)
                    }
                }
                .expect("infallible visitor");
            }
            assert!(generated > 0, "{dialect:?} generated no queries");
            let expected = dialect == Dialect::MySQL;
            assert_eq!(
                (names.column, names.alias),
                (expected, expected),
                "{dialect:?} column and table alias case variation"
            );
        }
    }

    #[test]
    fn generate_with_ddl_produces_valid_output() {
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let result = generator.generate_with_ddl(&mut entropy);
        assert!(result.is_ok(), "generate_with_ddl failed: {result:?}");

        let output = result.expect("should succeed");
        let sql = output.query.display(Dialect::MySQL).to_string();
        assert!(sql.contains("SELECT"), "sql: {sql}");
    }

    #[test]
    fn generate_with_ddl_creates_tables() {
        let config = GeneratorConfig {
            reuse_preference: 0.0, // always create new
            ..Default::default()
        };
        let mut generator = Generator::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let output = generator
            .generate_with_ddl(&mut entropy)
            .expect("should succeed");

        // With reuse_preference=0.0 and no existing tables, DDL should contain CreateTable
        assert!(!output.ddl.is_empty(), "expected DDL steps for new tables");
    }

    #[test]
    fn multiple_generations_reuse_tables() {
        let config = GeneratorConfig {
            reuse_preference: 1.0, // always reuse
            ..Default::default()
        };
        let mut generator = Generator::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        // First generation creates tables.
        let _ = generator
            .generate_with_ddl(&mut entropy)
            .expect("first generation should succeed");
        let tables_after_first = generator.state().tables().len();
        assert!(tables_after_first > 0, "should have created tables");

        // Second generation should reuse existing tables.
        // reuse_preference=1.0 means a pattern needing a relation either
        // picks an existing one or fails; with retries it normally finds a
        // reusable choice. Some patterns demand more tables than have been
        // created so far (e.g. multi_join wants three distinct ones), in
        // which case the count grows by *at most* the number of new
        // BaseTables in the pattern. We bound the growth instead of asking
        // for exact equality so the assertion isn't pinned to one
        // particular pattern firing.
        let _ = generator
            .generate_with_ddl(&mut entropy)
            .expect("second generation should succeed");
        let tables_after_second = generator.state().tables().len();
        assert!(
            tables_after_second <= tables_after_first + 3,
            "reuse_preference=1.0 should keep table growth bounded; \
             grew from {tables_after_first} to {tables_after_second}"
        );
    }

    #[test]
    fn deterministic_same_seed_same_output() {
        let config = GeneratorConfig {
            reuse_preference: 0.0,
            ..Default::default()
        };

        // Run 1
        let mut generator1 = Generator::new(Dialect::MySQL, config.clone());
        let mut rng1 = SmallRng::seed_from_u64(123);
        let mut entropy1 = Entropy::new(&mut rng1);
        let output1 = generator1
            .generate_with_ddl(&mut entropy1)
            .expect("should succeed");
        let sql1 = output1.query.display(Dialect::MySQL).to_string();

        // Run 2 with same seed
        let mut generator2 = Generator::new(Dialect::MySQL, config);
        let mut rng2 = SmallRng::seed_from_u64(123);
        let mut entropy2 = Entropy::new(&mut rng2);
        let output2 = generator2
            .generate_with_ddl(&mut entropy2)
            .expect("should succeed");
        let sql2 = output2.query.display(Dialect::MySQL).to_string();

        assert_eq!(sql1, sql2, "same seed should produce same output");
    }

    #[test]
    fn generate_with_ddl_filtered() {
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let filter = SelectionFilter {
            required_tags: vec!["base"],
            ..Default::default()
        };

        let result = generator.generate_with_ddl_filtered(&mut entropy, &filter);
        assert!(result.is_ok(), "filtered generation failed: {result:?}");
    }

    #[test]
    fn generate_with_ddl_no_matching_filter_returns_error() {
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let filter = SelectionFilter {
            required_tags: vec!["nonexistent_tag_xyz"],
            ..Default::default()
        };

        let result = generator.generate_with_ddl_filtered(&mut entropy, &filter);
        assert!(result.is_err());
        match result.expect_err("should error") {
            GenerateError::NoCompatiblePattern { .. } => {}
            other => panic!("expected NoCompatiblePattern, got {other:?}"),
        }
    }

    #[test]
    fn generate_multiple_queries() {
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        // Generate 10 queries in sequence
        for i in 0..10 {
            let result = generator.generate_with_ddl(&mut entropy);
            assert!(
                result.is_ok(),
                "generation {i} failed: {:?}",
                result.expect_err("should fail")
            );
        }
    }

    // --- Mode 2 tests ---

    #[test]
    fn mode2_generates_ddl() {
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let result = generator.generate_ddl_only(&mut entropy, false);
        assert!(result.is_ok(), "mode2 failed: {result:?}");

        let output = result.expect("should succeed");
        assert!(!output.ddl.is_empty(), "should have DDL steps");
        assert!(output.query.is_none(), "should not have query");

        // State should have tables now
        assert!(
            !generator.state().tables().is_empty(),
            "should have created tables"
        );
    }

    #[test]
    fn mode2_with_query() {
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let result = generator.generate_ddl_only(&mut entropy, true);
        assert!(result.is_ok(), "mode2 with query failed: {result:?}");

        let output = result.expect("should succeed");
        assert!(!output.ddl.is_empty(), "should have DDL steps");
        assert!(output.query.is_some(), "should have query");

        let query = output.query.expect("query exists");
        let sql = query.query.display(Dialect::MySQL).to_string();
        assert!(sql.contains("SELECT"), "sql: {sql}");
    }

    #[test]
    fn mode2_creates_table_when_empty() {
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        assert!(generator.state().tables().is_empty());
        let output = generator
            .generate_ddl_only(&mut entropy, false)
            .expect("should succeed");

        // First DDL step should be CreateTable
        assert!(matches!(output.ddl[0], DdlStep::CreateTable { .. }));
        assert!(!generator.state().tables().is_empty());
    }

    #[test]
    fn mode2_can_add_column_to_existing() {
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        // First create a table
        let _ = generator
            .generate_ddl_only(&mut entropy, false)
            .expect("first ddl should succeed");
        let initial_tables = generator.state().tables().len();

        // Generate many DDL steps -- some should add columns to existing tables
        let mut added_column = false;
        for _ in 0..20 {
            let output = generator
                .generate_ddl_only(&mut entropy, false)
                .expect("ddl should succeed");

            // Check if we got an AddColumn without a CreateTable
            let has_create_table = output
                .ddl
                .iter()
                .any(|s| matches!(s, DdlStep::CreateTable { .. }));
            if !has_create_table {
                added_column = true;
            }
        }

        // With 20 iterations, we should hit the 70% chance of AddColumn at least once
        assert!(
            added_column || generator.state().tables().len() > initial_tables,
            "expected at least one AddColumn or new table creation"
        );
    }

    // --- Mode 3 tests ---

    #[test]
    fn mode3_empty_schema_returns_error() {
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let result = generator.generate_for_existing_schema(&mut entropy);
        assert!(result.is_err());
        match result.expect_err("should error") {
            GenerateError::NoExistingSchema => {}
            other => panic!("expected NoExistingSchema, got {other:?}"),
        }
    }

    #[test]
    fn mode3_uses_existing_tables() {
        let config = GeneratorConfig {
            reuse_preference: 1.0,
            ..Default::default()
        };
        let mut generator = Generator::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        // First: create schema with Mode 2
        let _ = generator
            .generate_ddl_only(&mut entropy, false)
            .expect("ddl generation should succeed");
        let tables_before = generator.state().tables().len();
        assert!(tables_before > 0);

        // Now: Mode 3 should generate a query without new DDL
        let result = generator.generate_for_existing_schema(&mut entropy);
        assert!(result.is_ok(), "mode3 failed: {result:?}");

        let output = result.expect("should succeed");
        assert!(
            output.ddl.is_empty(),
            "Mode 3 should not produce DDL, got {} steps",
            output.ddl.len()
        );

        let sql = output.query.display(Dialect::MySQL).to_string();
        assert!(sql.contains("SELECT"), "sql: {sql}");

        // Table count should not have changed
        assert_eq!(
            generator.state().tables().len(),
            tables_before,
            "Mode 3 should not create new tables"
        );
    }

    #[test]
    fn mode3_does_not_modify_schema() {
        let config = GeneratorConfig {
            reuse_preference: 1.0,
            ..Default::default()
        };
        let mut generator = Generator::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        // Create a rich schema with multiple Mode 2 calls
        for _ in 0..5 {
            let _ = generator.generate_ddl_only(&mut entropy, false);
        }

        let tables_before = generator.state().tables().len();
        let total_cols_before: usize = generator
            .state()
            .tables()
            .values()
            .map(|t| t.columns.len())
            .sum();

        // Generate 5 Mode 3 queries
        for _ in 0..5 {
            let result = generator.generate_for_existing_schema(&mut entropy);
            // May fail if no compatible pattern found -- that's OK
            if let Ok(output) = result {
                assert!(output.ddl.is_empty(), "Mode 3 should not produce DDL");
            }
        }

        // Schema should be unchanged
        assert_eq!(generator.state().tables().len(), tables_before);
        let total_cols_after: usize = generator
            .state()
            .tables()
            .values()
            .map(|t| t.columns.len())
            .sum();
        assert_eq!(total_cols_after, total_cols_before);
    }

    #[test]
    fn mode3_deterministic() {
        let config = GeneratorConfig {
            reuse_preference: 1.0,
            ..Default::default()
        };

        // Set up identical generators with same seed
        let mut generator1 = Generator::new(Dialect::MySQL, config.clone());
        let mut rng1 = SmallRng::seed_from_u64(99);
        let mut entropy1 = Entropy::new(&mut rng1);

        // Create schema first
        let _ = generator1.generate_ddl_only(&mut entropy1, false);

        let mut generator2 = Generator::new(Dialect::MySQL, config);
        let mut rng2 = SmallRng::seed_from_u64(99);
        let mut entropy2 = Entropy::new(&mut rng2);

        let _ = generator2.generate_ddl_only(&mut entropy2, false);

        // Both should produce identical Mode 3 results
        let result1 = generator1.generate_for_existing_schema(&mut entropy1);
        let result2 = generator2.generate_for_existing_schema(&mut entropy2);

        match (result1, result2) {
            (Ok(o1), Ok(o2)) => {
                let sql1 = o1.query.display(Dialect::MySQL).to_string();
                let sql2 = o2.query.display(Dialect::MySQL).to_string();
                assert_eq!(sql1, sql2, "same seed should produce same output");
            }
            (Err(_), Err(_)) => {
                // Both failed the same way -- that's also deterministic
            }
            (r1, r2) => {
                panic!("expected both to succeed or both to fail, got {r1:?} vs {r2:?}");
            }
        }
    }

    // --- Long-lived generator / Glutton compatibility tests ---

    #[test]
    fn long_lived_generator_accumulates_state() {
        let config = GeneratorConfig {
            reuse_preference: 0.7,
            ..Default::default()
        };
        let mut generator = Generator::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let mut success_count = 0;
        let num_iterations = 100;

        for i in 0..num_iterations {
            let result = generator.generate_with_ddl(&mut entropy);
            match result {
                Ok(output) => {
                    success_count += 1;
                    let sql = output.query.display(Dialect::MySQL).to_string();
                    assert!(sql.contains("SELECT"), "iteration {i}: sql: {sql}");
                }
                Err(_) => {
                    // Some patterns may fail, that's ok for long-lived usage
                }
            }
        }

        // Most queries should succeed
        assert!(
            success_count > num_iterations * 3 / 4,
            "expected >75% success rate, got {success_count}/{num_iterations}"
        );

        // Tables should have accumulated
        assert!(
            !generator.state().tables().is_empty(),
            "should have accumulated tables"
        );

        // With reuse_preference=0.7, later queries should reference earlier tables
        let table_count = generator.state().tables().len();
        assert!(
            table_count >= 2,
            "expected at least 2 tables after {num_iterations} iterations, got {table_count}"
        );
    }

    #[test]
    fn long_lived_mixed_modes() {
        let config = GeneratorConfig {
            reuse_preference: 0.5,
            ..Default::default()
        };
        let mut generator = Generator::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(77);
        let mut entropy = Entropy::new(&mut rng);

        // Phase 1: Mode 2 to bootstrap schema
        for _ in 0..5 {
            let result = generator.generate_ddl_only(&mut entropy, false);
            assert!(result.is_ok(), "mode2 should succeed");
        }

        let tables_after_bootstrap = generator.state().tables().len();
        assert!(tables_after_bootstrap > 0);

        // Phase 2: Mode 3 to query existing schema only
        let mut mode3_successes = 0;
        for _ in 0..20 {
            if generator.generate_for_existing_schema(&mut entropy).is_ok() {
                mode3_successes += 1;
            }
        }
        assert!(mode3_successes > 0, "Mode 3 should succeed at least once");

        // Schema should not have changed from Mode 3
        assert_eq!(
            generator.state().tables().len(),
            tables_after_bootstrap,
            "Mode 3 should not modify schema"
        );

        // Phase 3: Mode 1 with existing schema
        for _ in 0..20 {
            let _ = generator.generate_with_ddl(&mut entropy);
        }

        // Tables should have accumulated (Mode 1 can add more)
        assert!(
            generator.state().tables().len() >= tables_after_bootstrap,
            "Mode 1 should preserve or grow schema"
        );
    }

    #[test]
    fn deterministic_replay_100_queries() {
        let config = GeneratorConfig {
            reuse_preference: 0.5,
            ..Default::default()
        };

        let run = |seed: u64| -> Vec<String> {
            let mut generator = Generator::new(Dialect::MySQL, config.clone());
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut entropy = Entropy::new(&mut rng);
            let mut results = Vec::new();

            for _ in 0..100 {
                match generator.generate_with_ddl(&mut entropy) {
                    Ok(output) => {
                        results.push(output.query.display(Dialect::MySQL).to_string());
                    }
                    Err(e) => {
                        results.push(format!("ERROR:{e}"));
                    }
                }
            }
            results
        };

        let run1 = run(42);
        let run2 = run(42);

        assert_eq!(
            run1.len(),
            run2.len(),
            "same seed should produce same number of results"
        );
        for (i, (q1, q2)) in run1.iter().zip(run2.iter()).enumerate() {
            assert_eq!(q1, q2, "query {i} differs between runs");
        }
    }

    #[test]
    fn entropy_accepts_any_rng_core() {
        // Verify that Entropy works with any Rng impl, which is the
        // Antithesis integration path: AntithesisRng implements Rng.
        use rand::rand_core::TryRng;

        // Minimal Rng implementation to simulate an external source.
        struct CounterRng(u64);
        impl TryRng for CounterRng {
            type Error = !;

            fn try_next_u32(&mut self) -> Result<u32, Self::Error> {
                Ok(self.try_next_u64()? as u32)
            }
            fn try_next_u64(&mut self) -> Result<u64, Self::Error> {
                self.0 = self.0.wrapping_add(1);
                // Mix bits to avoid degenerate sequences
                Ok(self.0.wrapping_mul(6364136223846793005))
            }
            fn try_fill_bytes(&mut self, dest: &mut [u8]) -> Result<(), Self::Error> {
                for chunk in dest.chunks_mut(8) {
                    let bytes = self.try_next_u64()?.to_le_bytes();
                    chunk.copy_from_slice(&bytes[..chunk.len()]);
                }
                Ok(())
            }
        }

        let mut rng = CounterRng(42);
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut entropy = Entropy::new(&mut rng);

        // Should work with any RngCore implementation
        let result = generator.generate_with_ddl(&mut entropy);
        assert!(
            result.is_ok(),
            "should work with custom RngCore: {result:?}"
        );
    }

    #[test]
    fn composed_query_adds_filter_or_ordering() {
        // Generate many queries and verify that some have composed pattern names
        // (indicated by "+" in the pattern_name).
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let mut saw_composed = false;
        for _ in 0..50 {
            let result = generator.generate_with_ddl(&mut entropy);
            if let Ok(output) = result
                && output.pattern_name.contains('+')
            {
                saw_composed = true;
                let sql = output.query.display(Dialect::MySQL).to_string();
                assert!(sql.contains("SELECT"), "composed sql: {sql}");
            }
        }
        assert!(
            saw_composed,
            "expected at least one composed query in 50 generations"
        );
    }

    #[test]
    fn composition_depth_distribution() {
        // The generator should produce a rich distribution of composition depths.
        // With 200 queries, we expect:
        // - Depth 1 (bare): less than 35% of queries (CTE-primary patterns
        //   compose without unifying — partners cross-join — so a few extra
        //   recipes fail resolution and fall back to bare, vs ~25% before
        //   CTEs landed in the registry)
        // - Depth 3+: at least 30% of queries
        // - Depth 4+: at least some queries
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let mut depth_counts = [0usize; 10]; // depths 1..=10
        let mut total = 0;

        for _ in 0..200 {
            if let Ok(output) = generator.generate_with_ddl(&mut entropy) {
                let depth = output.pattern_name.split('+').count();
                if depth <= 10 {
                    depth_counts[depth - 1] += 1;
                }
                total += 1;
            }
        }

        let depth1_pct = depth_counts[0] as f64 / total as f64 * 100.0;
        let depth3_plus: usize = depth_counts[2..].iter().sum();
        let depth3_plus_pct = depth3_plus as f64 / total as f64 * 100.0;
        let depth4_plus: usize = depth_counts[3..].iter().sum();

        eprintln!(
            "Depth distribution ({total} queries): {:?}",
            &depth_counts[..6]
        );
        eprintln!("  depth-1: {depth1_pct:.1}%");
        eprintln!("  depth-3+: {depth3_plus_pct:.1}%");
        eprintln!("  depth-4+ count: {depth4_plus}");

        assert!(
            depth1_pct < 35.0,
            "too many bare queries: {depth1_pct:.1}% (expected <35%)"
        );
        assert!(
            depth3_plus_pct > 30.0,
            "too few complex queries: {depth3_plus_pct:.1}% at depth 3+ (expected >30%)"
        );
        assert!(
            depth4_plus > 0,
            "expected at least some depth-4+ queries, got 0"
        );
    }

    #[test]
    fn composition_tries_different_partners_on_failure() {
        // When composition tries a partner and it fails compatibility,
        // it should try a different partner rather than giving up on that slot.
        // We verify this indirectly: with enough queries, we should see
        // patterns composed that come from different categories (joins+aggregates,
        // subqueries+filters, etc.), which requires the retry mechanism.
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(2024);
        let mut entropy = Entropy::new(&mut rng);

        let mut saw_cross_category = false;
        let categories = [
            &[
                "count",
                "sum",
                "avg",
                "min_max",
                "count_distinct",
                "multi_aggregate",
            ][..],
            &["inner_join", "left_join", "multi_join"],
            &[
                "exists_subquery",
                "in_subquery",
                "scalar_subquery",
                "join_subquery",
                "not_in_subquery",
            ],
            &["between", "in_list", "like", "is_null", "compound_where"],
        ];

        for _ in 0..200 {
            if let Ok(output) = generator.generate_with_ddl(&mut entropy) {
                let parts: Vec<&str> = output.pattern_name.split('+').collect();
                if parts.len() < 2 {
                    continue;
                }
                let mut cats_hit = [false; 4];
                for part in &parts {
                    for (i, cat) in categories.iter().enumerate() {
                        if cat.contains(part) {
                            cats_hit[i] = true;
                        }
                    }
                }
                if cats_hit.iter().filter(|&&x| x).count() >= 2 {
                    saw_cross_category = true;
                    break;
                }
            }
        }

        assert!(
            saw_cross_category,
            "expected at least one query combining patterns from different categories"
        );
    }

    #[test]
    fn pattern_names_returns_all_registered() {
        let reg = ConstraintRegistry::default_registry();
        let names = reg.pattern_names();
        assert!(
            names.len() >= 30,
            "expected >= 30 patterns, got {}",
            names.len()
        );
        assert!(names.contains(&"single_table".to_string()));
        assert!(names.contains(&"between".to_string()));
        assert!(names.contains(&"inner_join".to_string()));
    }

    #[test]
    fn distinct_can_be_composed() {
        // With symmetric composition, DISTINCT can be composed with other
        // patterns because compose keeps all projections — ORDER BY columns
        // will be in the SELECT list, avoiding MySQL error 3065.
        let config = GeneratorConfig {
            reuse_preference: 0.0,
            ..Default::default()
        };
        let mut generator = Generator::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let filter = SelectionFilter {
            required_tags: vec!["distinct"],
            ..Default::default()
        };

        let mut any_composed = false;
        for _ in 0..50 {
            let result = generator.generate_with_ddl_filtered(&mut entropy, &filter);
            if let Ok(output) = result
                && output.pattern_name.contains('+')
            {
                any_composed = true;
            }
        }
        // It's not guaranteed to compose every time (50% chance of target=0),
        // but over 50 iterations we should see at least one composition.
        assert!(
            any_composed,
            "distinct should be composable with other patterns"
        );
    }

    #[test]
    fn composition_includes_previously_blocked_patterns() {
        // Verify that patterns which were previously blocked from composition
        // (aggregates, joins, subqueries) can now be composed.
        let config = GeneratorConfig {
            reuse_preference: 0.0,
            ..Default::default()
        };
        let mut generator = Generator::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(2024);
        let mut entropy = Entropy::new(&mut rng);

        let mut saw_agg_composed = false;
        let mut saw_join_composed = false;
        let mut saw_function_composed = false;

        for _ in 0..200 {
            let result = generator.generate_with_ddl(&mut entropy);
            if let Ok(output) = result
                && output.pattern_name.contains('+')
            {
                let parts: Vec<&str> = output.pattern_name.split('+').collect();
                for part in &parts {
                    if [
                        "count",
                        "sum",
                        "avg",
                        "min_max",
                        "count_distinct",
                        "aggregate_with_group_by",
                        "having_clause",
                        "multi_aggregate",
                        "in_list_aggregate",
                    ]
                    .contains(part)
                    {
                        saw_agg_composed = true;
                    }
                    if [
                        "inner_join",
                        "left_join",
                        "self_join",
                        "cross_join",
                        "multi_join",
                    ]
                    .contains(part)
                    {
                        saw_join_composed = true;
                    }
                    if [
                        "coalesce",
                        "concat",
                        "substring",
                        "round",
                        "length",
                        "month",
                        "dayofweek",
                        "greatest",
                        "ifnull",
                    ]
                    .contains(part)
                    {
                        saw_function_composed = true;
                    }
                }
            }
        }

        assert!(
            saw_agg_composed,
            "expected at least one aggregate pattern composed in 200 queries"
        );
        assert!(
            saw_join_composed,
            "expected at least one join pattern composed in 200 queries"
        );
        assert!(
            saw_function_composed,
            "expected at least one function pattern composed in 200 queries"
        );
    }

    #[test]
    fn generator_is_deterministic_under_fixed_seed() {
        // Determinism regression test: two Generators seeded identically
        // must produce byte-equal SQL streams. This catches accidental
        // dependence on `rand::rng()` (non-deterministic) or on iteration
        // order of unstable collections, which earlier tests would have
        // missed because they only asserted shape/counts.
        fn run_n(seed: u64, n: usize) -> Vec<String> {
            let config = GeneratorConfig {
                reuse_preference: 0.0,
                ..Default::default()
            };
            let mut generator = Generator::new(Dialect::MySQL, config);
            let mut rng = SmallRng::seed_from_u64(seed);
            let mut entropy = Entropy::new(&mut rng);
            let mut sql = Vec::with_capacity(n);
            for _ in 0..n {
                if let Ok(output) = generator.generate_with_ddl(&mut entropy) {
                    sql.push(output.query.display(Dialect::MySQL).to_string());
                }
            }
            sql
        }
        let a = run_n(2024, 30);
        let b = run_n(2024, 30);
        assert!(!a.is_empty(), "generator should produce at least one query");
        assert_eq!(a, b, "same seed must produce byte-equal SQL stream");
    }

    #[test]
    fn self_join_generates_via_default_registry() {
        let mut generator = Generator::new(Dialect::MySQL, GeneratorConfig::default());
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let filter = SelectionFilter {
            required_tags: vec!["self_join"],
            ..Default::default()
        };

        let result = generator.generate_with_ddl_filtered(&mut entropy, &filter);
        assert!(result.is_ok(), "self_join generation failed: {result:?}");

        let output = result.expect("checked");
        let sql = output.query.display(Dialect::MySQL).to_string();
        assert!(sql.contains(" AS "), "self-join should use aliases: {sql}");
        assert!(sql.contains("JOIN"), "self-join should contain JOIN: {sql}");
    }

    #[test]
    fn function_patterns_generate_through_pipeline() {
        let config = GeneratorConfig {
            reuse_preference: 0.0,
            ..Default::default()
        };
        let mut generator = Generator::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let filter = SelectionFilter {
            required_tags: vec!["function"],
            ..Default::default()
        };

        // Generate 20 queries, all should succeed
        let mut generated_names = Vec::new();
        for _ in 0..20 {
            let result = generator.generate_with_ddl_filtered(&mut entropy, &filter);
            assert!(
                result.is_ok(),
                "function pattern generation failed: {result:?}"
            );
            generated_names.push(result.expect("checked").pattern_name);
        }

        // Should have generated a variety of function patterns
        assert!(
            generated_names.iter().any(|n| n.contains("concat")
                || n.contains("coalesce")
                || n.contains("round")
                || n.contains("length")
                || n.contains("substring")
                || n.contains("ifnull")
                || n.contains("month")
                || n.contains("dayofweek")
                || n.contains("greatest")),
            "expected function patterns, got: {generated_names:?}"
        );
    }

    #[test]
    fn multi_aggregate_generates_through_pipeline() {
        let config = GeneratorConfig {
            reuse_preference: 0.0,
            ..Default::default()
        };
        let mut generator = Generator::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let filter = SelectionFilter {
            // Require group_by too: the multi_aggregate tag also matches
            // multi_aggregate_no_group_by, so composition can otherwise select
            // the no-GROUP-BY sibling as the base pattern, making this test
            // sensitive to registry size via the seeded selection stream.
            required_tags: vec!["multi_aggregate", "group_by"],
            ..Default::default()
        };

        let result = generator.generate_with_ddl_filtered(&mut entropy, &filter);
        assert!(
            result.is_ok(),
            "multi_aggregate generation failed: {result:?}"
        );
        let output = result.expect("checked");
        let sql = output.query.display(Dialect::MySQL).to_string();
        let sql_upper = sql.to_uppercase();
        assert!(sql_upper.contains("COUNT("), "expected COUNT in: {sql}");
        assert!(sql_upper.contains("SUM("), "expected SUM in: {sql}");
        assert!(
            sql_upper.contains("GROUP BY"),
            "expected GROUP BY in: {sql}"
        );
    }

    #[test]
    fn readyset_compatible_excludes_self_join() {
        let config = GeneratorConfig {
            reuse_preference: 0.0,
            readyset_compatible: true,
            ..Default::default()
        };
        let mut generator = Generator::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let filter = SelectionFilter {
            required_tags: vec!["self_join"],
            ..Default::default()
        };

        // self_join should always fail due to readyset compat rules
        for _ in 0..5 {
            let result = generator.generate_with_ddl_filtered(&mut entropy, &filter);
            assert!(
                result.is_err(),
                "self_join should be rejected with readyset_compatible=true"
            );
        }
    }

    #[test]
    fn readyset_compatible_allows_regular_patterns() {
        let config = GeneratorConfig {
            reuse_preference: 0.0,
            readyset_compatible: true,
            ..Default::default()
        };
        let mut generator = Generator::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        // Regular patterns should still work
        for _ in 0..20 {
            let result = generator.generate_with_ddl(&mut entropy);
            assert!(result.is_ok(), "generation failed: {result:?}");
        }
    }

    #[test]
    fn paginate_generates_through_pipeline() {
        let config = GeneratorConfig {
            reuse_preference: 0.0,
            ..Default::default()
        };
        let mut generator = Generator::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        let filter = SelectionFilter {
            required_tags: vec!["paginate"],
            ..Default::default()
        };

        let result = generator.generate_with_ddl_filtered(&mut entropy, &filter);
        assert!(result.is_ok(), "paginate generation failed: {result:?}");
        let output = result.expect("checked");
        let sql = output.query.display(Dialect::MySQL).to_string();
        assert!(sql.contains("ORDER BY"), "expected ORDER BY in: {sql}");
        assert!(sql.contains("LIMIT"), "expected LIMIT in: {sql}");
        assert!(sql.contains("OFFSET"), "expected OFFSET in: {sql}");
    }

    #[test]
    fn subquery_patterns_generate_valid_sql() {
        // Verify all four subquery patterns resolve to valid SQL.
        let patterns: Vec<(&str, crate::pattern::Pattern)> = vec![
            (
                "exists_subquery",
                crate::registry::subqueries::exists_subquery(),
            ),
            ("in_subquery", crate::registry::subqueries::in_subquery()),
            (
                "scalar_subquery",
                crate::registry::subqueries::scalar_subquery(),
            ),
            (
                "join_subquery",
                crate::registry::subqueries::join_subquery(),
            ),
            (
                "not_in_subquery",
                crate::registry::subqueries::not_in_subquery(),
            ),
        ];

        for (name, pattern) in &patterns {
            let config = GeneratorConfig {
                reuse_preference: 0.0,
                ..Default::default()
            };
            let mut state = crate::state::GenerationState::new(Dialect::MySQL, config);
            let recipe = pattern.to_recipe(0);
            let mut rng = SmallRng::seed_from_u64(42);
            let mut entropy = Entropy::new(&mut rng);
            let output = crate::resolver::try_resolve(&recipe, &mut state, &mut entropy)
                .unwrap_or_else(|e| panic!("{name} failed to resolve: {e}"));
            let sql = output.query.display(Dialect::MySQL).to_string();
            assert!(sql.contains("SELECT"), "{name}: {sql}");
        }
    }

    #[test]
    fn composed_recipe_resolves_to_combined_sql() {
        let between = crate::registry::filters::between();
        let count = crate::registry::aggregates::count();
        let recipe_base = between.to_recipe(0);
        let composed = recipe_base.compose(&count);

        let config = GeneratorConfig {
            reuse_preference: 0.0,
            ..Default::default()
        };
        let mut state = GenerationState::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);
        let output = resolver::resolve(
            &composed.constraints,
            &composed.var_kinds,
            &mut state,
            &mut entropy,
        )
        .expect("composed recipe should resolve");
        let sql = output.query.display(Dialect::MySQL).to_string();
        assert!(
            sql.to_uppercase().contains("BETWEEN"),
            "expected BETWEEN in: {sql}"
        );
        assert!(
            sql.to_uppercase().contains("COUNT("),
            "expected COUNT in: {sql}"
        );
    }

    #[test]
    fn generated_columns_never_use_timestamp_type() {
        // SqlType::Timestamp causes timezone conversion bugs in Readyset
        // (backend.rs calls to_local() which shifts by system timezone).
        // The generator should only create SqlType::DateTime columns.
        let config = GeneratorConfig {
            reuse_preference: 0.0,
            ..Default::default()
        };
        let mut generator = Generator::new(Dialect::MySQL, config);
        let mut rng = SmallRng::seed_from_u64(42);
        let mut entropy = Entropy::new(&mut rng);

        for i in 0..50 {
            let _ = generator.generate_with_ddl(&mut entropy);
            for (table_name, table) in generator.state().tables() {
                for (col_name, col) in &table.columns {
                    assert!(
                        !matches!(col.sql_type, SqlType::Timestamp),
                        "iteration {i}: table {table_name} column {col_name} \
                         uses SqlType::Timestamp which triggers timezone bugs; \
                         use SqlType::DateTime(None) instead"
                    );
                }
            }
        }
    }

    #[test]
    fn register_errors_on_example_cell_wrong_kind() {
        use crate::constraint::{DialectSupport, ExampleCell, ExampleValue};
        use crate::pattern::PatternBuilder;

        let mut b = PatternBuilder::new("bad");
        let t = b.table();
        // Intentionally reference a Relation var (t), not a Column / Param.
        b.example(
            "bad cell",
            DialectSupport::Both,
            vec![ExampleCell {
                var: t,
                value: ExampleValue::Literal("x"),
            }],
        );
        let p = b.build();
        let mut reg = ConstraintRegistry::new();
        let err = reg.register(p).unwrap_err();
        assert!(
            matches!(
                err,
                PatternRegistrationError::ExampleCellWrongVarKind { .. }
            ),
            "expected ExampleCellWrongVarKind, got: {err:?}"
        );
    }

    #[test]
    fn register_errors_on_example_cell_var_out_of_range() {
        use crate::constraint::{DialectSupport, ExampleCell, ExampleValue};
        use crate::pattern::PatternBuilder;
        use crate::var::VarId;

        let mut b = PatternBuilder::new("oob");
        let t = b.table();
        let _c = b.column(t);
        // Reference a var that doesn't exist (well past the allocator's end).
        b.example(
            "oob cell",
            DialectSupport::Both,
            vec![ExampleCell {
                var: VarId(999),
                value: ExampleValue::Literal("x"),
            }],
        );
        let p = b.build();
        let mut reg = ConstraintRegistry::new();
        let err = reg.register(p).unwrap_err();
        assert!(
            matches!(
                err,
                PatternRegistrationError::ExampleCellVarOutOfRange { .. }
            ),
            "expected ExampleCellVarOutOfRange, got: {err:?}"
        );
    }

    #[test]
    fn register_errors_on_example_column_not_typed() {
        use crate::constraint::{DialectSupport, ExampleCell, ExampleValue};
        use crate::pattern::PatternBuilder;

        // A column example cell on a column with no ColumnTypeClass: the
        // literal would land on a randomly-chosen type at resolution time.
        let mut b = PatternBuilder::new("untyped");
        let t = b.table();
        let c = b.column(t);
        b.from(t);
        b.project_column(c, t);
        b.example(
            "untyped column",
            DialectSupport::Both,
            vec![ExampleCell {
                var: c,
                value: ExampleValue::Literal("1"),
            }],
        );
        let p = b.build();
        let mut reg = ConstraintRegistry::new();
        let err = reg.register(p).unwrap_err();
        assert!(
            matches!(err, PatternRegistrationError::ExampleColumnNotTyped { .. }),
            "expected ExampleColumnNotTyped, got: {err:?}"
        );
    }

    #[test]
    fn register_errors_on_example_literal_type_mismatch() {
        use crate::constraint::{DialectSupport, ExampleCell, ExampleValue, TypeClass};
        use crate::pattern::PatternBuilder;

        // A non-numeric literal pinned to an integer column would panic the
        // oracle's parse_literal mid-run; reject it at registration instead.
        let mut b = PatternBuilder::new("badlit");
        let t = b.table();
        let c = b.column(t);
        b.column_type_class(c, TypeClass::Integer);
        b.from(t);
        b.project_column(c, t);
        b.example(
            "non-numeric literal on integer column",
            DialectSupport::Both,
            vec![ExampleCell {
                var: c,
                value: ExampleValue::Literal("abc"),
            }],
        );
        let p = b.build();
        let mut reg = ConstraintRegistry::new();
        let err = reg.register(p).unwrap_err();
        assert!(
            matches!(
                err,
                PatternRegistrationError::ExampleLiteralTypeMismatch { .. }
            ),
            "expected ExampleLiteralTypeMismatch, got: {err:?}"
        );
    }
}
