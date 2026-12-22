use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::convert::TryFrom;
use std::hash::{Hash, Hasher};
use std::vec::Vec;
use std::{iter, mem};

use common::{DfValue, IndexType};
use readyset_client::{PlaceholderIdx, ViewPlaceholder};
use readyset_data::Dialect;
use readyset_errors::{
    internal, invalid_query, invalid_query_err, invariant, invariant_eq, no_table_for_col,
    unsupported, unsupported_err, ReadySetResult,
};
use readyset_sql::analysis::visit_mut::{walk_expr, VisitorMut};
use readyset_sql::analysis::{is_aggregate, ReferredColumns, ReferredTables};
use readyset_sql::ast::{
    self, BinaryOperator, Column, Expr, FieldDefinitionExpr, FieldReference, FunctionExpr, InValue,
    ItemPlaceholder, JoinConstraint, JoinOperator, JoinRightSide, LimitClause, Literal, NullOrder,
    OrderBy, OrderType, Relation, SelectMetadata, SelectStatement, SqlIdentifier, TableExpr,
    TableExprInner,
};
use readyset_sql::DialectDisplay;
use readyset_sql_passes::{
    const_eval_to_dfvalue, eval_constant_expr, is_correlated, is_predicate, map_aggregates,
    LogicalOp,
};

use super::mir::{self, PAGE_NUMBER_COL};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct LiteralColumn {
    pub name: SqlIdentifier,
    pub table: Option<Relation>,
    pub value: Literal,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ExprColumn {
    pub name: SqlIdentifier,
    pub table: Option<Relation>,
    pub expression: Expr,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum OutputColumn {
    Data {
        alias: SqlIdentifier,
        column: Column,
    },
    Literal(LiteralColumn),
    Expr(ExprColumn),
}

impl OutputColumn {
    /// Returns the final projected name for this [`OutputColumn`]
    pub fn name(&self) -> &str {
        match self {
            OutputColumn::Data { alias, .. } => alias,
            OutputColumn::Literal(LiteralColumn { name, .. }) => name,
            OutputColumn::Expr(ExprColumn { name, .. }) => name,
        }
    }

    /// Convert this [`OutputColumn`] into an [`Expr`], consuming it
    pub fn into_expr(self) -> Expr {
        match self {
            OutputColumn::Data { column, .. } => Expr::Column(column),
            OutputColumn::Literal(LiteralColumn { value, .. }) => Expr::Literal(value),
            OutputColumn::Expr(ExprColumn { expression, .. }) => expression,
        }
    }
}

impl PartialOrd for OutputColumn {
    fn partial_cmp(&self, other: &OutputColumn) -> Option<Ordering> {
        match *self {
            OutputColumn::Expr(ExprColumn {
                ref name,
                ref table,
                ..
            })
            | OutputColumn::Data {
                column:
                    Column {
                        ref name,
                        ref table,
                        ..
                    },
                ..
            }
            | OutputColumn::Literal(LiteralColumn {
                ref name,
                ref table,
                ..
            }) => match *other {
                OutputColumn::Expr(ExprColumn {
                    name: ref other_name,
                    table: ref other_table,
                    ..
                })
                | OutputColumn::Data {
                    column:
                        Column {
                            name: ref other_name,
                            table: ref other_table,
                            ..
                        },
                    ..
                }
                | OutputColumn::Literal(LiteralColumn {
                    name: ref other_name,
                    table: ref other_table,
                    ..
                }) => {
                    if table.is_some() && other_table.is_some() {
                        match table.cmp(other_table) {
                            Ordering::Equal => Some(name.cmp(other_name)),
                            x => Some(x),
                        }
                    } else if table.is_none() && other_table.is_none() {
                        Some(name.cmp(other_name))
                    } else {
                        None
                    }
                }
            },
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct WindowFunction {
    pub function: FunctionExpr,
    pub partition_by: Vec<Expr>,
    pub order_by: Vec<(Expr, OrderType, NullOrder)>,
    pub alias: SqlIdentifier,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct JoinRef {
    pub src: Relation,
    pub dst: Relation,
}

/// An equality predicate on two columns, used as the key for a join
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct JoinPredicate {
    pub left: Column,
    pub right: Column,
}

/// An individual column on which a query is parameterized
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct Parameter {
    pub col: Column,
    pub op: BinaryOperator,
    pub placeholder_idx: Option<PlaceholderIdx>,
}

/// The source of data for a query graph relation.
#[derive(Clone, Debug, Hash, PartialEq)]
pub enum RelationSource {
    /// A base table — data comes from an existing table in the schema.
    Table,
    /// A subquery — data comes from an inline SELECT.
    Subquery(Box<QueryGraph>),
    /// A VALUES clause — data comes from inline constant rows.
    Values(ValuesClause),
}

#[derive(Clone, Debug, Hash, PartialEq)]
pub struct QueryGraphNode {
    pub relation: Relation,
    pub predicates: Vec<Expr>,
    pub columns: Vec<Column>,
    pub parameters: Vec<Parameter>,
    /// The source of data for this relation (base table, subquery, or VALUES clause)
    pub source: RelationSource,
}

/// Represents a VALUES clause with its rows and column aliases
#[derive(Clone, Debug, Hash, PartialEq)]
pub struct ValuesClause {
    /// The constant rows (each row is a vector of expressions that evaluate to constants)
    pub rows: Vec<Vec<Literal>>,
    /// The column names (from the column aliases)
    pub column_names: Vec<SqlIdentifier>,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub enum QueryGraphEdge {
    Join {
        on: Vec<JoinPredicate>,
    },
    LeftJoin {
        on: Vec<JoinPredicate>,
        /// Predicates which are local to the left-hand side of the left join.
        left_local_preds: Vec<Expr>,
        /// Predicates which are local to the right-hand side of the left join.
        right_local_preds: Vec<Expr>,
        /// Global predicates mentioned in the ON clause of the join
        global_preds: Vec<Expr>,
        /// Parameters mentioned in the ON clause of the join
        params: Vec<Parameter>,
    },
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct Pagination {
    pub order: Option<Vec<(Expr, OrderType, NullOrder)>>,
    pub limit: usize,
    pub offset: Option<ViewPlaceholder>,
}

/// Description of the lookup key for a view
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewKey {
    /// The list of key columns for the view, and for each column a description of how that column
    /// maps back to a placeholder in the original query, if at all
    pub columns: Vec<(mir::Column, ViewPlaceholder)>,

    /// The selected index type for the view
    pub index_type: IndexType,
}

#[derive(Clone, Debug, PartialEq)]
// NOTE: Keep in mind this struct has a custom Hash impl - when changing it, remember to update that
// as well!
// TODO(aspen): impl Arbitrary for this struct so we can make a proptest for that
pub struct QueryGraph {
    /// Relations mentioned in the query.
    pub relations: HashMap<Relation, QueryGraphNode>,
    /// Joins in the query.
    pub edges: HashMap<(Relation, Relation), QueryGraphEdge>,
    /// Whether the query has a `DISTINCT` in the `SELECT` clause
    pub distinct: bool,
    /// Aggregates in the query, represented as a map from the aggregate function to the alias for
    /// that aggregate function
    ///
    /// If a single aggregate is projected as multiple aliases, only one will appear in this map,
    /// but both will appear in `self.columns` as [`OutputColumn::Data`] referencing that alias
    pub aggregates: HashMap<FunctionExpr, SqlIdentifier>,
    /// Set of expressions that appear in the GROUP BY clause
    pub group_by: HashSet<Expr>,
    /// Final set of projected columns in this query; may include literals in addition to the
    /// columns reflected in individual relations' `QueryGraphNode` structures.
    pub columns: Vec<OutputColumn>,
    /// Fields projected by the original query
    // TODO: Sort out the difference between this and `columns`
    pub fields: Vec<FieldDefinitionExpr>,
    /// Row of default values to return on an empty result set, for example if we're aggregating
    /// and no rows are found
    pub default_row: Option<Vec<DfValue>>,
    /// Establishes an order for join predicates. Each join predicate can be identified by
    /// its (src, dst) pair
    pub join_order: Vec<JoinRef>,
    /// Global predicates (not associated with a particular relation)
    pub global_predicates: Vec<Expr>,
    /// HAVING predicates (like global predicates, but applied after aggregate functions)
    pub having_predicates: Vec<Expr>,
    /// The list of columns and directionsj that the query is ordering by, if any
    pub order: Option<Vec<(Column, OrderType, NullOrder)>>,
    /// Window Functions specified in the query
    pub window_functions: Vec<WindowFunction>,
    /// The pagination (order, limit, offset) for the query, if any
    pub pagination: Option<Pagination>,
    /// True if the query is correlated (is a subquery that refers to columns in an outer query)
    pub is_correlated: bool,
    /// True if the adapter rewrote a WHERE IN clause to an equality. In this case
    /// post-lookup operations are required for correctness
    pub collapsed_where_in: bool,
}

impl QueryGraph {
    /// Returns the set of columns on which this query is parameterized. They can come from
    /// multiple tables involved in the query.
    /// Does not include limit or offset parameters on which this query may be parameterized.
    pub fn parameters(&self) -> Vec<&Parameter> {
        self.relations
            .values()
            .flat_map(|qgn| qgn.parameters.iter())
            .collect()
    }

    /// Construct a representation of the lookup key of a view for this query graph, based on the
    /// parameters in this query and the page number if this query is parameterized on an offset
    /// key.
    pub(crate) fn view_key(&self, config: &mir::Config) -> ReadySetResult<ViewKey> {
        let offset = self.pagination.as_ref().and_then(|p| p.offset);
        if self.parameters().is_empty() {
            if let Some(offset) = offset {
                Ok(ViewKey {
                    columns: vec![(mir::Column::named(PAGE_NUMBER_COL.clone()), offset)],
                    index_type: IndexType::HashMap,
                })
            } else {
                Ok(ViewKey {
                    columns: vec![],
                    index_type: IndexType::HashMap,
                })
            }
        } else {
            let mut parameters = self.parameters();

            // Sort the parameters to put equal comparisons first, to take advantage of
            // lexicographic key ordering for queries that mix equality and range comparisons
            parameters.sort_by(|param1, param2| {
                match (param1.op, param2.op) {
                    // All equal operators go first
                    (BinaryOperator::Equal, _) => Ordering::Less,
                    (_, BinaryOperator::Equal) => Ordering::Greater,
                    // sort_by is stable, so if we return Equal we just leave things
                    // in the same order
                    (_, _) => Ordering::Equal,
                }
                // then sort by column, so that later when we iterate parameters with the same
                // column but different comparisons are adjacent, allowing us to detect
                // BETWEEN-style comparisons
                .then_with(|| param1.col.cmp(&param2.col))
            });

            /// Given the current IndexType and the next operator in the query, resolve the
            /// IndexType for the query
            fn resolve_index_type(
                current_index_type: Option<IndexType>,
                operator: BinaryOperator,
                config: &mir::Config,
            ) -> ReadySetResult<Option<IndexType>> {
                let new_index_type = Some(IndexType::for_operator(operator).ok_or_else(|| {
                    unsupported_err!("Unsupported binary operator `{}`", operator)
                })?);
                if !config.allow_mixed_comparisons
                    && current_index_type.is_some()
                    && current_index_type != new_index_type
                {
                    unsupported!("Conflicting binary operators in query");
                } else {
                    // TODO: resolve index type rather than overwriting the old value
                    Ok(new_index_type)
                }
            }

            /// Combine a `ViewPlaceholder` generated from a column-placeholder comparison and a new
            /// `Parameter`.
            ///
            /// This function should only be called with a `ViewPlaceholder` and `Parameter` that
            /// refer to the same column.
            fn combine_comparisons(
                current_view_placeholder: &ViewPlaceholder,
                new_param: &Parameter,
            ) -> Option<ViewPlaceholder> {
                match (current_view_placeholder, new_param) {
                    (
                        ViewPlaceholder::OneToOne(idx, BinaryOperator::GreaterOrEqual),
                        Parameter {
                            op: BinaryOperator::LessOrEqual,
                            placeholder_idx: Some(ref placeholder_idx),
                            ..
                        },
                    ) => Some(ViewPlaceholder::Between(*idx, *placeholder_idx)),
                    (
                        ViewPlaceholder::OneToOne(idx, BinaryOperator::LessOrEqual),
                        Parameter {
                            op: BinaryOperator::GreaterOrEqual,
                            placeholder_idx: Some(ref placeholder_idx),
                            ..
                        },
                    ) => Some(ViewPlaceholder::Between(*placeholder_idx, *idx)),
                    _ => None,
                }
            }

            let (index_type, mut columns) = parameters.into_iter().try_fold(
                (None, vec![]),
                |(index_type, mut columns), param| -> ReadySetResult<_> {
                    let index_type = resolve_index_type(index_type, param.op, config)?;
                    match columns.last_mut() {
                        // If the last two columns match and have different operators
                        Some((col, placeholder))
                            if *col == param.col
                                && matches!(placeholder, ViewPlaceholder::OneToOne(_, ref op) if *op != param.op) =>
                        {
                            // Try to combine the one-to-one placeholder with the given param into
                            // a between placeholder
                            if let Some(p) = combine_comparisons(placeholder, param) {
                                *placeholder = p;
                            } else {
                                // If the param and placeholder aren't a <= and >= pair, just tack
                                // on the param as another one-to-one placeholder
                                columns.push((
                                    mir::Column::from(param.col.clone()),
                                    param
                                        .placeholder_idx
                                        .map(|idx| ViewPlaceholder::OneToOne(idx, param.op))
                                        .unwrap_or(ViewPlaceholder::Generated),
                                ));
                            }
                        }
                        // Otherwise, add a new ViewPlaceholder and continue
                        _ => {
                            columns.push((
                                mir::Column::from(param.col.clone()),
                                param
                                    .placeholder_idx
                                    .map(|idx| ViewPlaceholder::OneToOne(idx, param.op))
                                    .unwrap_or(ViewPlaceholder::Generated),
                            ));
                        }
                    }
                    Ok((index_type, columns))
                },
            )?;

            if let Some(offset) = offset {
                if index_type == Some(IndexType::BTreeMap) {
                    unsupported!("Readyset does not support Pagination and range queries")
                } else {
                    columns.push((mir::Column::named(PAGE_NUMBER_COL.clone()), offset));
                }
            }

            #[allow(clippy::expect_used)]
            Ok(ViewKey {
                columns,
                index_type: index_type.expect("Checked self.parameters() isn't empty above"),
            })
        }
    }
}

#[allow(clippy::derived_hash_with_manual_eq)]
impl Hash for QueryGraph {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // sorted iteration over relations, edges to ensure consistent hash
        let mut rels: Vec<(&Relation, &QueryGraphNode)> = self.relations.iter().collect();
        rels.sort_by(|a, b| a.0.cmp(b.0));
        rels.hash(state);
        let mut edges: Vec<(&(Relation, Relation), &QueryGraphEdge)> = self.edges.iter().collect();
        edges.sort_by(|(a, _), (b, _)| match a.0.cmp(&b.0) {
            Ordering::Equal => a.1.cmp(&b.1),
            x => x,
        });
        edges.hash(state);

        self.distinct.hash(state);

        let mut group_by = self.group_by.iter().collect::<Vec<_>>();
        group_by.sort();
        group_by.hash(state);

        let mut aggregates = self.aggregates.iter().collect::<Vec<_>>();
        aggregates.sort_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
        aggregates.hash(state);

        // these fields are Vecs, so already ordered
        self.columns.hash(state);
        self.fields.hash(state);
        self.default_row.hash(state);
        self.join_order.hash(state);
        self.window_functions.hash(state);
        self.global_predicates.hash(state);
        self.having_predicates.hash(state);
        self.order.hash(state);
        self.pagination.hash(state);
        self.is_correlated.hash(state);
        self.collapsed_where_in.hash(state);
    }
}

/// Splits top level conjunctions into multiple predicates
fn split_conjunctions<'a, T>(ces: T) -> Vec<Expr>
where
    T: Iterator<Item = &'a Expr>,
{
    let mut new_ces = Vec::new();
    for ce in ces {
        match ce {
            Expr::BinaryOp {
                op: BinaryOperator::And,
                lhs,
                rhs,
            } => {
                new_ces.extend(split_conjunctions(iter::once(&**lhs)));
                new_ces.extend(split_conjunctions(iter::once(&**rhs)));
            }
            _ => {
                new_ces.push(ce.clone());
            }
        }
    }

    new_ces
}

/// Whether a placeholder appears anywhere in either operand's expression tree, so that row-wise
/// comparisons and the expressions inside their positions are covered too.
fn contains_placeholder(lhs: &Expr, rhs: &Expr) -> bool {
    [lhs, rhs]
        .into_iter()
        .any(|e| e.is_placeholder() || e.recursive_subexpressions().any(Expr::is_placeholder))
}

/// Whether a row comparison can become lookup parameters: an equality pairing a column with a
/// placeholder in every position. Any other row comparison has to be handled as a predicate.
///
/// The operator is part of the test because a parameter is emitted per position, which conjoins the
/// positions. That is what `=` means, but `(a, b) < ($1, $2)` compares lexicographically and is not
/// `a < $1 AND b < $2`.
fn row_becomes_parameters(op: BinaryOperator, lhs: &[Expr], rhs: &[Expr]) -> bool {
    op == BinaryOperator::Equal
        && lhs.len() == rhs.len()
        && lhs.iter().all(|e| matches!(e, Expr::Column(_)))
        && rhs.iter().all(Expr::is_placeholder)
}

/// Whether an operand is a NULL literal, which is what separates `IS [NOT] NULL` from a null-safe
/// comparison written with the same operators.
fn is_null_literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(Literal::Null))
}

// 1. Extract any predicates with placeholder parameters. We push these down to the edge nodes,
//    since we cannot instantiate the parameters inside the data flow graph (except for
//    non-materialized nodes).
// 2. Extract local predicates
// 3. Collect remaining predicates as global predicates
fn classify_conditionals(
    ce: &Expr,
    local: &mut HashMap<Relation, Vec<Expr>>,
    global: &mut Vec<Expr>,
    params: &mut Vec<Parameter>,
) -> ReadySetResult<()> {
    // Handling OR and AND expressions requires some care as there are some corner cases.
    //    a) we don't support OR expressions with predicates with placeholder parameters,
    //       because these expressions are meaningless in the Readyset context.
    //    b) we don't support OR expressions with join predicates because they are weird and
    //       too hard.
    //    c) we don't support OR expressions between different tables (e.g table1.x = 1 OR
    //       table2.y= 42). this is a global predicate according to finkelstein algorithm
    //       and we don't support these yet.

    match ce {
        Expr::BinaryOp { op, lhs, rhs } => {
            if let Ok(op) = LogicalOp::try_from(*op) {
                // first, we recurse on both sides, collected the result of nested predicate
                // analysis in separate collections. What do do with these depends
                // on whether we're an AND or an OR clause:
                //  1) AND can be split into separate local predicates one one or more tables
                //  2) OR predictes must be preserved in their entirety, and we only use the nested
                //     local predicates discovered to decide if the OR is over one table (so it can
                //     remain a local predicate) or over several (so it must be a global predicate)
                let mut new_params = Vec::new();
                let mut new_local = HashMap::new();
                let mut new_global = Vec::new();

                classify_conditionals(
                    lhs.as_ref(),
                    &mut new_local,
                    &mut new_global,
                    &mut new_params,
                )?;
                classify_conditionals(
                    rhs.as_ref(),
                    &mut new_local,
                    &mut new_global,
                    &mut new_params,
                )?;

                match op {
                    LogicalOp::And => {
                        //
                        for (t, ces) in new_local {
                            // conjunction, check if either side had a local predicate
                            invariant!(
                                ces.len() <= 2,
                                "can only combine two or fewer ConditionExpr's"
                            );
                            if ces.len() == 2 {
                                #[allow(clippy::unwrap_used)] // checked ces.len() first
                                let new_ce = Expr::BinaryOp {
                                    op: BinaryOperator::And,
                                    lhs: Box::new(ces.first().unwrap().clone()),
                                    rhs: Box::new(ces.last().unwrap().clone()),
                                };

                                let e = local.entry(t).or_default();
                                e.push(new_ce);
                            } else {
                                let e = local.entry(t).or_default();
                                e.extend(ces);
                            }
                        }

                        // one side of the AND might be a global predicate, so we need to keep
                        // new_global around
                        global.extend(new_global);
                    }
                    LogicalOp::Or => {
                        if !new_params.is_empty() {
                            unsupported!(
                                "can't handle OR expressions between query parameter predicates"
                            );
                        }
                        if new_local.keys().len() == 1 && new_global.is_empty() {
                            // OR over a single table => local predicate
                            // just checked that new_local has one entry
                            #[allow(clippy::unwrap_used)]
                            let (t, ces) = new_local.into_iter().next().unwrap();
                            if ces.len() != 2 {
                                unsupported!("should combine only 2 ConditionExpr's");
                            }
                            #[allow(clippy::unwrap_used)] // ces.len() == 2
                            let new_ce = Expr::BinaryOp {
                                lhs: Box::new(ces.first().unwrap().clone()),
                                op: BinaryOperator::Or,
                                rhs: Box::new(ces.last().unwrap().clone()),
                            };

                            let e = local.entry(t).or_default();
                            e.push(new_ce);
                        } else {
                            // OR between different tables => global predicate
                            global.push(ce.clone())
                        }
                    }
                }

                params.extend(new_params);
            } else if is_predicate(op) {
                // A null-safe equality against a placeholder cannot become a view key: reader
                // lookups drop a NULL key rather than matching NULL, so `IS NOT DISTINCT FROM $1`
                // bound to NULL would return no rows where it should return the NULL ones --
                // which is the entire reason to write the predicate that way. Proxy instead.
                //
                // `IS [NOT] NULL` reaches here under the same two operators, and stays supported:
                // it compares against a literal rather than a bound value, and `x IS NOT DISTINCT
                // FROM NULL` says exactly what `x IS NULL` says.
                if matches!(op, BinaryOperator::Is | BinaryOperator::IsNot)
                    && contains_placeholder(lhs.as_ref(), rhs.as_ref())
                    && !is_null_literal(lhs.as_ref())
                    && !is_null_literal(rhs.as_ref())
                {
                    unsupported!("IS [NOT] DISTINCT FROM against a placeholder");
                }
                match (&**lhs, &**rhs) {
                    // Atomic selection predicate: Column compared to a Placeholder
                    (Expr::Column(lf), Expr::Literal(Literal::Placeholder(placeholder))) => {
                        let idx = match placeholder {
                            ItemPlaceholder::DollarNumber(idx) => Some(*idx as usize),
                            _ => None,
                        };
                        params.push(Parameter {
                            col: lf.clone(),
                            op: *op,
                            placeholder_idx: idx,
                        });
                    }

                    // Row comparisons of unequal arity are malformed SQL that the upstream
                    // rejects outright. Every arm below pairs the sides position by position,
                    // so send the query to fallback rather than compare a truncation.
                    (
                        Expr::Row {
                            exprs: lhs_exprs, ..
                        },
                        Expr::Row {
                            exprs: rhs_exprs, ..
                        },
                    ) if lhs_exprs.len() != rhs_exprs.len() => {
                        unsupported!("row comparison with unequal arity");
                    }

                    // A row that mixes placeholders with other expressions is only partly
                    // parameterizable, and can be handled neither way: taking the parameter path
                    // below would silently drop the positions it cannot convert, and a
                    // placeholder cannot be lowered into a filter expression. Send the query to
                    // fallback instead of answering it wrong.
                    (
                        Expr::Row {
                            exprs: lhs_exprs, ..
                        },
                        Expr::Row {
                            exprs: rhs_exprs, ..
                        },
                    ) if [lhs_exprs, rhs_exprs].into_iter().any(|row| {
                        row.iter().any(Expr::is_placeholder)
                            && !row.iter().all(Expr::is_placeholder)
                    }) =>
                    {
                        unsupported!("row comparison mixing placeholders with other expressions");
                    }

                    // A placeholder can only key a lookup, so a row comparison that holds one
                    // anywhere, even inside an expression at one of its positions, but cannot take
                    // the parameter path below has no way to evaluate it.
                    (
                        Expr::Row {
                            exprs: lhs_exprs, ..
                        },
                        Expr::Row {
                            exprs: rhs_exprs, ..
                        },
                    ) if !row_becomes_parameters(*op, lhs_exprs, rhs_exprs)
                        && contains_placeholder(lhs, rhs) =>
                    {
                        unsupported!(
                            "row comparison with placeholders other than (columns) = (placeholders)"
                        );
                    }

                    // Row equality: A Row of Columns compared to a Row of Placeholders.
                    //
                    // Only a tuple that pairs a column with a placeholder in every position
                    // becomes lookup parameters. A row comparison with no placeholders at all
                    // keeps the whole predicate instead, so it reaches the fallback arm below and
                    // is evaluated as a filter: this arm extracts parameters and nothing else, so
                    // claiming such a comparison would discard the constraint entirely.
                    (
                        Expr::Row {
                            exprs: lhs_exprs, ..
                        },
                        Expr::Row {
                            exprs: rhs_exprs, ..
                        },
                    ) if row_becomes_parameters(*op, lhs_exprs, rhs_exprs) => {
                        for (lf, expr) in lhs_exprs.iter().zip(rhs_exprs) {
                            if let Expr::Column(lf) = lf {
                                if let Expr::Literal(Literal::Placeholder(placeholder)) = expr {
                                    let idx = match placeholder {
                                        ItemPlaceholder::DollarNumber(idx) => Some(*idx as usize),
                                        _ => None,
                                    };
                                    params.push(Parameter {
                                        col: lf.clone(),
                                        op: *op,
                                        placeholder_idx: idx,
                                    });
                                }
                            }
                        }
                    }

                    // Cross-table non-equality predicate (e.g., s.sn != spj.sn):
                    // must be classified as global, not local.
                    (
                        Expr::Column(Column {
                            table: Some(lhs_table),
                            ..
                        }),
                        Expr::Column(Column {
                            table: Some(rhs_table),
                            ..
                        }),
                    ) if lhs_table != rhs_table => {
                        global.push(ce.clone());
                    }

                    // Column from a specific table vs non-column or same-table
                    // column: store as a local predicate for that table.
                    (
                        Expr::Column(Column {
                            table: Some(table), ..
                        }),
                        _,
                    ) => {
                        local.entry(table.clone()).or_default().push(ce.clone());
                    }

                    // Any other binary predicate: if it mentions exactly one table, it is a local
                    // predicate for that table; otherwise, it is a global predicate.
                    _ => {
                        let mut tables = ce.referred_tables().into_iter();
                        match (tables.next(), tables.next()) {
                            (Some(table), None) => {
                                local.entry(table).or_default().push(ce.clone());
                            }
                            _ => {
                                global.push(ce.clone());
                            }
                        }
                    }
                }
            } else {
                unsupported!("Arithmetic not supported here")
            }
        }
        Expr::In {
            lhs,
            rhs: InValue::List(rhs),
            ..
        } => {
            let tables = lhs
                .referred_columns()
                .chain(rhs.iter().flat_map(|expr| expr.referred_columns()))
                .flat_map(|col| &col.table)
                .collect::<HashSet<_>>();
            let num_tables = tables.len();
            match tables.into_iter().next() {
                // TODO(aspen): This limitation probably isn't too hard to lift
                None => {
                    unsupported!("Filter conditions must currently mention at least one column")
                }
                Some(table) if num_tables == 1 => {
                    // only one table mentioned, so local
                    local.entry(table.clone()).or_default().push(ce.clone())
                }
                _ => {
                    // more than 1 table mentioned, so must be a global predicate
                    global.push(ce.clone())
                }
            }
        }
        Expr::Exists(_) => {
            // TODO(aspen): Look into the query for correlated references to see if it's actually a
            // local predicate in disguise
            global.push(ce.clone())
        }
        Expr::Between { .. } => {
            internal!("Between should have been removed earlier")
        }
        Expr::In {
            rhs: InValue::Subquery(..),
            ..
        }
        | Expr::Call(_)
        | Expr::Literal(_)
        | Expr::UnaryOp { .. }
        | Expr::OpAny { .. }
        | Expr::OpSome { .. }
        | Expr::OpAll { .. }
        | Expr::CaseWhen { .. }
        | Expr::Column(_)
        | Expr::NestedSelect(_)
        | Expr::Cast { .. }
        | Expr::ConvertUsing { .. }
        | Expr::Array(_)
        | Expr::Row { .. }
        | Expr::Collate { .. }
        | Expr::Variable(_)
        | Expr::WindowFunction { .. } => global.push(ce.clone()),
    }
    Ok(())
}

/// Convert the given `Expr`, which should be a set of AND-ed together direct
/// comparison predicates, into a list of predicate expressions
fn collect_join_predicates(
    cond: Expr,
    join_preds: &mut Vec<JoinPredicate>,
    extra_preds: &mut Vec<Expr>,
) {
    match cond {
        Expr::BinaryOp {
            op: BinaryOperator::Equal,
            ref lhs,
            ref rhs,
        } => match (lhs.as_ref(), rhs.as_ref()) {
            (Expr::Column(left), Expr::Column(right)) => join_preds.push(JoinPredicate {
                left: left.clone(),
                right: right.clone(),
            }),
            _ => extra_preds.push(cond),
        },
        Expr::BinaryOp {
            lhs,
            op: BinaryOperator::And,
            rhs,
        } => {
            collect_join_predicates(*lhs, join_preds, extra_preds);
            collect_join_predicates(*rhs, join_preds, extra_preds);
        }
        _ => {
            extra_preds.push(cond);
        }
    }
}

/// Processes the provided HAVING expression by extracting aggregates, splitting predicates, and
/// replacing aggregates in predicates with column references.
///
/// Note that `aggregates` is an out parameter; the return value of the function is the modified
/// predicate Expr values, and the extracted aggregates are saved separately in the `aggregates`
/// map.
fn extract_having_aggregates(
    having_expr: &Expr,
    aggregates: &mut HashMap<FunctionExpr, SqlIdentifier>,
    dialect: Dialect,
) -> Vec<Expr> {
    let mut having_predicates = split_conjunctions(iter::once(having_expr));

    struct AggregateFinder {
        result: Vec<(FunctionExpr, SqlIdentifier)>,
        dialect: Dialect,
    }

    impl<'ast> VisitorMut<'ast> for AggregateFinder {
        type Error = !;

        fn visit_expr(&mut self, expr: &'ast mut Expr) -> Result<(), Self::Error> {
            if matches!(expr, Expr::Call(fun) if is_aggregate(fun)) {
                let name: SqlIdentifier = expr
                    .qualified_alias(self.dialect.into())
                    .unwrap_or_else(|| expr.display(self.dialect.into()).to_string().into());
                let col_expr = Expr::Column(ast::Column {
                    name: name.clone(),
                    table: None,
                });
                let agg_expr = mem::replace(expr, col_expr);
                let Expr::Call(fun) = agg_expr else {
                    unreachable!("Checked matches above")
                };
                self.result.push((fun, name));
                Ok(())
            } else {
                walk_expr(self, expr)
            }
        }

        fn visit_select_statement(
            &mut self,
            _: &'ast mut SelectStatement,
        ) -> Result<(), Self::Error> {
            // Don't walk into subqueries
            Ok(())
        }
    }

    let mut af = AggregateFinder {
        result: Vec::new(),
        dialect,
    };
    for pred in having_predicates.iter_mut() {
        af.visit_expr(pred);
    }
    aggregates.extend(af.result);

    having_predicates
}

/// Convert limit and offset fields to an optional constant numeric limit and optional placeholder
/// for the offset
pub(crate) fn extract_limit_offset(
    limit_clause: &LimitClause,
) -> ReadySetResult<Option<(usize, Option<ViewPlaceholder>)>> {
    if limit_clause.limit().is_none() && limit_clause.offset().is_some() {
        unsupported!("Readyset does not support OFFSET without LIMIT");
    }

    let limit = if let Some(limit) = limit_clause.limit() {
        limit
    } else {
        return Ok(None);
    };

    let limit = match limit {
        Literal::UnsignedInteger(val) => *val,
        Literal::Integer(val) => u64::try_from(*val)
            .map_err(|_| unsupported_err!("LIMIT field cannot have a negative value"))?,
        Literal::Placeholder(_) => {
            unsupported!("Readyset does not support parameterized LIMIT fields")
        }
        _ => unsupported!("Invalid LIMIT statement"),
    };

    let offset = limit_clause
        .offset()
        .as_ref()
        // For now, remove offset if it is a literal 0
        .filter(|offset| !matches!(offset, Literal::Integer(0)))
        .map(|offset| -> ReadySetResult<ViewPlaceholder> {
            match offset {
                Literal::Placeholder(ItemPlaceholder::DollarNumber(idx)) => {
                    Ok(ViewPlaceholder::PageNumber {
                        offset_placeholder: *idx as _,
                        limit,
                    })
                }
                _ => unsupported!("Numeric OFFSETs must be parameterized"),
            }
        })
        .transpose()?;

    Ok(Some((limit as _, offset)))
}

fn table_expr_name(table_expr: &TableExpr) -> ReadySetResult<Relation> {
    match &table_expr.inner {
        TableExprInner::Table(t) => Ok(t.clone()),
        TableExprInner::Subquery(_) => Ok(table_expr
            .alias
            .as_ref()
            .ok_or_else(|| invalid_query_err!("All subqueries must have an alias"))?
            .clone()
            .into()),
        TableExprInner::Values { .. } => Ok(table_expr
            .alias
            .as_ref()
            .ok_or_else(|| invalid_query_err!("All VALUES clauses must have an alias"))?
            .clone()
            .into()),
    }
}

/// Replace aggregate calls with their empty-input defaults: COUNT becomes `0`, all others
/// become `NULL`. Window functions are left untouched (they have their own default handling).
fn replace_aggregate_defaults(expr: &mut Expr) {
    struct Visitor;

    impl<'ast> VisitorMut<'ast> for Visitor {
        type Error = !;

        fn visit_expr(&mut self, expr: &'ast mut Expr) -> Result<(), Self::Error> {
            match expr {
                Expr::WindowFunction { .. } => Ok(()),
                Expr::Call(func) if is_aggregate(func) => {
                    *expr = if matches!(func, FunctionExpr::Count { .. } | FunctionExpr::CountStar)
                    {
                        Expr::Literal(Literal::Integer(0))
                    } else {
                        Expr::Literal(Literal::Null)
                    };
                    Ok(())
                }
                _ => walk_expr(self, expr),
            }
        }
    }

    Visitor.visit_expr(expr);
}

/// Replace aggregate function calls with their empty-input default values (COUNT gets 0, all
/// others get NULL), then constant-fold the resulting expression to produce a concrete `DfValue`.
///
/// This handles expressions like `COALESCE(ARRAY_AGG(col), ARRAY['fallback'])`: after
/// substitution the expression becomes `COALESCE(NULL, ARRAY['fallback'])`, which constant-folds
/// to `ARRAY['fallback']`.
fn default_row_for_select(st: &SelectStatement, dialect: Dialect) -> Option<Vec<DfValue>> {
    if !st.contains_aggregate_select() || st.group_by.is_some() {
        return None;
    }
    Some(
        st.fields
            .iter()
            .map(|f| match f {
                FieldDefinitionExpr::Expr { expr, .. } => {
                    let mut expr = expr.clone();
                    replace_aggregate_defaults(&mut expr);
                    const_eval_to_dfvalue(&expr, dialect).unwrap_or_else(|e| {
                        tracing::warn!(%e, "default_row constant-folding failed");
                        DfValue::None
                    })
                }
                _ => DfValue::None,
            })
            .collect(),
    )
}

/// Puts a table or view on the left of an inner join with a derived table. A grouped derived table
/// on the left answers a key pairing a join column with a column of the table from a hole
/// (REA-6983), and with the table on the left the replay fills it. Any derived table moves, since
/// one can reach grouped state through a nested derived table or a view. A STRAIGHT_JOIN keeps its
/// written order, and a cartesian product has no join column to key on. The swap changes the edge's
/// source, which also moves the join in `join_order`.
fn base_goes_left(
    relations: &HashMap<Relation, QueryGraphNode>,
    operator: JoinOperator,
    left: &mut Relation,
    right: &mut Relation,
) {
    let source = |rel: &Relation| relations.get(rel).map(|node| &node.source);
    if operator.is_inner_join()
        && operator != JoinOperator::StraightJoin
        && matches!(source(left), Some(RelationSource::Subquery(_)))
        && matches!(source(right), Some(RelationSource::Table))
    {
        mem::swap(left, right);
    }
}

#[allow(clippy::cognitive_complexity)]
pub fn to_query_graph(stmt: SelectStatement, dialect: Dialect) -> ReadySetResult<QueryGraph> {
    // a handy closure for making new relation nodes
    let new_node = |rel: Relation,
                    preds: Vec<Expr>,
                    fields: &Vec<FieldDefinitionExpr>|
     -> ReadySetResult<QueryGraphNode> {
        Ok(QueryGraphNode {
            relation: rel.clone(),
            predicates: preds,
            columns: fields
                .iter()
                .map(|field| {
                    Ok(match field {
                        // unreachable because SQL rewrite passes will have expanded these
                        // already
                        FieldDefinitionExpr::All => {
                            internal!("* should have been expanded already")
                        }
                        FieldDefinitionExpr::AllInTable(_) => {
                            internal!("<table>.* should have been expanded already")
                        }
                        FieldDefinitionExpr::Expr {
                            expr: Expr::Column(c),
                            ..
                        } => c.table.as_ref().and_then(|t| {
                            if rel == *t {
                                Some(c.clone())
                            } else {
                                None
                            }
                        }),
                        FieldDefinitionExpr::Expr { .. } => {
                            // No need to do anything for expressions here, since they aren't
                            // associated with a relation (and thus have
                            // no QGN) XXX(malte): don't drop
                            // aggregation columns
                            None
                        }
                    })
                })
                // FIXME(eta): error handling overhead
                .collect::<ReadySetResult<Vec<_>>>()?
                .into_iter()
                .flatten()
                .collect(),
            parameters: Vec::new(),
            source: RelationSource::Table,
        })
    };

    let default_row = default_row_for_select(&stmt, dialect);
    let is_correlated = is_correlated(&stmt);

    // Used later on to determine whether to classify predicates as "join predicates" or not
    let mut inner_join_rels = HashSet::new();

    // 1. Add any relations mentioned in the query to the query graph.
    // This is needed so that we don't end up with an empty query graph when there are no
    // conditionals, but rather with a one-node query graph that has no predicates.

    let mut relations = HashMap::new();
    let mut add_table_expr = |table_expr: &TableExpr| -> ReadySetResult<Relation> {
        match &table_expr.inner {
            TableExprInner::Table(t) => {
                if relations
                    .insert(t.clone(), new_node(t.clone(), vec![], &stmt.fields)?)
                    .is_some()
                {
                    invalid_query!(
                        "Table name {} specified more than once",
                        t.display_unquoted()
                    );
                };
                Ok(t.clone())
            }
            TableExprInner::Subquery(sq) => {
                let rel = Relation::from(
                    table_expr
                        .alias
                        .as_ref()
                        .ok_or_else(|| invalid_query_err!("All subqueries must have an alias"))?
                        .clone(),
                );
                if let Entry::Vacant(e) = relations.entry(rel.clone()) {
                    let mut node = new_node(rel.clone(), vec![], &stmt.fields)?;
                    node.source = RelationSource::Subquery(Box::new(to_query_graph(
                        (**sq).clone(),
                        dialect,
                    )?));
                    e.insert(node);
                } else {
                    invalid_query!(
                        "Table name {} specified more than once",
                        rel.display_unquoted()
                    );
                }

                Ok(rel)
            }
            TableExprInner::Values { rows } => {
                /// Maximum number of rows allowed in a VALUES clause
                const MAX_VALUES_ROWS: usize = 2_000;

                let rel = Relation::from(
                    table_expr
                        .alias
                        .as_ref()
                        .ok_or_else(|| invalid_query_err!("All VALUES clauses must have an alias"))?
                        .clone(),
                );

                if rows.is_empty() {
                    return Err(invalid_query_err!(
                        "VALUES clause must have at least one row"
                    ));
                }

                if rows.len() > MAX_VALUES_ROWS {
                    return Err(unsupported_err!(
                        "VALUES clause with {} rows exceeds maximum of {}",
                        rows.len(),
                        MAX_VALUES_ROWS
                    ));
                }

                let expected_cols = rows[0].len();
                for (i, row) in rows.iter().enumerate().skip(1) {
                    if row.len() != expected_cols {
                        return Err(invalid_query_err!(
                            "VALUES row {} has {} columns, expected {}",
                            i + 1,
                            row.len(),
                            expected_cols
                        ));
                    }
                }

                // Reject duplicate column aliases to avoid panics downstream.
                // PostgreSQL allows this but Readyset requires unique column names.
                {
                    let mut seen = HashSet::new();
                    for alias in &table_expr.column_aliases {
                        if !seen.insert(alias) {
                            return Err(unsupported_err!(
                                "Duplicate column alias '{}' in VALUES clause",
                                alias
                            ));
                        }
                    }
                }

                // column_aliases must already be fully populated by
                // populate_values_column_aliases in the SQL passes.
                invariant_eq!(
                    table_expr.column_aliases.len(),
                    expected_cols,
                    "VALUES column_aliases should have been populated by SQL passes"
                );

                // Convert expressions to literals, evaluating constant expressions
                // (e.g. typed casts like '2023-01-15 10:30:45.123456'::TIMESTAMP).
                let literal_rows: Vec<Vec<Literal>> = rows
                    .iter()
                    .map(|row| {
                        row.iter()
                            .map(|expr| match expr {
                                Expr::Literal(lit) => Ok(lit.clone()),
                                other => {
                                    eval_constant_expr(other.clone(), dialect).ok_or_else(|| {
                                        unsupported_err!(
                                            "Only constant expressions are supported in VALUES clause"
                                        )
                                    })
                                }
                            })
                            .collect::<ReadySetResult<Vec<_>>>()
                    })
                    .collect::<ReadySetResult<Vec<_>>>()?;

                if let Entry::Vacant(e) = relations.entry(rel.clone()) {
                    let node = QueryGraphNode {
                        relation: rel.clone(),
                        predicates: vec![],
                        columns: table_expr
                            .column_aliases
                            .iter()
                            .map(|name| Column {
                                name: name.clone(),
                                table: Some(rel.clone()),
                            })
                            .collect(),
                        parameters: Vec::new(),
                        source: RelationSource::Values(ValuesClause {
                            rows: literal_rows,
                            column_names: table_expr.column_aliases.clone(),
                        }),
                    };
                    e.insert(node);
                } else {
                    invalid_query!(
                        "Table name {} specified more than once",
                        rel.display_unquoted()
                    );
                }

                Ok(rel)
            }
        }
    };

    for table_expr in stmt.tables.iter() {
        let rel = add_table_expr(table_expr)?;
        inner_join_rels.insert(rel);
    }

    for jc in &stmt.join {
        match &jc.right {
            JoinRightSide::Table(table_expr) => {
                let rel = add_table_expr(table_expr)?;
                if jc.operator.is_inner_join() {
                    inner_join_rels.insert(rel);
                }
            }
            JoinRightSide::Tables(_) => unsupported!("JoinRightSide::Tables not yet implemented"),
        };
    }

    // Reject queries where VALUES clauses are the only data sources.
    // - Standalone VALUES (single VALUES, no other tables/joins): not useful without a join
    // - All-VALUES queries (multiple VALUES, no base tables): ReadySet requires at least one
    //   base table to track upstream changes for cache invalidation.
    // Note: comma-style cross joins (e.g. `FROM vals, categories`) put both in `stmt.tables`
    // not `stmt.join`, so we check `relations` not `stmt.join.is_empty()`.
    if relations
        .values()
        .all(|node| matches!(node.source, RelationSource::Values(_)))
    {
        if relations.len() == 1 {
            unsupported!("VALUES clauses must be used in a JOIN");
        } else {
            unsupported!(
                "Queries with only VALUES clauses are not supported; \
                 at least one base table is required"
            );
        }
    }

    // 2. Add edges for each pair of joined relations. Note that we must keep track of the join
    //    predicates here already, but more may be added when processing the WHERE clause lateron.

    let mut edges = HashMap::new();

    // 2a. Explicit joins

    let mut local_predicates = HashMap::new();
    let mut global_predicates = Vec::new();
    let mut query_parameters = Vec::new();

    // The table specified in the query is available for USING joins.
    let prev_table =
        table_expr_name(stmt.tables.last().ok_or_else(|| {
            unsupported_err!("SELECT statements with no tables are unsupported")
        })?)?;

    for jc in stmt.join {
        let rhs_relation = match jc.right {
            JoinRightSide::Table(te) => table_expr_name(&te)?,
            JoinRightSide::Tables(_) => unsupported!("JoinRightSide::Tables not yet implemented"),
        };
        // will be defined by join constraint
        let mut left_table;
        let mut right_table;

        let (on, extra_preds) = match jc.constraint {
            JoinConstraint::On(cond) => {
                use readyset_sql::analysis::ReferredTables;

                // find all distinct tables mentioned in the condition
                // conditions for now.
                let mut tables_mentioned: Vec<Relation> =
                    cond.referred_tables().into_iter().collect();

                let mut join_preds = vec![];
                let mut extra_preds = vec![];
                collect_join_predicates(cond, &mut join_preds, &mut extra_preds);

                if tables_mentioned.len() == 2 {
                    // tables can appear in any order in the join predicate, but
                    // we cannot just rely on that order, since it may lead us to
                    // flip LEFT JOINs by accident (yes, this happened)
                    if tables_mentioned[1] != rhs_relation {
                        // tables are in the wrong order in join predicate, swap
                        tables_mentioned.swap(0, 1);
                        invariant_eq!(tables_mentioned[1], rhs_relation);
                    }
                    left_table = tables_mentioned.remove(0);
                    right_table = tables_mentioned.remove(0);
                    base_goes_left(&relations, jc.operator, &mut left_table, &mut right_table);
                } else if tables_mentioned.len() == 1 {
                    // just one table mentioned --> this is a self-join
                    left_table = tables_mentioned.remove(0);
                    right_table = left_table.clone();
                } else {
                    unsupported!("more than 2 tables mentioned in join condition!");
                };

                if let Some(missing) = [&left_table, &right_table]
                    .into_iter()
                    .find(|t| !relations.contains_key(*t))
                {
                    invalid_query!(
                        "Table {} in join condition is not in the query",
                        missing.display_unquoted()
                    );
                }

                for pred in join_preds.iter_mut() {
                    // the condition tree might specify tables in opposite order to
                    // their join order in the query; if so, flip them
                    // TODO(malte): this only deals with simple, flat join
                    // conditions for now.
                    if *pred.left.table.as_ref().ok_or_else(|| no_table_for_col())? == right_table
                        && *pred
                            .right
                            .table
                            .as_ref()
                            .ok_or_else(|| no_table_for_col())?
                            == left_table
                    {
                        mem::swap(&mut pred.left, &mut pred.right);
                    }
                }

                (join_preds, extra_preds)
            }
            JoinConstraint::Using(_) => {
                // `expand_join_on_using` desugars `USING` into `ON`, and only the adapter
                // pipeline runs it, so a statement arriving by the server path still carries
                // the `USING` as written.  Declined rather than lowered: `USING` coalesces the
                // joined column into one, and nothing on this path does that, so an unmatched
                // left-join row would carry the right relation's NULL where the left value
                // belongs.  Declined rather than `internal!`ed because the server path can
                // legitimately see this -- it is a shape we do not handle, not a broken
                // invariant.
                unsupported!(
                    "JOIN ... USING cannot be lowered directly; write the join condition as ON"
                );
            }
            JoinConstraint::Empty => {
                left_table = prev_table.clone();
                right_table = rhs_relation;
                // An empty predicate indicates a cartesian product is expected
                (vec![], vec![])
            }
        };

        // add edge for join
        if let std::collections::hash_map::Entry::Vacant(e) =
            edges.entry((left_table.clone(), right_table.clone()))
        {
            e.insert(match jc.operator {
                JoinOperator::LeftJoin | JoinOperator::LeftOuterJoin => {
                    let mut local_preds = HashMap::new();
                    let mut global_preds = vec![];
                    let mut params = vec![];
                    for pred in &extra_preds {
                        classify_conditionals(
                            pred,
                            &mut local_preds,
                            &mut global_preds,
                            &mut params,
                        )?;
                    }

                    let left_local_preds = local_preds.remove(&left_table).unwrap_or_default();
                    let right_local_preds = local_preds.remove(&right_table).unwrap_or_default();

                    // Anything that isn't local to the left or the right is actually a global
                    // predicate in disguise
                    global_predicates.extend(local_preds.into_values().flatten());

                    QueryGraphEdge::LeftJoin {
                        on,
                        left_local_preds,
                        right_local_preds,
                        global_preds,
                        params,
                    }
                }
                JoinOperator::Join
                | JoinOperator::InnerJoin
                | JoinOperator::StraightJoin
                | JoinOperator::CrossJoin => {
                    for pred in &extra_preds {
                        classify_conditionals(
                            pred,
                            &mut local_predicates,
                            &mut global_predicates,
                            &mut query_parameters,
                        )?;
                    }
                    QueryGraphEdge::Join { on }
                }
                _ => unsupported!("join operator not supported"),
            });
        }
    }

    if let Some(ref cond) = stmt.where_clause {
        // Let's classify the predicates we have in the query
        classify_conditionals(
            cond,
            &mut local_predicates,
            &mut global_predicates,
            &mut query_parameters,
        )?;
    }

    for ces in local_predicates.values_mut() {
        *ces = split_conjunctions(ces.iter());
    }

    // 1. Add local predicates for each node that has them
    for (name, preds) in local_predicates {
        if let Some(rel) = relations.get_mut(&name) {
            rel.predicates.extend(preds);
        } else {
            // This predicate is not on any relation in the query - it might be a correlated
            // predicate (referencing an outer query), so just add it as a global predicate so
            // we can try to decorrelate it later
            global_predicates.extend(preds);
        }
    }

    // 2. Add any columns that are query parameters, and which therefore must appear in the leaf
    //    node for this query. Such columns will be carried all the way through the operators
    //    implementing the query (unlike in a traditional query plan, where the predicates on
    //    parameters might be evaluated sooner).
    for param in query_parameters.into_iter() {
        if let Some(table) = &param.col.table {
            let rel = relations.get_mut(table).ok_or_else(|| {
                invalid_query_err!(
                    "Column {} references non-existent table {}",
                    param.col.name,
                    table.display_unquoted()
                )
            })?;
            if !rel.columns.contains(&param.col) {
                rel.columns.push(param.col.clone());
            }
            // the parameter column is included in the projected columns of the output, but
            // we also separately register it as a parameter so that we can set keys
            // correctly on the leaf view
            rel.parameters.push(param.clone());
        } else {
            let found = stmt.fields.iter().any(|f| {
                matches!(
                    f,
                    FieldDefinitionExpr::Expr {
                        alias: None,
                        expr: Expr::Column(Column { name, .. }),
                    }
                    | FieldDefinitionExpr::Expr {
                        alias: Some(name), ..
                    } if *name == param.col.name
                )
            });
            if !found {
                unsupported!(
                    "Column `{}` as placeholder cannot be resolved",
                    param.col.name
                );
            }
        }
    }

    // Add HAVING predicates and aggregates. Note that unlike below for selected columns, we don't
    // add any found aggregate functions in the HAVING clause to qg.columns, since we don't want to
    // necessarily return these in the query results.
    let mut aggregates = HashMap::new();
    let having_predicates = if let Some(having_expr) = stmt.having.as_ref() {
        extract_having_aggregates(having_expr, &mut aggregates, dialect)
    } else {
        vec![]
    };

    let mut window_functions = Vec::new();

    let mut columns = Vec::with_capacity(stmt.fields.len());
    for field in stmt.fields.iter() {
        match field {
            FieldDefinitionExpr::All | FieldDefinitionExpr::AllInTable(_) => {
                internal!("Stars should have been expanded by now!")
            }
            FieldDefinitionExpr::Expr { expr, alias } => {
                let name: SqlIdentifier = alias.clone().unwrap_or_else(|| {
                    if matches!(expr, Expr::Call(f) if is_aggregate(f)) {
                        expr.qualified_alias(dialect.into())
                            .unwrap_or_else(|| expr.display(dialect.into()).to_string().into())
                    } else {
                        expr.display(dialect.into()).to_string().into()
                    }
                });
                match expr {
                    Expr::Literal(l) => columns.push(OutputColumn::Literal(LiteralColumn {
                        name,
                        table: None,
                        value: l.clone(),
                    })),
                    Expr::Column(c) => {
                        columns.push(OutputColumn::Data {
                            alias: alias.clone().unwrap_or_else(|| c.name.clone()),
                            column: c.clone(),
                        });
                    }
                    Expr::WindowFunction {
                        function,
                        partition_by,
                        order_by,
                    } => {
                        let fn_name: SqlIdentifier =
                            expr.display(dialect.into()).to_string().into();

                        // Extract aggregate calls from WF sub-expressions, replacing
                        // them with Expr::Column refs to the materialized aggregate
                        // columns.  This is needed because SQL evaluates aggregates
                        // BEFORE window functions — by the time the WF executes, each
                        // aggregate result is already a column.
                        //
                        // Register extracted aggregates using `or_insert` semantics:
                        // if the same aggregate already appears in the SELECT list
                        // (e.g., `count(*) AS cnt`), reuse its registered name.
                        // After map_aggregates rewrites, patch column names to
                        // match the canonical registration.
                        // Recursively rename column references in an expression tree.
                        // Needed when map_aggregates writes a column name that
                        // differs from the canonical registration (e.g., the same
                        // aggregate appears aliased in the SELECT list).  The column
                        // may be nested arbitrarily deep (e.g., inside CASE WHEN
                        // sum(value) > 30 ...).
                        struct RenameColumn {
                            from: SqlIdentifier,
                            to: SqlIdentifier,
                        }
                        impl<'ast> VisitorMut<'ast> for RenameColumn {
                            type Error = !;

                            fn visit_column(
                                &mut self,
                                column: &'ast mut Column,
                            ) -> Result<(), Self::Error> {
                                if column.table.is_none() && column.name == self.from {
                                    column.name = self.to.clone();
                                }
                                Ok(())
                            }
                        }

                        let merge_and_patch = |extracted: Vec<(FunctionExpr, SqlIdentifier)>,
                                               expr: &mut Expr,
                                               aggregates: &mut HashMap<
                            FunctionExpr,
                            SqlIdentifier,
                        >| {
                            for (func, new_name) in extracted {
                                let canonical = aggregates
                                    .entry(func)
                                    .or_insert_with(|| new_name.clone())
                                    .clone();
                                if canonical != new_name {
                                    let mut renamer = RenameColumn {
                                        from: new_name,
                                        to: canonical,
                                    };
                                    renamer.visit_expr(expr);
                                }
                            }
                        };

                        let mut partition_by = partition_by.clone();
                        for pb in partition_by.iter_mut() {
                            let extracted = map_aggregates(pb, dialect.into());
                            merge_and_patch(extracted, pb, &mut aggregates);
                        }

                        let mut order_by = order_by.clone();
                        for (ob_expr, _, _) in order_by.iter_mut() {
                            let extracted = map_aggregates(ob_expr, dialect.into());
                            merge_and_patch(extracted, ob_expr, &mut aggregates);
                        }

                        // Extract aggregates from the WF function's arguments.
                        // We cannot wrap the whole function in Expr::Call and run
                        // map_aggregates, because that would treat the WF's own
                        // function (e.g., SUM in `SUM(SUM(x)) OVER ()`) as a
                        // regular aggregate.  Instead, process each argument
                        // individually via into_arguments / reconstruction.
                        let mut function = function.clone();
                        let args: Vec<Expr> = function.arguments().cloned().collect();
                        if !args.is_empty() {
                            let mut new_args: Vec<Expr> = Vec::with_capacity(args.len());
                            for mut arg in args {
                                let extracted = map_aggregates(&mut arg, dialect.into());
                                merge_and_patch(extracted, &mut arg, &mut aggregates);
                                new_args.push(arg);
                            }
                            // Reconstruct the function with rewritten arguments.
                            // WF functions have at most one argument in practice
                            // (Sum/Count/Avg/Min/Max take one; Rank/RowNumber/
                            // DenseRank/CountStar take none).
                            match &mut function {
                                FunctionExpr::Max(expr)
                                | FunctionExpr::Min(expr)
                                | FunctionExpr::Avg { expr, .. }
                                | FunctionExpr::Sum { expr, .. }
                                | FunctionExpr::Count { expr, .. } => {
                                    let Some(new_arg) = new_args.into_iter().next() else {
                                        internal!(
                                            "WF aggregate function must have exactly one argument"
                                        )
                                    };
                                    **expr = new_arg;
                                }
                                // Rank, RowNumber, DenseRank, CountStar have no args.
                                // If a new WF function with arguments is added in the
                                // future, it must be handled above — otherwise the
                                // rewritten args are silently dropped.
                                _ => {
                                    debug_assert!(
                                        new_args.iter().all(|a| {
                                            !readyset_sql_passes::is_aggregated_expr(a)
                                                .unwrap_or(true)
                                        }),
                                        "Unhandled WF function variant with aggregate arguments"
                                    );
                                }
                            }
                        }

                        columns.push(OutputColumn::Data {
                            alias: alias.clone().unwrap_or(fn_name.clone()),
                            column: Column {
                                name: fn_name.clone(),
                                table: None,
                            },
                        });

                        window_functions.push(WindowFunction {
                            function,
                            partition_by,
                            order_by,
                            alias: alias.clone().unwrap_or(fn_name),
                        })
                    }
                    Expr::Call(function) if is_aggregate(function) => {
                        let agg_name = aggregates
                            .entry(function.clone())
                            .or_insert_with(|| name.clone())
                            .clone();
                        // Aggregates end up in qg.columns as OutputColumn::Data not because they're
                        // columns in parent tables, but because by the time we're projecting the
                        // result set columns in a query the values for the aggregates will have
                        // *already been projected* (because we make aggregate nodes for all the
                        // aggregates in `qg.aggregates`). If they were `OutputColumn::Expr` here
                        // we'd try to *evaluate them* as project expressions, which obviously we
                        // can't do.
                        columns.push(OutputColumn::Data {
                            alias: alias.clone().unwrap_or(name),
                            column: Column {
                                name: agg_name,
                                table: None,
                            },
                        })
                    }
                    _ => {
                        let mut expr = expr.clone();
                        let aggs = map_aggregates(&mut expr, dialect.into());
                        aggregates.extend(aggs);

                        columns.push(OutputColumn::Expr(ExprColumn {
                            name,
                            table: None,
                            expression: expr,
                        }))
                    }
                };
            }
        }
    }

    let group_by = if let Some(group_by_clause) = &stmt.group_by {
        group_by_clause
            .fields
            .iter()
            .map(|f| match f {
                FieldReference::Numeric(_) => {
                    internal!("Numeric field references should have been removed")
                }
                FieldReference::Expr(e) => Ok(e.clone()),
            })
            .collect::<ReadySetResult<HashSet<_>>>()?
    } else {
        Default::default()
    };

    if let Some(ref order) = stmt.order {
        // For each column in the `ORDER BY` clause, check if it needs to be projected
        order
            .order_by
            .iter()
            .for_each(|OrderBy { field, .. }| match field {
                FieldReference::Expr(Expr::Column(Column { table: None, .. })) => {
                    // This is a reference to a projected column, otherwise the table value
                    // would be assigned in the `rewrite_selection` pass
                }
                FieldReference::Expr(Expr::Column(col @ Column { table: Some(_), .. })) => {
                    // This is a reference to a column in a table, we need to project it if it is
                    // not yet projected in order to be able to execute `ORDER
                    // BY` post lookup.
                    if !columns
                        .iter()
                        .any(|e| matches!(e, OutputColumn::Data {  column, .. } if column == col))
                    {
                        // The projected column does not already contains that column, so add it
                        columns.push(OutputColumn::Data {
                            alias: col.name.clone(),
                            column: col.clone(),
                        })
                    }
                }
                FieldReference::Expr(Expr::Call(func)) if is_aggregate(func) => {
                    // This is an aggregate expression that we need to add to the list of
                    // aggregates. We *don't* add it to the list of projected columns here, since
                    // we don't necessarily need it projected in the result set of the query, and
                    // the pull_columns pass will make sure the topk/paginate node gets the
                    // aggregate result column
                    aggregates.entry(func.clone()).or_insert_with(|| {
                        Expr::Call(func.clone())
                            .qualified_alias(dialect.into())
                            .unwrap_or_else(|| func.display(dialect.into()).to_string().into())
                    });
                }
                FieldReference::Expr(expr) => {
                    // This is an expression that we need to add to the list of projected columns
                    columns.push(OutputColumn::Expr(ExprColumn {
                        name: expr
                            .qualified_alias(dialect.into())
                            .unwrap_or_else(|| expr.display(dialect.into()).to_string().into()),
                        table: None,
                        expression: expr.clone(),
                    }));
                }
                // Numeric field references have already been projected, by definition
                FieldReference::Numeric(_) => {}
            })
    }

    let order = stmt
        .order
        .as_ref()
        .map(|order| {
            order
                .order_by
                .iter()
                .cloned()
                .map(
                    |OrderBy {
                         field,
                         order_type,
                         null_order,
                     }| {
                        let order_type = order_type.unwrap_or(OrderType::OrderAscending);

                        Ok((
                            match field {
                                FieldReference::Expr(Expr::Column(col)) => col,
                                FieldReference::Expr(expr) => Column {
                                    name: expr.qualified_alias(dialect.into()).unwrap_or_else(
                                        || expr.display(dialect.into()).to_string().into(),
                                    ),
                                    table: None,
                                },
                                FieldReference::Numeric(_) => {
                                    internal!("Numeric field references should have been removed")
                                }
                            },
                            order_type,
                            null_order,
                        ))
                    },
                )
                .collect::<ReadySetResult<_>>()
        })
        .transpose()?;

    // Extract pagination parameters
    let pagination = extract_limit_offset(&stmt.limit_clause)?
        .map(|(limit, offset)| -> ReadySetResult<Pagination> {
            Ok(Pagination {
                order: stmt
                    .order
                    .as_ref()
                    .map(|o| {
                        o.order_by
                            .iter()
                            .cloned()
                            .map(
                                |OrderBy {
                                     field,
                                     order_type,
                                     null_order,
                                 }| {
                                    let order_type =
                                        order_type.unwrap_or(OrderType::OrderAscending);

                                    Ok((
                                        match field {
                                            FieldReference::Numeric(_) => {
                                                internal!(
                                                "Numeric field references should have been removed"
                                            )
                                            }
                                            FieldReference::Expr(expr) => expr,
                                        },
                                        order_type,
                                        null_order,
                                    ))
                                },
                            )
                            .collect::<ReadySetResult<_>>()
                    })
                    .transpose()?,
                limit,
                offset,
            })
        })
        .transpose()?;

    // create initial join order
    let join_order = {
        let mut sorted_edges: Vec<(&(Relation, Relation), &QueryGraphEdge)> =
            edges.iter().collect();
        // Sort the edges to ensure deterministic join order.
        sorted_edges.sort_by(|&(a, _), &(b, _)| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));

        sorted_edges
            .iter()
            .map(|((src, dst), _)| JoinRef {
                src: src.clone(),
                dst: dst.clone(),
            })
            .collect()
    };

    if !group_by.is_empty() && aggregates.is_empty() {
        unsupported!("Using group by without aggregates is not yet supported");
    }

    Ok(QueryGraph {
        distinct: stmt.distinct,
        relations,
        edges,
        aggregates,
        group_by,
        columns,
        fields: stmt.fields.clone(),
        default_row,
        join_order,
        global_predicates,
        having_predicates,
        window_functions,
        pagination,
        order,
        is_correlated,
        collapsed_where_in: stmt.metadata.contains(&SelectMetadata::CollapsedWhereIn),
    })
}

#[allow(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use readyset_sql::ast::{FunctionExpr, SqlQuery};
    use readyset_sql::Dialect;
    use readyset_sql_parsing::{parse_query, parse_query_with_config, parse_select, ParsingPreset};

    use super::*;

    /// A parameter is emitted per position, which conjoins them. That is what `=` means, so no
    /// other operator may take the parameter path: `(a, b) < ($1, $2)` compares lexicographically,
    /// which is not `a < $1 AND b < $2`.
    #[test]
    fn only_equality_row_comparisons_become_parameters() {
        let cols = |names: [&str; 2]| {
            names
                .iter()
                .map(|n| Expr::Column(Column::from(*n)))
                .collect::<Vec<_>>()
        };
        let placeholders = (1..=2)
            .map(|i| Expr::Literal(Literal::Placeholder(ItemPlaceholder::DollarNumber(i))))
            .collect::<Vec<_>>();

        assert!(row_becomes_parameters(
            BinaryOperator::Equal,
            &cols(["a", "b"]),
            &placeholders
        ));
        for op in [
            BinaryOperator::NotEqual,
            BinaryOperator::Less,
            BinaryOperator::GreaterOrEqual,
        ] {
            assert!(
                !row_becomes_parameters(op, &cols(["a", "b"]), &placeholders),
                "{op:?} conjoins its positions and must not take the parameter path"
            );
        }

        // A literal in place of a placeholder cannot become a parameter.
        let literal_rhs = vec![
            Expr::Literal(Literal::Integer(1)),
            Expr::Literal(Literal::Integer(2)),
        ];
        assert!(!row_becomes_parameters(
            BinaryOperator::Equal,
            &cols(["a", "b"]),
            &literal_rhs
        ));

        // Mismatched arity never pairs up.
        assert!(!row_becomes_parameters(
            BinaryOperator::Equal,
            &cols(["a", "b"]),
            &placeholders[..1]
        ));
    }

    fn make_query_graph(sql: &str) -> QueryGraph {
        let query = match parse_query(Dialect::MySQL, sql).unwrap() {
            SqlQuery::Select(stmt) => stmt,
            q => panic!("Unexpected query type; expected SelectStatement but got {q:?}"),
        };

        to_query_graph(query, readyset_data::Dialect::DEFAULT_MYSQL).unwrap()
    }

    /// Parses under `OnlySqlparser` rather than the default both-parser test preset, so it can be
    /// used for syntax nom does not accept.
    fn parse_select_postgres(sql: &str) -> SelectStatement {
        let parsed =
            parse_query_with_config(ParsingPreset::OnlySqlparser, Dialect::PostgreSQL, sql)
                .unwrap();
        match parsed {
            SqlQuery::Select(stmt) => stmt,
            q => panic!("Unexpected query type; expected SelectStatement but got {q:?}"),
        }
    }

    fn query_graph_postgres(sql: &str) -> ReadySetResult<QueryGraph> {
        to_query_graph(
            parse_select_postgres(sql),
            readyset_data::Dialect::DEFAULT_POSTGRESQL,
        )
    }

    fn make_query_graph_postgres(sql: &str) -> QueryGraph {
        query_graph_postgres(sql).unwrap()
    }

    /// A null-safe equality against a placeholder cannot become a view key, since reader lookups
    /// drop a NULL key instead of matching NULL. Binding NULL is the whole point of writing
    /// `IS NOT DISTINCT FROM $1`, so the query has to be rejected rather than answered from a key
    /// that silently omits those rows.
    ///
    /// The guard's own error is matched rather than any error: an `IS DISTINCT FROM $1` the guard
    /// misses is still refused further down, with a message about an unresolvable placeholder
    /// column, so asserting only that the query fails lets the guard stop covering it unnoticed.
    #[test]
    fn is_distinct_from_placeholder_is_unsupported() {
        for sql in [
            "SELECT id FROM listings WHERE listing_id IS NOT DISTINCT FROM $1",
            "SELECT id FROM listings WHERE listing_id IS DISTINCT FROM $1",
        ] {
            let err = query_graph_postgres(sql)
                .expect_err("should be unsupported rather than keyed on a NULL-dropping lookup");
            assert!(
                err.to_string()
                    .contains("IS [NOT] DISTINCT FROM against a placeholder"),
                "`{sql}` should be refused by the placeholder guard, got: {err}"
            );
        }
    }

    /// A row comparison holding a placeholder it cannot key a lookup with is refused by the guard
    /// naming why. The guard's own message is matched rather than any error, since a shape both
    /// guards miss still fails later, with an error that names neither the row nor the reason.
    #[test]
    fn row_placeholders_are_refused_by_the_guard_naming_why() {
        let mixing = "mixing placeholders with other expressions";
        let unpaired = "placeholders other than (columns) = (placeholders)";
        for (sql, reason) in [
            ("SELECT id FROM t WHERE (a, b) = ($1, 'x')", mixing),
            ("SELECT id FROM t WHERE (a, b) = ($1, c)", mixing),
            ("SELECT id FROM t WHERE ('', a) = ($1, $2)", unpaired),
            ("SELECT id FROM t WHERE ($1, $2) = (a, b)", unpaired),
            ("SELECT id FROM t WHERE (a, b) < ($1, $2)", unpaired),
            ("SELECT id FROM t WHERE (b, d) = ($1 + 0, 1)", unpaired),
        ] {
            let err = query_graph_postgres(sql).expect_err("should be unsupported");
            assert!(
                err.to_string().contains(reason),
                "`{sql}` should be refused as {reason:?}, got: {err}"
            );
        }
    }

    /// `IS [NOT] NULL` against a placeholder reaches the guard above under the same operators the
    /// `DISTINCT FROM` family lowers onto, and stays supported: it resolves against a literal
    /// rather than a bound value, so no view key is involved.
    #[test]
    fn placeholder_is_null_is_supported() {
        for sql in [
            "SELECT id FROM listings WHERE $1 IS NULL",
            "SELECT id FROM listings WHERE $1 IS NOT NULL",
            "SELECT id FROM listings WHERE $1 IS NULL AND listing_id = 5",
        ] {
            let result = query_graph_postgres(sql);
            assert!(
                result.is_ok(),
                "`{sql}` should stay supported, got: {:?}",
                result.err()
            );
        }
    }

    /// `IS DISTINCT FROM` is a predicate rather than arithmetic, so a filter built over one
    /// resolves to the single relation it references and is pushed down to that relation instead
    /// of landing above the join.
    #[test]
    fn is_distinct_from_pushes_down_to_its_relation() {
        let qg = make_query_graph_postgres(
            "SELECT listings.id FROM listings \
             JOIN live_listings ON live_listings.listing_id = listings.id \
             WHERE live_listings.live_uuid = $1 \
               AND (listings.transaction_props->>'is_break')::boolean IS DISTINCT FROM true",
        );

        assert!(
            qg.global_predicates.is_empty(),
            "expected nothing above the join, got {:?}",
            qg.global_predicates
        );
        let predicates = &qg.relations[&"listings".into()].predicates;
        assert!(
            matches!(
                predicates.as_slice(),
                [Expr::BinaryOp {
                    op: BinaryOperator::IsNot,
                    ..
                }]
            ),
            "expected the null-safe inequality on `listings`, got {predicates:?}"
        );
    }

    #[test]
    fn aggregates() {
        let qg = make_query_graph("SELECT max(t1.x) FROM t1 JOIN t2 ON t1.id = t2.id");
        assert_eq!(
            qg.relations.keys().cloned().collect::<HashSet<_>>(),
            HashSet::from(["t1".into(), "t2".into()])
        );
        assert_eq!(
            qg.aggregates,
            HashMap::from([(
                FunctionExpr::Max(Box::new(Expr::Column("t1.x".into()))),
                "max(t1.x)".into()
            )])
        );
    }

    #[test]
    fn aggregates_with_alias() {
        let qg = make_query_graph("SELECT max(t1.x) AS max_x FROM t1 JOIN t2 ON t1.id = t2.id");
        assert_eq!(
            qg.relations.keys().cloned().collect::<HashSet<_>>(),
            HashSet::from(["t1".into(), "t2".into()])
        );
        assert_eq!(
            qg.aggregates,
            HashMap::from([(
                FunctionExpr::Max(Box::new(Expr::Column("t1.x".into()))),
                "max_x".into()
            )])
        );
    }

    #[test]
    fn same_aggregate_with_two_aliases() {
        let qg = make_query_graph(
            "SELECT max(t1.x) AS max_x_1, max(t1.x) as max_x_2 FROM t1 JOIN t2 ON t1.id = t2.id",
        );
        assert_eq!(
            qg.relations.keys().cloned().collect::<HashSet<_>>(),
            HashSet::from(["t1".into(), "t2".into()])
        );

        let alias = qg
            .aggregates
            .get(&FunctionExpr::Max(Box::new(Expr::Column("t1.x".into()))))
            .unwrap();
        let agg_column = Column::from(alias.as_str());
        assert_eq!(
            qg.columns,
            vec![
                OutputColumn::Data {
                    alias: "max_x_1".into(),
                    column: agg_column.clone()
                },
                OutputColumn::Data {
                    alias: "max_x_2".into(),
                    column: agg_column
                },
            ]
        );
    }

    #[test]
    fn having_predicates_and_aggregates() {
        let qg = make_query_graph("select t.x from t having t.x > 2;");
        assert_eq!(
            qg.having_predicates,
            vec![Expr::BinaryOp {
                lhs: Box::new(Expr::Column("t.x".into())),
                op: BinaryOperator::Greater,
                rhs: Box::new(Expr::Literal(Literal::Integer(2)))
            }]
        );
        assert_eq!(qg.aggregates, HashMap::new());

        let qg = make_query_graph(
            "select t.x, sum(t.y) from t group by t.x having min(t.y) > 1 and sum(t.y) > 3;",
        );
        let mut a = qg.having_predicates.clone();
        a.sort();
        let mut b = vec![
            Expr::BinaryOp {
                lhs: Box::new(Expr::Column(Column {
                    name: "min(t.y)".into(),
                    table: None,
                })),
                op: BinaryOperator::Greater,
                rhs: Box::new(Expr::Literal(Literal::Integer(1))),
            },
            Expr::BinaryOp {
                lhs: Box::new(Expr::Column(Column {
                    name: "sum(t.y)".into(),
                    table: None,
                })),
                op: BinaryOperator::Greater,
                rhs: Box::new(Expr::Literal(Literal::Integer(3))),
            },
        ];
        b.sort();
        assert_eq!(a, b);

        let expected_aggs = [
            (
                FunctionExpr::Min(Box::new(Expr::Column(Column {
                    name: "y".into(),
                    table: Some("t".into()),
                }))),
                "min(t.y)".into(),
            ),
            (
                FunctionExpr::Sum {
                    expr: Box::new(Expr::Column(Column {
                        name: "y".into(),
                        table: Some("t".into()),
                    })),
                    distinct: false,
                },
                "sum(t.y)".into(),
            ),
        ];
        assert_eq!(qg.aggregates, HashMap::from(expected_aggs));
    }

    #[test]
    fn with_subquery() {
        let qg = make_query_graph(
            "SELECT t.x, sq.y FROM t JOIN (SELECT t2.id, t2.z FROM t2) sq ON t.id = sq.id",
        );

        assert_eq!(
            qg.relations.keys().cloned().collect::<HashSet<_>>(),
            HashSet::from(["t".into(), "sq".into()])
        );

        let subquery_rel = qg.relations.get(&Relation::from("sq")).unwrap();
        assert!(matches!(subquery_rel.source, RelationSource::Subquery(_)));
    }

    #[test]
    fn duplicate_subquery_name() {
        let query = parse_select(
            Dialect::MySQL,
            "select * from (select * from t) q1, (select * from t) q1;",
        )
        .unwrap();
        to_query_graph(query, readyset_data::Dialect::DEFAULT_MYSQL).unwrap_err();
    }

    #[test]
    fn join_condition_table_not_in_query() {
        for sql in [
            "SELECT COUNT(*) FROM t1 LEFT JOIN t2 ON t2.id = no_table.id",
            "SELECT COUNT(*) FROM t1 JOIN t2 ON no_table.a = no_table.b",
        ] {
            let err = query_graph_postgres(sql).unwrap_err();
            assert!(
                err.to_string()
                    .contains("no_table in join condition is not in the query"),
                "{sql}: {err}"
            );
        }
    }

    #[test]
    fn join_using_is_declined() {
        // Lowering `USING` here would answer it with the projection of the equivalent `ON`,
        // so the server path declines it rather than desugaring it itself.
        let query = parse_select(
            Dialect::MySQL,
            "SELECT t1.x, t2.y FROM t1 JOIN t2 USING (x);",
        )
        .unwrap();
        let err = to_query_graph(query, readyset_data::Dialect::DEFAULT_MYSQL)
            .expect_err("JOIN ... USING must be declined on the server path");
        assert!(err.is_unsupported(), "got {err:?}");
    }

    #[test]
    fn order_by_aggregate() {
        let qg = make_query_graph(
            "SELECT t.a, t.b, sum(t.c) FROM t GROUP BY t.a, t.b ORDER BY sum(t.c);",
        );

        assert_eq!(
            qg.columns,
            vec![
                OutputColumn::Data {
                    alias: "a".into(),
                    column: Column::from("t.a")
                },
                OutputColumn::Data {
                    alias: "b".into(),
                    column: Column::from("t.b")
                },
                OutputColumn::Data {
                    alias: "sum(t.c)".into(),
                    column: Column {
                        name: "sum(t.c)".into(),
                        table: None
                    }
                }
            ]
        );

        assert_eq!(
            qg.aggregates,
            HashMap::from([(
                FunctionExpr::Sum {
                    expr: Box::new(Expr::Column("t.c".into())),
                    distinct: false,
                },
                "sum(t.c)".into()
            )])
        );
    }

    #[test]
    fn constant_filter() {
        let qg = make_query_graph("SELECT x FROM t WHERE x = $1 AND 1");
        assert_eq!(qg.global_predicates, vec![Expr::Literal(1.into())])
    }

    #[test]
    fn local_pred_in_join_condition() {
        let qg = make_query_graph("SELECT t1.x FROM t1 JOIN t2 ON t1.x = t2.x AND t2.y = 4");
        assert_eq!(
            qg.relations.get(&"t2".into()).unwrap().predicates,
            vec![Expr::BinaryOp {
                lhs: Box::new(Expr::Column("t2.y".into())),
                op: BinaryOperator::Equal,
                rhs: Box::new(Expr::Literal(4.into()))
            }]
        )
    }

    #[test]
    fn global_pred_in_join_condition() {
        let qg = make_query_graph("SELECT t1.x FROM t1 JOIN t2 ON t1.x = t2.x AND t2.is_thing");
        assert_eq!(
            qg.global_predicates,
            vec![Expr::Column("t2.is_thing".into())]
        )
    }

    #[test]
    fn local_pred_in_left_join() {
        let qg = make_query_graph(
            "SELECT t1.x FROM t1 LEFT JOIN t2 ON t2.x = 4 AND t1.y = 7 AND t1.z = t2.z",
        );

        let join = qg.edges.get(&("t1".into(), "t2".into())).unwrap();

        match join {
            QueryGraphEdge::LeftJoin {
                on,
                left_local_preds,
                right_local_preds,
                global_preds,
                params,
            } => {
                assert_eq!(
                    *on,
                    vec![JoinPredicate {
                        left: Column::from("t1.z"),
                        right: Column::from("t2.z")
                    }]
                );
                assert_eq!(
                    *left_local_preds,
                    vec![Expr::BinaryOp {
                        lhs: Box::new(Expr::Column("t1.y".into())),
                        op: BinaryOperator::Equal,
                        rhs: Box::new(Expr::Literal(7.into()))
                    }]
                );
                assert_eq!(
                    *right_local_preds,
                    vec![Expr::BinaryOp {
                        lhs: Box::new(Expr::Column("t2.x".into())),
                        op: BinaryOperator::Equal,
                        rhs: Box::new(Expr::Literal(4.into()))
                    }]
                );
                assert_eq!(*global_preds, vec![]);
                assert_eq!(*params, vec![]);
            }
            QueryGraphEdge::Join { .. } => panic!("Expected left join, got {join:?}"),
        }
    }

    #[test]
    fn computed_right_local_predicates_in_left_join() {
        let qg = make_query_graph(
            "SELECT foo.id, bar.text_value \
             FROM foo \
             LEFT JOIN bar \
               ON bar.id = foo.bar_id \
               AND bar.text_value IS NOT NULL \
               AND length(bar.text_value) <= 5 \
             WHERE foo.category = 'other'",
        );

        let join = qg.edges.get(&("foo".into(), "bar".into())).unwrap();

        match join {
            QueryGraphEdge::LeftJoin {
                on,
                left_local_preds,
                right_local_preds,
                global_preds,
                params,
            } => {
                assert_eq!(
                    *on,
                    vec![JoinPredicate {
                        left: Column::from("foo.bar_id"),
                        right: Column::from("bar.id"),
                    }]
                );
                assert!(left_local_preds.is_empty());
                // Both the IS NOT NULL and the length() predicate should be treated as right-local.
                assert_eq!(right_local_preds.len(), 2);
                assert!(global_preds.is_empty());
                assert!(params.is_empty());
            }
            QueryGraphEdge::Join { .. } => panic!("Expected left join, got {join:?}"),
        }
    }

    mod view_key {
        use super::*;

        #[test]
        fn one_to_one_equal_key() {
            let qg = make_query_graph("SELECT t.x FROM t WHERE t.x = $1");
            let key = qg.view_key(&Default::default()).unwrap();

            assert_eq!(key.index_type, IndexType::HashMap);
            assert_eq!(
                key.columns,
                vec![(
                    mir::Column::new(Some("t"), "x"),
                    ViewPlaceholder::OneToOne(1, BinaryOperator::Equal)
                )]
            )
        }

        #[test]
        fn double_equality_same_column() {
            let qg = make_query_graph("SELECT t.x FROM t WHERE t.x = $1 AND t.x = $2");
            let key = qg.view_key(&Default::default()).unwrap();

            assert_eq!(key.index_type, IndexType::HashMap);

            assert_eq!(
                key.columns,
                vec![
                    (
                        mir::Column::new(Some("t"), "x"),
                        ViewPlaceholder::OneToOne(2, BinaryOperator::Equal)
                    ),
                    (
                        mir::Column::new(Some("t"), "x"),
                        ViewPlaceholder::OneToOne(1, BinaryOperator::Equal)
                    )
                ]
            )
        }

        #[test]
        fn double_range_same_column() {
            let qg = make_query_graph("SELECT t.x FROM t WHERE t.x > $1 AND t.x > $2");
            let key = qg.view_key(&Default::default()).unwrap();

            assert_eq!(key.index_type, IndexType::BTreeMap);

            assert_eq!(
                key.columns,
                vec![
                    (
                        mir::Column::new(Some("t"), "x"),
                        ViewPlaceholder::OneToOne(1, BinaryOperator::Greater)
                    ),
                    (
                        mir::Column::new(Some("t"), "x"),
                        ViewPlaceholder::OneToOne(2, BinaryOperator::Greater)
                    )
                ]
            )
        }

        #[test]
        fn compound_keys() {
            let qg =
                make_query_graph("SELECT Cats.id FROM Cats WHERE Cats.name = $1 AND Cats.id = $2");
            let key = qg.view_key(&Default::default()).unwrap();

            assert_eq!(key.index_type, IndexType::HashMap);
            assert_eq!(
                key.columns,
                vec![
                    (
                        mir::Column::new(Some("Cats"), "id"),
                        ViewPlaceholder::OneToOne(2, BinaryOperator::Equal)
                    ),
                    (
                        mir::Column::new(Some("Cats"), "name"),
                        ViewPlaceholder::OneToOne(1, BinaryOperator::Equal)
                    ),
                ]
            );
        }

        #[test]
        fn one_to_one_range_key() {
            let qg = make_query_graph("SELECT t.x FROM t WHERE t.x > $1");
            let key = qg.view_key(&Default::default()).unwrap();

            assert_eq!(key.index_type, IndexType::BTreeMap);
            assert_eq!(
                key.columns,
                vec![(
                    mir::Column::new(Some("t"), "x"),
                    ViewPlaceholder::OneToOne(1, BinaryOperator::Greater)
                )]
            )
        }

        #[test]
        fn between_keys() {
            let qg = make_query_graph("SELECT t.x FROM t WHERE t.x >= $1 AND t.x <= $2");
            let key = qg.view_key(&Default::default()).unwrap();

            assert_eq!(key.index_type, IndexType::BTreeMap);
            assert_eq!(
                key.columns,
                vec![(
                    mir::Column::new(Some("t"), "x"),
                    ViewPlaceholder::Between(1, 2)
                )]
            );
        }

        #[test]
        fn between_keys_reversed() {
            let qg = make_query_graph("SELECT t.x FROM t WHERE t.x <= $1 AND t.x >= $2");
            let key = qg.view_key(&Default::default()).unwrap();

            assert_eq!(key.index_type, IndexType::BTreeMap);
            assert_eq!(
                key.columns,
                vec![(
                    mir::Column::new(Some("t"), "x"),
                    ViewPlaceholder::Between(2, 1)
                )]
            );
        }

        #[test]
        fn mixed_inclusive_and_equal() {
            let qg = make_query_graph("SELECT t.x FROM t WHERE t.x >= $1 AND t.y = $2");
            let key = qg
                .view_key(&mir::Config {
                    allow_mixed_comparisons: true,
                    ..Default::default()
                })
                .unwrap();

            assert_eq!(key.index_type, IndexType::BTreeMap);
            assert_eq!(
                key.columns,
                vec![
                    (
                        mir::Column::new(Some("t"), "y"),
                        ViewPlaceholder::OneToOne(2, BinaryOperator::Equal)
                    ),
                    (
                        mir::Column::new(Some("t"), "x"),
                        ViewPlaceholder::OneToOne(1, BinaryOperator::GreaterOrEqual)
                    ),
                ]
            );
        }

        #[test]
        fn mixed_opposite_ranges() {
            let qg =
                make_query_graph("SELECT t.x FROM t WHERE t.x > $1 AND t.y <= $2 AND t.z = $3");
            let key = qg
                .view_key(&mir::Config {
                    allow_mixed_comparisons: true,
                    ..Default::default()
                })
                .unwrap();

            assert_eq!(key.index_type, IndexType::BTreeMap);
            assert_eq!(
                key.columns,
                vec![
                    (
                        mir::Column::new(Some("t"), "z"),
                        ViewPlaceholder::OneToOne(3, BinaryOperator::Equal)
                    ),
                    (
                        mir::Column::new(Some("t"), "x"),
                        ViewPlaceholder::OneToOne(1, BinaryOperator::Greater)
                    ),
                    (
                        mir::Column::new(Some("t"), "y"),
                        ViewPlaceholder::OneToOne(2, BinaryOperator::LessOrEqual)
                    ),
                ]
            );
        }

        #[test]
        fn mixed_equal_and_between() {
            let qg =
                make_query_graph("SELECT t.x FROM t WHERE t.x >= $1 AND t.x <= $2 AND t.y = $3");
            let key = qg
                .view_key(&mir::Config {
                    allow_mixed_comparisons: true,
                    ..Default::default()
                })
                .unwrap();

            assert_eq!(key.index_type, IndexType::BTreeMap);
            assert_eq!(
                key.columns,
                vec![
                    (
                        mir::Column::new(Some("t"), "y"),
                        ViewPlaceholder::OneToOne(3, BinaryOperator::Equal)
                    ),
                    (
                        mir::Column::new(Some("t"), "x"),
                        ViewPlaceholder::Between(1, 2)
                    )
                ]
            );
        }

        #[test]
        fn mixed_equal_range_and_between() {
            let qg = make_query_graph(
                "SELECT t.x FROM t WHERE t.x >= $1 AND t.x <= $2 AND t.y < $3 AND t.z = $4",
            );
            let key = qg
                .view_key(&mir::Config {
                    allow_mixed_comparisons: true,
                    ..Default::default()
                })
                .unwrap();

            assert_eq!(key.index_type, IndexType::BTreeMap);
            assert_eq!(
                key.columns,
                vec![
                    (
                        mir::Column::new(Some("t"), "z"),
                        ViewPlaceholder::OneToOne(4, BinaryOperator::Equal)
                    ),
                    (
                        mir::Column::new(Some("t"), "x"),
                        ViewPlaceholder::Between(1, 2)
                    ),
                    (
                        mir::Column::new(Some("t"), "y"),
                        ViewPlaceholder::OneToOne(3, BinaryOperator::Less)
                    )
                ]
            );
        }

        #[test]
        fn paginated() {
            let qg = make_query_graph(
                "SELECT t.x FROM t WHERE t.x = $1 ORDER BY t.y ASC LIMIT 3 OFFSET $2",
            );
            let key = qg
                .view_key(&mir::Config {
                    allow_paginate: true,
                    ..Default::default()
                })
                .unwrap();

            assert_eq!(key.index_type, IndexType::HashMap);
            assert_eq!(
                key.columns,
                vec![
                    (
                        mir::Column::new(Some("t"), "x"),
                        ViewPlaceholder::OneToOne(1, BinaryOperator::Equal)
                    ),
                    (
                        mir::Column::named("__page_number"),
                        ViewPlaceholder::PageNumber {
                            offset_placeholder: 2,
                            limit: 3,
                        }
                    )
                ]
            );
        }
    }

    /// REA-6339: Parameterized WHERE on right side of LEFT JOIN with aggregation.
    mod left_join_right_side_params {
        use super::*;

        fn try_make_query_graph(sql: &str) -> ReadySetResult<QueryGraph> {
            let query = match parse_query(Dialect::MySQL, sql).unwrap() {
                SqlQuery::Select(stmt) => stmt,
                q => panic!("Unexpected query type; expected SelectStatement but got {q:?}"),
            };
            to_query_graph(query, readyset_data::Dialect::DEFAULT_MYSQL)
        }

        #[test]
        fn parameterized_where_on_left_join_right_side_with_agg_supported() {
            // REA-6339: Parameterized WHERE on right-side column of LEFT JOIN with
            // aggregation is supported. The parameter column becomes a GROUP BY column
            // in the aggregation. The LEFT JOIN's replay handling skips the right-side
            // count check when the replay key differs from the join key.
            let result = try_make_query_graph(
                "SELECT COUNT(*) FROM s \
                 LEFT JOIN (SELECT sn, test_int FROM spj CROSS JOIN dt) sub \
                 ON s.sn = sub.sn \
                 WHERE sub.test_int = ?",
            );
            result.unwrap();
        }

        #[test]
        fn parameterized_where_on_left_join_left_side_supported() {
            let result = try_make_query_graph(
                "SELECT COUNT(*) FROM s \
                 LEFT JOIN t ON s.id = t.id \
                 WHERE s.id = ?",
            );
            result.unwrap();
        }

        #[test]
        fn literal_where_on_left_join_right_side_supported() {
            let result = try_make_query_graph(
                "SELECT COUNT(*) FROM s \
                 LEFT JOIN (SELECT sn, test_int FROM spj CROSS JOIN dt) sub \
                 ON s.sn = sub.sn \
                 WHERE sub.test_int = 0",
            );
            result.unwrap();
        }

        #[test]
        fn parameterized_where_on_left_join_right_side_without_agg_supported() {
            // Without aggregation, the parameter is a simple view key lookup on
            // the materialized LEFT JOIN output, which works correctly.
            let result = try_make_query_graph(
                "SELECT J.aid, J.other FROM B \
                 LEFT JOIN (SELECT A.aid, A.other FROM A WHERE A.other = 5) AS J \
                 ON J.aid = B.bid \
                 WHERE J.aid = ?",
            );
            result.unwrap();
        }
    }

    mod values_row_limit {
        use super::*;

        /// Build the query graph for a VALUES query using PostgreSQL dialect.
        fn try_values_query_graph(num_rows: usize) -> ReadySetResult<QueryGraph> {
            let rows: String = (1..=num_rows)
                .map(|i| format!("({i})"))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "SELECT v.x, t.id FROM (VALUES {rows}) AS v(x) \
                 JOIN t ON t.id = v.x"
            );
            let stmt = parse_select(Dialect::PostgreSQL, &sql).unwrap();
            to_query_graph(stmt, readyset_data::Dialect::DEFAULT_MYSQL)
        }

        #[test]
        fn values_at_max_rows_succeeds() {
            try_values_query_graph(2_000).unwrap();
        }

        #[test]
        fn values_exceeding_max_rows_fails() {
            let err = try_values_query_graph(2_001).unwrap_err();
            assert!(
                err.to_string().contains("exceeds maximum of 2000"),
                "unexpected error: {err}"
            );
        }
    }

    fn make_pg_query_graph(sql: &str) -> QueryGraph {
        let stmt = readyset_sql_parsing::parse_select_with_config(
            readyset_sql_parsing::ParsingPreset::OnlySqlparser,
            Dialect::PostgreSQL,
            sql,
        )
        .unwrap();
        to_query_graph(stmt, readyset_data::Dialect::DEFAULT_POSTGRESQL).unwrap()
    }

    mod default_row {
        use super::*;

        #[test]
        fn bare_count_returns_zero() {
            let qg = make_query_graph("SELECT COUNT(*) FROM t");
            assert_eq!(qg.default_row, Some(vec![DfValue::Int(0)]));
        }

        #[test]
        fn bare_aggregate_returns_null() {
            let qg = make_pg_query_graph("SELECT SUM(x) FROM t");
            assert_eq!(qg.default_row, Some(vec![DfValue::None]));
        }

        // Verifies constant-folding produces the correct array contents,
        // not just "some array". Logictests cover the end-to-end behavior;
        // this unit test validates the internal DfValue structure.
        #[test]
        fn coalesce_array_agg_with_array_fallback() {
            let qg = make_pg_query_graph(
                "SELECT COALESCE(ARRAY_AGG(col), ARRAY['Empty String']) FROM t",
            );
            let row = qg.default_row.unwrap();
            assert_eq!(row.len(), 1);
            let DfValue::Array(arr) = &row[0] else {
                panic!("expected Array, got {:?}", row[0]);
            };
            let elements: Vec<&DfValue> = arr.values().collect();
            assert_eq!(elements, vec![&DfValue::from("Empty String")]);
        }

        #[test]
        fn with_group_by_returns_none() {
            let qg = make_query_graph("SELECT COUNT(*) FROM t GROUP BY x");
            assert_eq!(qg.default_row, None);
        }

        #[test]
        fn non_aggregate_returns_none() {
            let qg = make_query_graph("SELECT x FROM t");
            assert_eq!(qg.default_row, None);
        }
    }
}
