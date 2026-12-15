use std::collections::{HashMap, HashSet};
use std::convert::{TryFrom, TryInto};
use std::mem;

use dataflow_state::{PointKey, RangeKey};
use indexmap::IndexMap;
use itertools::{Either, Itertools};
use readyset_client::KeyComparison;
use readyset_errors::{ReadySetResult, internal_err};
use readyset_util::intervals::into_bound_endpoint;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use tracing::debug;
use vec1::{Vec1, vec1};

use dataflow_expression::Expr;

use super::Side;
use crate::prelude::*;
use crate::processing::{
    ColumnMiss, ColumnRef, ColumnSource, IngredientLookupResult, LookupIndex, LookupMode,
};

/// Kind of join
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinType {
    /// Left join between two views
    Left,
    /// Inner join between two views
    Inner,
}

/// Execution mode for joins.
#[derive(Debug)]
pub enum JoinExecutionMode {
    /// Regular Join, with upquery in one side and lookup using ON keys on other side.
    RegularLookup,
    /// Straddled with two upqueries. The half that completes a key is joined with the other half,
    /// read from its input's state.
    StraddledHashJoin,
    /// Straddled with one upquery and state lookups on other side. This is done when the right side is fully materialized and we are guaranteed to not miss on lookup.
    StraddledRegularLookup,
}

/// A mapping from an output column position to a source column index.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct EmitColumn {
    /// Index in the output row.
    output: usize,
    /// Column index in the source (left or right) row.
    source: usize,
}

/// Join rows between two nodes based on a (compound) equal join key
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Join {
    left: IndexPair,
    right: IndexPair,

    /// Key columns in the left and right parents respectively
    on: Vec<(usize, usize)>,

    // Which columns to emit
    emit: Vec<(Side, usize)>,

    /// The keys of a straddled index that the replay piece being processed fills, set by the
    /// domain before it processes a straddled half through this join.
    // We skip serde since we don't want the state of the node, just the configuration.
    #[serde(skip)]
    straddled_fills: Vec<KeyComparison>,

    /// The keys of `straddled_fills` whose other half was not in its input's state.
    #[serde(skip)]
    straddled_unpaired: Vec<KeyComparison>,

    kind: JoinType,
    // Indicates if the right side of the join is fully materialized.
    // If true, its guaranteed that we cannot miss on lookup.
    rhs_full_mat: bool,

    /// Missing upqueries for the other side of the join, by the keys of the replay that the join
    /// awaits from one side, that side, and the join's columns that missed. Several indexes of
    /// the join can await the same replay keys from one side, each with its own other side's
    /// columns.
    // We skip serde since we don't want the state of the node, just the configuration.
    #[serde(skip)]
    pub missing_upqueries: HashMap<(Vec<KeyComparison>, Side, Vec<usize>), Vec<ColumnMiss>>,

    /// Optional filter expression evaluated on left rows for LEFT JOINs.
    /// When present and the filter evaluates to false for a left row,
    /// the join skips the right-side lookup and directly emits a NULL-extended row.
    /// This implements correct LEFT JOIN semantics for ON-clause predicates
    /// that reference only the left side of the join.
    left_filter: Option<Expr>,

    /// Whether `generate_row_move` is safe to use (no duplicate columns from the same side
    /// in `emit`). Precomputed at construction time; recomputed in `post_deserialize`.
    #[serde(skip)]
    emit_move_safe: bool,

    /// Pre-split emit indices for left-side columns.
    /// Avoids per-column `Side` branching in the hot path.
    #[serde(skip)]
    emit_left: Vec<EmitColumn>,

    /// Pre-split emit indices for right-side columns.
    #[serde(skip)]
    emit_right: Vec<EmitColumn>,
}

impl Join {
    /// Create a new instance of Join
    ///
    /// `left` and `right` are the left and right parents respectively. `on` is a tuple specifying
    /// the join columns: (left_parent_column, right_parent_column) and `emit` dictates for each
    /// output colunm, which source and column should be used (true means left parent, and false
    /// means right parent).
    pub fn new(
        left: NodeIndex,
        right: NodeIndex,
        kind: JoinType,
        on: Vec<(usize, usize)>,
        emit: Vec<(Side, usize)>,
        rhs_full_mat: bool,
        left_filter: Option<Expr>,
    ) -> Self {
        debug!(
            "Join::new: left: {:?}, right: {:?}, kind: {:?}, on: {:?}, rhs_full_mat: {:?}",
            left, right, kind, on, rhs_full_mat
        );
        let mut join = Self {
            left: left.into(),
            right: right.into(),
            on,
            emit,
            straddled_fills: Default::default(),
            straddled_unpaired: Default::default(),
            kind,
            rhs_full_mat,
            missing_upqueries: Default::default(),
            left_filter,
            emit_move_safe: false,
            emit_left: Vec::new(),
            emit_right: Vec::new(),
        };
        join.recompute_emit_metadata();
        join
    }

    pub fn node_is_lhs(&self, node: LocalNodeIndex) -> bool {
        node == *self.left
    }

    /// Recompute all `#[serde(skip)]` emit-related metadata from `self.emit`.
    /// Called from `new()` and `post_deserialize()`.
    fn recompute_emit_metadata(&mut self) {
        self.emit_left = self
            .emit
            .iter()
            .enumerate()
            .filter(|&(_, &(side, _))| side == Side::Left)
            .map(|(i, &(_, col))| EmitColumn {
                output: i,
                source: col,
            })
            .collect();
        self.emit_right = self
            .emit
            .iter()
            .enumerate()
            .filter(|&(_, &(side, _))| side == Side::Right)
            .map(|(i, &(_, col))| EmitColumn {
                output: i,
                source: col,
            })
            .collect();
        self.emit_move_safe = {
            let mut left_cols = HashSet::new();
            let mut right_cols = HashSet::new();
            self.emit.iter().all(|&(side, col)| match side {
                Side::Left => left_cols.insert(col),
                Side::Right => right_cols.insert(col),
            })
        };
    }

    pub fn on_left(&self) -> Vec<usize> {
        self.on.iter().map(|(l, _)| *l).collect()
    }

    pub fn on_right(&self) -> Vec<usize> {
        self.on.iter().map(|(_, r)| *r).collect()
    }

    fn generate_row(&self, left: &[DfValue], right: &[DfValue]) -> Vec<DfValue> {
        let len = self.emit.len();
        let mut result = Vec::with_capacity(len);
        let vals = result.spare_capacity_mut();
        let mut c = 0;
        for &EmitColumn { output, source } in &self.emit_left {
            vals[output].write(left[source].clone());
            c += 1;
        }
        for &EmitColumn { output, source } in &self.emit_right {
            vals[output].write(right[source].clone());
            c += 1;
        }
        assert_eq!(c, len);
        // SAFETY: all `len` slots written via emit_left ∪ emit_right; assert above confirms.
        unsafe {
            result.set_len(len);
        }
        result
    }

    /// Like [`generate_row`], but moves values from the owned side instead of cloning.
    /// The caller must not read from `owned` after this call.
    fn generate_row_move(
        &self,
        owned: &mut [DfValue],
        borrowed: &[DfValue],
        owned_is_left: bool,
    ) -> Vec<DfValue> {
        let len = self.emit.len();
        let mut result = Vec::with_capacity(len);
        let vals = result.spare_capacity_mut();
        let (move_cols, clone_cols) = if owned_is_left {
            (&self.emit_left, &self.emit_right)
        } else {
            (&self.emit_right, &self.emit_left)
        };
        for &EmitColumn { output, source } in move_cols {
            vals[output].write(mem::take(&mut owned[source]));
        }
        for &EmitColumn { output, source } in clone_cols {
            vals[output].write(borrowed[source].clone());
        }
        // SAFETY: all `len` slots written via move_cols ∪ clone_cols.
        unsafe {
            result.set_len(len);
        }
        result
    }

    /// Build a hash map from one of the sides of the join.
    fn build_join_hash_map<'a>(
        &'a self,
        records: &'a Records,
        key: &[usize],
    ) -> HashMap<Vec<&'a DfValue>, Vec<&'a Record>> {
        let mut hm = HashMap::new();
        for rec in records {
            let key: Vec<&DfValue> = key.iter().map(|idx| &rec[*idx]).collect();
            hm.entry(key)
                .and_modify(|entry: &mut Vec<&Record>| entry.push(rec))
                .or_insert(vec![rec]);
        }
        hm
    }

    /// Perform a hash join between two sets of records.
    fn hash_join(&self, left: Records, right: Records) -> ReadySetResult<Records> {
        let mut probe_keys = vec![];
        let mut build_keys = vec![];
        let probe_is_left = left.len() > right.len();
        let mut ret: Vec<Record> = Vec::with_capacity(left.len().max(right.len()));
        for (left_key, right_key) in &self.on {
            match probe_is_left {
                true => {
                    probe_keys.push(*left_key);
                    build_keys.push(*right_key);
                }
                false => {
                    probe_keys.push(*right_key);
                    build_keys.push(*left_key);
                }
            }
        }
        let (probe_side, build_side) = match probe_is_left {
            true => (&left, &right),
            false => (&right, &left),
        };
        let hm = self.build_join_hash_map(build_side, &build_keys);

        let mut key: Vec<&DfValue> = vec![&DfValue::None; probe_keys.len()];

        if self.kind == JoinType::Left && !probe_is_left {
            // When probe is right and build is left for a LEFT JOIN,
            // we need to handle this differently: iterate left (build) side
            // and look up right (probe) side.
            // For correctness, iterate left records directly.
            let right_keys: Vec<usize> = self.on.iter().map(|(_, r)| *r).collect();
            let left_keys: Vec<usize> = self.on.iter().map(|(l, _)| *l).collect();
            let right_hm = self.build_join_hash_map(&right, &right_keys);

            let mut rkey: Vec<&DfValue> = vec![&DfValue::None; left_keys.len()];
            for left_rec in left.iter() {
                invariant!(
                    left_rec.is_positive(),
                    "replays should only include positive records"
                );
                if !self.left_filter_passes(left_rec.row())? {
                    ret.push(Record::Positive(self.generate_null(left_rec.row())));
                    continue;
                }
                for i in 0..left_keys.len() {
                    rkey[i] = &left_rec[left_keys[i]];
                }
                if let Some(right_recs) = right_hm.get(&rkey) {
                    for right_rec in right_recs {
                        ret.push(Record::Positive(
                            self.generate_row(left_rec.row(), right_rec.row()),
                        ));
                    }
                } else {
                    ret.push(Record::Positive(self.generate_null(left_rec.row())));
                }
            }
            return Ok(ret.into());
        }

        for prob_rec in probe_side {
            for i in 0..probe_keys.len() {
                key[i] = &prob_rec[probe_keys[i]];
            }

            // For LEFT JOINs where probe is left, check the filter
            let filter_passes = if self.kind == JoinType::Left && probe_is_left {
                self.left_filter_passes(prob_rec.row())?
            } else {
                true
            };

            if !filter_passes {
                // Left row fails filter — emit NULL-extended
                invariant!(
                    prob_rec.is_positive(),
                    "replays should only include positive records"
                );
                ret.push(Record::Positive(self.generate_null(prob_rec.row())));
                continue;
            }

            if let Some(build_recs) = hm.get(&key) {
                invariant!(
                    prob_rec.is_positive(),
                    "replays should only include positive records"
                );
                for build_rec in build_recs {
                    invariant!(
                        build_rec.is_positive(),
                        "replays should only include positive records"
                    );

                    match probe_is_left {
                        true => ret.push(Record::Positive(
                            self.generate_row(prob_rec.row(), build_rec.row()),
                        )),
                        false => ret.push(Record::Positive(
                            self.generate_row(build_rec.row(), prob_rec.row()),
                        )),
                    }
                }
            } else if self.kind == JoinType::Left && probe_is_left {
                // Left row with no right match — emit NULL-extended
                invariant!(
                    prob_rec.is_positive(),
                    "replays should only include positive records"
                );
                ret.push(Record::Positive(self.generate_null(prob_rec.row())));
            }
        }
        Ok(ret.into())
    }

    fn generate_null(&self, left: &[DfValue]) -> Vec<DfValue> {
        let len = self.emit.len();
        let mut result = vec![DfValue::None; len];
        for &EmitColumn { output, source } in &self.emit_left {
            result[output] = left[source].clone();
        }
        result
    }

    /// Returns `true` if the left row passes the `left_filter`, or if no filter is set.
    ///
    /// # Errors
    /// Propagates any evaluation error from the filter expression.
    fn left_filter_passes(&self, row: &[DfValue]) -> ReadySetResult<bool> {
        match &self.left_filter {
            Some(filter) => Ok(filter.eval(row)?.is_truthy()),
            None => Ok(true),
        }
    }

    /// Given a column index, check if it comes from the left or the right side of the join.
    ///
    /// # Arguments
    ///
    /// * `col` - the column index to resolve.
    ///
    /// # Returns
    ///
    /// A tuple of (left column index, right column index).
    fn resolve_col(&self, col: usize) -> (Option<usize>, Option<usize>) {
        let (side, pcol) = self.emit[col];

        if let Some((on_l, on_r)) = self
            .on
            .iter()
            // if the column comes from the left and is in the join, find the corresponding right
            // column
            .find(|(l, _)| side == Side::Left && *l == pcol)
            // otherwise, if the column comes from the right and is in the join, find the
            // corresponding left column
            .or_else(|| {
                self.on
                    .iter()
                    .find(|(_, r)| side == Side::Right && *r == pcol)
            })
        {
            // Join column comes from both parents
            (Some(*on_l), Some(*on_r))
        } else if side == Side::Left {
            (Some(pcol), None)
        } else {
            (None, Some(pcol))
        }
    }

    /// Given a list of column indices, resolve them into left and right key column indices.
    fn resolve_cols(&self, cols: &[usize]) -> (SmallVec<[usize; 8]>, SmallVec<[usize; 8]>) {
        let mut left_cols = SmallVec::<[usize; 8]>::new();
        let mut right_cols = SmallVec::<[usize; 8]>::new();
        for col in cols {
            let (left_idx, right_idx) = self.resolve_col(*col);
            if let Some(li) = left_idx {
                left_cols.push(li);
            } else if let Some(ri) = right_idx {
                right_cols.push(ri);
            }
        }
        (left_cols, right_cols)
    }

    /// Given a replay and the node this replay is from, determine the JoinExecutionMode.
    /// If we can trace all the replay columns to a single side of the join, we can execute a regular join. (The
    /// predicates come from this side and all we need to do is to lookup the other side based on the ON keys).
    /// If we cannot trace all the replay columns to a single side of the join, we are executing a straddled join.
    /// If the right side is fully materialized, we trigger just a single upquery and we can lookup the right side
    /// using the ON keys + the predicates we are missing on. Otherwise (rhs not fully materialized), we expect two
    /// upquery responses. The half that completes a key is joined with the other half, read from its
    /// input's state.
    ///
    /// # Parameters
    /// - replay: The replay context.
    /// - from: The node this replay is from.
    ///
    /// # Returns
    /// - The JoinExecutionMode.
    fn execution_type_for_replay(
        &self,
        replay: &ReplayContext<'_>,
        from: LocalNodeIndex,
    ) -> JoinExecutionMode {
        match self.trace_replay_column_source(replay, from) {
            Ok(_) => JoinExecutionMode::RegularLookup,
            Err(_) => {
                if self.rhs_full_mat {
                    JoinExecutionMode::StraddledRegularLookup
                } else {
                    JoinExecutionMode::StraddledHashJoin
                }
            }
        }
    }

    /// Translate the replay column index into the columns indexes in the parent table.
    /// If any of the columns are generated, or if we have multiple columns and they come
    /// from different sides of the join (Straddled Joins), return an error.
    fn trace_replay_column_source(
        &self,
        replay: &ReplayContext<'_>,
        from: LocalNodeIndex,
    ) -> Result<Option<Vec<usize>>, ()> {
        replay
            .cols()
            .map(|cols| {
                cols.iter()
                    .map(|&col| -> Result<usize, ()> {
                        match self.emit[col] {
                            (Side::Left, l) if from == *self.left => return Ok(l),
                            (Side::Right, r) if from == *self.right => return Ok(r),
                            (Side::Left, l) => {
                                if let Some(r) = self
                                    .on
                                    .iter()
                                    .find_map(|(on_l, r)| if *on_l == l { Some(r) } else { None })
                                {
                                    // since we didn't hit the case above, we know that the
                                    // message
                                    // *isn't* from left.
                                    return Ok(*r);
                                }
                            }
                            (Side::Right, r) => {
                                if let Some(l) = self
                                    .on
                                    .iter()
                                    .find_map(|(l, on_r)| if *on_r == r { Some(l) } else { None })
                                {
                                    // same
                                    return Ok(*l);
                                }
                            }
                        }
                        Err(())
                    })
                    .collect()
            })
            .transpose()
    }

    /// Add a missing upquery for the other side of the join.
    pub fn add_missing_upquery(
        &mut self,
        key_cols: Vec<KeyComparison>,
        side: Side,
        columns: &[usize],
        missed_keys: ColumnMiss,
    ) {
        self.missing_upqueries
            .entry((key_cols, side, columns.to_vec()))
            .and_modify(|entry| {
                // Ensure all existing entries have the same column indices as the new one
                debug_assert!(
                    entry
                        .iter()
                        .all(|miss| { miss.column_indices == missed_keys.column_indices })
                );
                // Every downstream replay path that misses on this key records its own upquery,
                // and each entry drives another lookup and another copy of the joined rows, so
                // only distinct misses belong here.
                if !entry.contains(&missed_keys) {
                    entry.push(missed_keys.clone());
                }
            })
            .or_insert_with(|| vec![missed_keys.clone()]);
    }

    /// Execute a regular lookup for a join. This happens when we have predicates only on one side of the join.
    fn execute_regular_lookup(
        &mut self,
        replay: &ReplayContext<'_>,
        from: LocalNodeIndex,
        rs: Records,
        nodes: &DomainNodes,
        state: &StateMap,
    ) -> ReadySetResult<ProcessingResult> {
        let mut misses = Vec::new();
        let mut lookups = Vec::new();

        let from_left = from == *self.left;

        let other = if from_left { *self.right } else { *self.left };

        let replay_key_cols = self.trace_replay_column_source(replay, from);

        // On clause columns from this side (ts) and other side (os)
        let (on_cols_ts, on_cols_os): (Vec<usize>, Vec<usize>) = if from_left {
            self.on.iter().copied().unzip()
        } else {
            let (on_cols_os, on_cols_ts) = self.on.iter().copied().unzip();
            (on_cols_ts, on_cols_os)
        };
        let replay_key_cols =
            replay_key_cols.expect("replay columns must map through emit for regular lookup");
        if rs.is_empty() {
            return Ok(ProcessingResult {
                results: rs,
                ..Default::default()
            });
        }

        let mut ret: Vec<Record> = Vec::with_capacity(rs.len());

        // One group per join key across the whole batch: the NULL-row accounting below recovers a
        // key's right-side count before the batch from the count after it and the group's net
        // change.
        let mut grouped_records: IndexMap<Vec<DfValue>, Vec<Record>> = IndexMap::new();
        for rec in rs {
            let key = on_cols_ts.iter().map(|i| rec[*i].clone()).collect();
            grouped_records.entry(key).or_default().push(rec);
        }

        let is_replay = replay_key_cols.is_some();
        // Only a regular update falls back on a weak index where the join key is a hole; a
        // replay needs *all* rows, so it misses there instead.
        // Also use Strict mode if the other side is a Constant node, since Constant
        // nodes are fully materialized and don't support weak indices.
        let from_is_constant = nodes[from].borrow().is_constant();
        let other_is_constant = nodes[other].borrow().is_constant();

        let lookup_mode = if is_replay || from_is_constant || other_is_constant {
            LookupMode::Strict
        } else {
            LookupMode::Weak
        };

        for (join_key, group) in grouped_records.into_iter() {
            // [note: null-join-keys]
            // The semantics of NULL in SQL are tri-state - while obviously `1 = 1`, it is *not* the
            // case that `null = null`. Usually this is irrelevant for lookups into state since it's
            // impossible to upquery for null keys (since IS and IS NOT can't be parameterized,
            // syntactically), but we *do* have to have an extra case here in the case of join
            // lookups - two NULL join keys should *not* match each other in the semantics of the
            // join, even though they *would* match normally due to the semantics of the DfValue
            // type.
            let nulls = join_key.iter().any(|v| v.is_none());

            // The difference between a left join and an inner join, is that for the former we must
            // emit rows with nulls even if we later get no match in the other side.

            let mut new_right_count = None;

            if self.kind == JoinType::Left && !from_left {
                // The right input's rows under the key once this arrival is applied. A filled key
                // holds all of them, possibly none; a weak index reports a key without rows as a
                // miss, so it only stands in where the strict index has a hole.
                let key = PointKey::from(join_key.iter().cloned());
                let strict = self.lookup(
                    *self.right,
                    &self.on_right(),
                    &key,
                    nodes,
                    state,
                    LookupMode::Strict,
                )?;
                let rc = match strict {
                    IngredientLookupResult::Miss => self.lookup(
                        *self.right,
                        &self.on_right(),
                        &key,
                        nodes,
                        state,
                        lookup_mode,
                    )?,
                    filled => filled,
                };

                match rc {
                    IngredientLookupResult::Records(rc) => {
                        if replay_key_cols.is_some() && !nulls {
                            lookups.push(Lookup {
                                on: *self.right,
                                cols: self.on_right(),
                                key: join_key
                                    .clone()
                                    .try_into()
                                    .map_err(|_| internal_err!("Empty join key"))?,
                            });
                        }

                        let rc = rc.count();
                        new_right_count = Some(rc);
                    }
                    IngredientLookupResult::Miss => {
                        // We got something from right, but that row's join key is not in
                        // right's state. This can happen in two cases:
                        //
                        // 1. Two partial indices on right (e.g., on column `a` = join key and
                        //    column `b` = non-join key). A replay for b=4 brings (a=1,b=4),
                        //    but a=1 is a hole in the [a] index. We should skip this record
                        //    so the system can fill a=1 first, then retry b=4.
                        //
                        // 2. The replay is for a non-join-key column (e.g., test_int) while
                        //    the right side is only indexed on that column, not the join key.
                        //    The join-key lookup misses because the join-key index was never
                        //    filled by this replay. In this case, the NULL emission/retraction
                        //    count is irrelevant — the replay is filling a downstream hole
                        //    from scratch — so we proceed without the count. (REA-6339)
                        if let Some(ref rkc) = replay_key_cols {
                            // Compare as sets: rkc is ordered by replay.cols()
                            // (downstream index), while on_cols_ts is ordered by
                            // self.on declaration.  For compound keys these can
                            // differ, so a plain slice comparison would give a
                            // false negative.
                            let replay_is_join_key = rkc.len() == on_cols_ts.len()
                                && rkc.iter().all(|c| on_cols_ts.contains(c));
                            if replay_is_join_key {
                                // Case 1: replay key IS the join key, skip and retry later.
                                continue;
                            }
                            // Case 2: replay key differs from join key, proceed without
                            // the right-side count (disables NULL emission/retraction).
                            // (REA-6339)
                        } else {
                            // Non-replay update: right-side join-key index is a hole,
                            // skip this record (picked up on a future replay).
                            continue;
                        }
                    }
                }
            }

            let mut other_lookup = match nulls {
                true => IngredientLookupResult::empty(),
                false => {
                    let key = PointKey::from(join_key.iter().cloned());
                    let strict =
                        self.lookup(other, &on_cols_os, &key, nodes, state, LookupMode::Strict)?;
                    match strict {
                        IngredientLookupResult::Miss if lookup_mode == LookupMode::Weak => {
                            // A hole's weak rows are only those the input's other indexes keep.
                            // An entry keyed by the other input's columns kept the rows it pairs
                            // with when it was filled, but an entry keyed by this write's own
                            // columns can need a row the hole dropped, so those entries are
                            // evicted as on a miss.
                            let weak = self.lookup(
                                other,
                                &on_cols_os,
                                &key,
                                nodes,
                                state,
                                LookupMode::Weak,
                            )?;
                            if let IngredientLookupResult::Records(_) = weak {
                                antithesis_sdk::assert_reachable!(
                                    "join paired a write with the weak rows of a join-key hole"
                                );
                                misses.extend(group.iter().map(|record| {
                                    Miss::builder()
                                        .on(other)
                                        .lookup_idx(on_cols_os.clone())
                                        .lookup_key(on_cols_ts.clone())
                                        .replay(replay)
                                        .replay_key_cols(replay_key_cols.as_deref())
                                        .record(record.to_vec())
                                        .build()
                                }));
                            }
                            weak
                        }
                        strict => strict,
                    }
                }
            };

            let other_records = match other_lookup.take() {
                IngredientLookupResult::Records(recs) => recs,
                IngredientLookupResult::Miss => {
                    if self.rhs_full_mat && other == *self.right {
                        // This lookup must not miss while `rhs_full_mat` is set. The flag makes a
                        // straddled read upquery the left input only, so a reader can hold the key
                        // of these records while the right input has a hole at their join key. The
                        // join drops records that miss, and that reader does not get them.
                        antithesis_sdk::assert_unreachable!(
                            "join missed a lookup into the base it reads directly",
                            &serde_json::json!({ "node": other.id(), "columns": on_cols_os })
                        );
                    }
                    misses.extend(group.into_iter().map(|record| {
                        Miss::builder()
                            .on(other)
                            .lookup_idx(on_cols_os.clone())
                            .lookup_key(on_cols_ts.clone())
                            .replay(replay)
                            .replay_key_cols(replay_key_cols.as_deref())
                            .record(record.into_row())
                            .build()
                    }));
                    continue;
                }
            };

            if is_replay && !nulls {
                lookups.push(Lookup {
                    on: other,
                    cols: on_cols_os.clone(),
                    key: join_key
                        .try_into()
                        .map_err(|_| internal_err!("Empty join key"))?,
                });
            }

            let other_rows = other_records.collect::<Result<Vec<_>, _>>()?;

            let mut rc_diff = 0isize;
            for r in group {
                let (mut row, positive) = r.extract();

                rc_diff += if positive { 1 } else { -1 };

                // For LEFT JOINs from the left side, check the left_filter.
                // If it fails, this row should be NULL-extended regardless of matches.
                let left_filter_passes = if from_left && self.kind == JoinType::Left {
                    self.left_filter_passes(&row)?
                } else {
                    true
                };

                if !left_filter_passes {
                    // ON-clause LHS predicate failed - emit NULL-extended row
                    ret.push((self.generate_null(&row), positive).into());
                } else if other_rows.is_empty() {
                    if self.kind == JoinType::Left && from_left {
                        // left join, got a thing from left, no rows in right == NULL
                        ret.push((self.generate_null(&row), positive).into());
                    }
                } else {
                    let last_other = other_rows.len() - 1;
                    for (idx, other) in other_rows.iter().enumerate() {
                        // When processing from the right side, check if the left row
                        // passes the filter
                        if !from_left && !self.left_filter_passes(other)? {
                            continue;
                        }

                        if self.emit_move_safe && idx == last_other {
                            // Move values from the owned row on the last iteration
                            // to avoid cloning "this side" columns.
                            ret.push(
                                (self.generate_row_move(&mut row, other, from_left), positive)
                                    .into(),
                            );
                        } else if from_left {
                            ret.push((self.generate_row(&row, other), positive).into());
                        } else {
                            ret.push((self.generate_row(other, &row), positive).into());
                        }
                    }
                }
            }

            // For a left join with updates from the right side, we also have to emit/delete NULL
            // rows if row count changed to/from zero
            if let Some(new_rc) = new_right_count {
                let old_rc = new_rc as isize - rc_diff;
                if new_rc == 0 && old_rc != 0 {
                    for other in other_rows.iter() {
                        // Skip left rows where the left_filter currently fails — while the
                        // filter does not pass, these rows remain NULL-extended and should
                        // not be affected by right-side match count changes.
                        if !self.left_filter_passes(other)? {
                            continue;
                        }
                        ret.push((self.generate_null(other), true).into());
                    }
                } else if new_rc != 0 && old_rc == 0 {
                    for other in other_rows.iter() {
                        if !self.left_filter_passes(other)? {
                            continue;
                        }
                        ret.push((self.generate_null(other), false).into());
                    }
                }
            }
        }

        Ok(ProcessingResult {
            results: ret.into(),
            lookups,
            misses,
        })
    }

    /// Joins a half of a straddled replay with the other input's half of each key it fills.
    ///
    /// Both halves are replayed into their input's state, so the other half is read there, through
    /// a stateless input if need be. A half that fills no key emits nothing, and a key whose other
    /// half is missing from its input's state is left to the domain in `straddled_unpaired`.
    fn execute_straddled_hash_join(
        &mut self,
        replay: &ReplayContext<'_>,
        from: LocalNodeIndex,
        rs: Records,
        nodes: &DomainNodes,
        state: &StateMap,
    ) -> ReadySetResult<ProcessingResult> {
        let Some(cols) = replay.cols() else {
            internal!("straddled hash join outside a partial replay");
        };
        let (points, ranges): (Vec<_>, Vec<_>) = mem::take(&mut self.straddled_fills)
            .into_iter()
            .partition_map(|key| match key {
                KeyComparison::Equal(values) => Either::Left(values),
                range => Either::Right(range),
            });
        let mut results = Vec::new();

        // Ranges can overlap, so each joins only the rows of its own halves.
        for key in ranges {
            let (this, other) = self.straddled_halves(from, cols, vec1![key.clone()])?;
            let Some(other_rows) =
                self.lookup_straddled_half(&other, other.missed_keys.first(), nodes, state)?
            else {
                self.straddled_unpaired.push(key);
                continue;
            };
            let this_key = this.missed_keys.first();
            let this_rows = rs
                .iter()
                .filter(|r| this_key.contains(this.column_indices.iter().map(|c| &r.rec()[*c])))
                .cloned()
                .collect::<Records>();
            results.extend(self.join_straddled_halves(from, this_rows, other_rows)?);
        }
        if let Ok(points) = Vec1::try_from(points) {
            results.extend(self.join_straddled_points(from, cols, points, rs, nodes, state)?);
        }
        Ok(ProcessingResult {
            results: results.into(),
            ..Default::default()
        })
    }

    /// Joins `rs`, a half from the input `from`, with the other halves of the point keys `points`
    /// at once, reading each distinct other half once. A half then also joins the other halves of
    /// keys it is not part of, so only the rows of paired keys stay.
    fn join_straddled_points(
        &mut self,
        from: LocalNodeIndex,
        cols: &[usize],
        points: Vec1<Vec1<DfValue>>,
        rs: Records,
        nodes: &DomainNodes,
        state: &StateMap,
    ) -> ReadySetResult<Records> {
        let keys = points.mapped_ref(|values| KeyComparison::Equal(values.clone()));
        let (_, other) = self.straddled_halves(from, cols, keys)?;
        let mut other_rows = Records::default();
        let mut missing = HashSet::new();
        for half in other.missed_keys.iter().unique() {
            match self.lookup_straddled_half(&other, half, nodes, state)? {
                Some(rows) => other_rows.extend(rows),
                None => {
                    missing.insert(half);
                }
            }
        }
        let mut paired = HashSet::new();
        for (values, half) in points.iter().zip(&other.missed_keys) {
            if missing.contains(half) {
                self.straddled_unpaired
                    .push(KeyComparison::Equal(values.clone()));
            } else {
                paired.insert(values.iter().collect::<Vec<_>>());
            }
        }
        if paired.is_empty() {
            return Ok(Records::default());
        }
        let mut joined = self.join_straddled_halves(from, rs, other_rows)?;
        joined.retain(|row| {
            // Reborrowed, so the lifetime of its values can shrink to the row's
            let paired: &HashSet<Vec<&DfValue>> = &paired;
            let key = cols.iter().map(|&c| &row[c]).collect::<SmallVec<[_; 4]>>();
            paired.contains(key.as_slice())
        });
        Ok(joined)
    }

    /// Splits straddled `keys` of `cols` into the half on the input `from` and the half on the
    /// other input.
    fn straddled_halves(
        &mut self,
        from: LocalNodeIndex,
        cols: &[usize],
        keys: Vec1<KeyComparison>,
    ) -> ReadySetResult<(ColumnMiss, ColumnMiss)> {
        let split = self.handle_upquery(ColumnMiss {
            node: from,
            column_indices: cols.into(),
            missed_keys: keys,
        })?;
        let Ok([left, right]) = <[ColumnMiss; 2]>::try_from(split) else {
            internal!("a straddled key did not split onto both inputs");
        };
        Ok(if from == *self.left {
            (left, right)
        } else {
            (right, left)
        })
    }

    /// Hash joins the rows of the input `from` with rows of the other input.
    fn join_straddled_halves(
        &self,
        from: LocalNodeIndex,
        this: Records,
        other: Records,
    ) -> ReadySetResult<Records> {
        if from == *self.left {
            self.hash_join(this, other)
        } else {
            self.hash_join(other, this)
        }
    }

    /// Reads the rows of `key` in `half`'s input from its state, or `None` if the input has a hole
    /// there.
    fn lookup_straddled_half(
        &self,
        half: &ColumnMiss,
        key: &KeyComparison,
        nodes: &DomainNodes,
        state: &StateMap,
    ) -> ReadySetResult<Option<Records>> {
        let rows = match key {
            KeyComparison::Equal(key) => self.lookup(
                half.node,
                &half.column_indices,
                &PointKey::from(key.iter().cloned()),
                nodes,
                state,
                LookupMode::Strict,
            )?,
            KeyComparison::Range(range) => self.lookup_range(
                half.node,
                &half.column_indices,
                &RangeKey::from(range),
                nodes,
                state,
            )?,
        };
        let IngredientLookupResult::Records(rows) = rows else {
            return Ok(None);
        };
        rows.map(|r| r.map(|row| Record::Positive(row.into_owned())))
            .collect::<ReadySetResult<Records>>()
            .map(Some)
    }

    /// Sets the keys of a straddled index that the next replay piece fills.
    pub fn set_straddled_fills(&mut self, keys: Vec<KeyComparison>) {
        self.straddled_fills = keys;
    }

    /// Takes the keys of the last replay piece's fills whose other half was not in its input's
    /// state. Those keys hold no rows and must be holes again.
    pub fn take_straddled_unpaired(&mut self) -> Vec<KeyComparison> {
        self.straddled_fills.clear();
        mem::take(&mut self.straddled_unpaired)
    }

    /// Given a node index where the replay is coming from, return the side of
    /// the join that the replay is coming from, the other side of the join as
    /// node index and a pair of vectors of ON clause columns from this side
    /// (ts) and other side (os).
    fn get_side_and_on_cols(
        &self,
        from: LocalNodeIndex,
    ) -> (Side, LocalNodeIndex, (Vec<usize>, Vec<usize>)) {
        if from == *self.left {
            (Side::Left, *self.right, self.on.iter().copied().unzip())
        } else {
            let (on_cols_os, on_cols_ts): (Vec<usize>, Vec<usize>) =
                self.on.iter().copied().unzip();
            (Side::Right, *self.left, (on_cols_ts, on_cols_os))
        }
    }

    /// Execute a straddled lookup. One side of the join has arrived. We need to figure out which records
    /// from the other side to lookup. See [the docs section on straddled joins][straddled-joins] for more
    /// information about how we handle the execution.
    ///
    /// [straddled-joins]: http://docs/dataflow/replay_paths.html#straddled-joins
    fn execute_straddled_regular_lookup(
        &mut self,
        replay: &ReplayContext<'_>,
        from: LocalNodeIndex,
        rs: Records,
        nodes: &DomainNodes,
        state: &StateMap,
    ) -> ReadySetResult<ProcessingResult> {
        if rs.is_empty() {
            return Ok(ProcessingResult {
                results: rs,
                ..Default::default()
            });
        }
        let mut lookups = Vec::with_capacity(rs.len());
        let mut results = Records::from(Vec::<Record>::with_capacity(rs.len() * 2));
        let mut os_key_buffer = Vec::with_capacity(8);
        let (side, os_node, (on_cols_idx_ts, on_cols_idx_os)) = self.get_side_and_on_cols(from);

        // 1. From replay.cols which columns come from this side of the join
        let replay_cols = replay.cols().unwrap();
        let (left_key_cols, right_key_cols) = self.resolve_cols(replay_cols);

        // 2. Pre-group records by replay key and join key
        let grouped_records = Self::group_records_by_replay_key(
            &rs,
            &left_key_cols,
            &right_key_cols,
            &on_cols_idx_ts,
            side,
        );

        // 3. Process each replay key using pre-grouped records.
        // TODO: One optimization is to key group_records by replay key and join key, so we don't need to skip the ones
        //that don't match the current key.
        let replay_keys = replay.keys().unwrap();
        for key in replay_keys {
            let other_predicate = self
                .missing_upqueries
                .remove(&(vec![key.to_owned()], side, replay_cols.to_vec()))
                .ok_or_else(|| internal_err!("No missing keys found for key {:?}", key))?;

            let mut os_key_col_idx = SmallVec::<[usize; 8]>::from_slice(&on_cols_idx_os);

            // We have an invariant that the columns we are missing on are the same for all
            // entries in the missing_upqueries map. Safe to extract columns from first entry
            os_key_col_idx.extend_from_slice(&other_predicate[0].column_indices);

            // 4. For each record, we need to build the new lookup key, based on the record ON column + the original predicate from the other side of the join.
            // Process pre-grouped records directly to avoid extra memory allocation
            for ((group_replay_key, join_key), group_records) in &grouped_records {
                if !key.contains(group_replay_key) {
                    continue;
                }
                // Process each predicate key
                for missing_key in &other_predicate {
                    os_key_buffer.clear();
                    os_key_buffer.extend_from_slice(join_key);

                    // 5. Execute the lookup for the new key & generate the result set.
                    let other_side_records = self.lookup_other_side_records(
                        missing_key,
                        &mut os_key_buffer,
                        &mut lookups,
                        os_node,
                        &os_key_col_idx,
                        nodes,
                        state,
                        &on_cols_idx_os,
                    )?;

                    if self.kind == JoinType::Left && side == Side::Left {
                        // Records come from left side; check left_filter on each left row
                        for row in group_records {
                            if !self.left_filter_passes(row.row())? {
                                results.push((self.generate_null(row.row()), true).into());
                                continue;
                            }
                            if other_side_records.is_empty() {
                                results.push((self.generate_null(row.row()), true).into());
                            } else {
                                for other_row in &other_side_records {
                                    results.push(
                                        (self.generate_row(row.row(), other_row.row()), true)
                                            .into(),
                                    );
                                }
                            }
                        }
                    } else if self.kind == JoinType::Left && side == Side::Right {
                        // Records come from right side; other_side_records are left rows
                        for other_row in &other_side_records {
                            if !self.left_filter_passes(other_row.row())? {
                                // Left row fails filter — skip matched rows
                                continue;
                            }
                            for row in group_records {
                                results.push(
                                    (self.generate_row(other_row.row(), row.row()), true).into(),
                                );
                            }
                        }
                    } else {
                        for other_row in &other_side_records {
                            for row in group_records {
                                if side == Side::Left {
                                    results.push(
                                        (self.generate_row(row.row(), other_row.row()), true)
                                            .into(),
                                    );
                                } else {
                                    results.push(
                                        (self.generate_row(other_row.row(), row.row()), true)
                                            .into(),
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(ProcessingResult {
            results,
            lookups,
            misses: Vec::new(),
        })
    }

    /// Group records by replay key and join key.
    ///
    /// # Arguments
    /// * `rs` - A reference to the records to group.
    /// * `left_key_cols` - The column indices from replay that come from the left side of the join.
    /// * `right_key_cols` - The column indices from replay that come from the right side of the join.
    /// * `on_cols_ts` - The column indices from the ON clause that come from the this side of the join.
    /// * `side` - The side of the join that the records are coming from.
    ///
    /// # Returns
    /// A map of (replay key, join key) to a reference list of records.
    fn group_records_by_replay_key<'a>(
        rs: &'a Records,
        left_key_cols: &[usize],
        right_key_cols: &[usize],
        on_cols_ts: &[usize],
        side: Side,
    ) -> HashMap<(Vec<DfValue>, Vec<DfValue>), Vec<&'a Record>> {
        let mut grouped_records: HashMap<(Vec<DfValue>, Vec<DfValue>), Vec<&'a Record>> =
            HashMap::new();

        for rec in rs {
            // Extract replay key columns
            let replay_key_values: Vec<DfValue> = if side == Side::Left {
                left_key_cols.iter().map(|i| rec[*i].clone()).collect()
            } else {
                right_key_cols.iter().map(|i| rec[*i].clone()).collect()
            };

            // Extract join key columns
            let join_key_values: Vec<DfValue> =
                on_cols_ts.iter().map(|i| rec[*i].clone()).collect();

            grouped_records
                .entry((replay_key_values, join_key_values))
                .or_default()
                .push(rec);
        }
        grouped_records
    }

    #[allow(clippy::too_many_arguments)]
    fn lookup_other_side_records(
        &self,
        missing_key: &ColumnMiss,
        os_key_buffer: &mut Vec<DfValue>,
        lookups: &mut Vec<Lookup>,
        os_node: LocalNodeIndex,
        os_key_cols: &[usize],
        nodes: &DomainNodes,
        state: &StateMap,
        on_cols_os: &[usize],
    ) -> ReadySetResult<Records> {
        match missing_key.missed_keys.first() {
            KeyComparison::Equal(_) => {
                // ICP: Since join keys are always equal, we can perform index condition pushdown and lookup on disk ON and predicate keys.
                os_key_buffer.extend(missing_key.missed_keys.iter().flat_map(|k| match k {
                    KeyComparison::Equal(values) => values.iter().cloned(),
                    KeyComparison::Range(_) => {
                        unreachable!("all missed keys should be equal")
                    }
                }));
                lookups.push(Lookup {
                    on: os_node,
                    cols: os_key_cols.to_vec(),
                    key: KeyComparison::from(Vec1::try_from(os_key_buffer.clone()).unwrap()),
                });
                self.lookup_key_from_cache(
                    os_key_buffer,
                    os_key_cols,
                    os_node,
                    nodes,
                    state,
                    LookupMode::Strict, // SJ will always be strict
                )
            }
            KeyComparison::Range(_) => {
                lookups.push(Lookup {
                    on: os_node,
                    cols: os_key_cols.to_vec(),
                    key: KeyComparison::from(Vec1::try_from(os_key_buffer.clone()).unwrap()),
                });
                let records = self.lookup_key_from_cache(
                    os_key_buffer,
                    on_cols_os,
                    os_node,
                    nodes,
                    state,
                    LookupMode::Strict, // SJ will always be strict
                )?;
                // Apply filter for range queries
                Ok(records
                    .iter()
                    .filter(|r| {
                        missing_key.missed_keys.iter().all(|k| {
                            let record_values: SmallVec<[DfValue; 4]> = missing_key
                                .column_indices
                                .iter()
                                .map(|i| r[*i].clone())
                                .collect();

                            match k {
                                KeyComparison::Equal(_) => {
                                    unreachable!("Equality not supported")
                                }
                                KeyComparison::Range(_) => k.contains(&record_values),
                            }
                        })
                    })
                    .cloned()
                    .collect::<Records>())
            }
        }
    }

    /// Lookup a key in the materialized state.
    fn lookup_key_from_cache(
        &self,
        os_key: &[DfValue],
        os_key_cols: &[usize],
        os_node: LocalNodeIndex,
        nodes: &DomainNodes,
        state: &StateMap,
        lookup_mode: LookupMode,
    ) -> ReadySetResult<Records> {
        let lookup_key = PointKey::from(os_key.to_vec());
        let lookup = self.lookup(os_node, os_key_cols, &lookup_key, nodes, state, lookup_mode)?;
        match lookup {
            IngredientLookupResult::Records(records) => {
                antithesis_sdk::assert_reachable!("straddled join looked up its right input");
                records
                    .map(|r| r.map(|row| Record::Positive(row.to_vec())))
                    .collect::<Result<Records, ReadySetError>>()
            }
            IngredientLookupResult::Miss => {
                // The join does this lookup only when `rhs_full_mat` is set, and the planner clears
                // the flag when the right input is an ingress, whose state can be partial. A miss
                // means that the flag is set on a join whose right input is partial.
                antithesis_sdk::assert_unreachable!(
                    "straddled join looked up a hole in its right input",
                    &serde_json::json!({ "node": os_node.id(), "columns": os_key_cols })
                );
                internal!("Straddled lookup missed on {os_node:?} over columns {os_key_cols:?}")
            }
        }
    }
    /// Returns true if the right side of the join is fully materialized.
    pub fn is_rhs_full_mat(&self) -> bool {
        self.rhs_full_mat
    }

    pub fn lhs(&self) -> IndexPair {
        self.left
    }

    pub fn rhs(&self) -> IndexPair {
        self.right
    }

    /// Clears the `rhs_full_mat` flag so that a miss on a straddled key upqueries both inputs.
    /// When the flag is set, the miss upqueries only the left input, and the join looks up the
    /// right input directly.
    ///
    /// The planner must call this before it traces replay paths through the join, because the call
    /// changes the right input columns that `column_source` reports for a straddled key. It must
    /// also call this before it sends the join to its domain, because the domain gets a copy.
    pub fn clear_rhs_full_mat(&mut self) {
        self.rhs_full_mat = false;
    }

    /// Returns the side of the join that is more efficient to trigger an upquery in case of a straddled join.
    /// At the moment, we always trigger the upquery from the left side.
    /// Once we have some planner logic, based on stats, we can adjust side to dynamically
    /// choose which side to query first.
    pub fn side_to_trigger_upquery(&self) -> Side {
        Side::Left
    }
}

impl Ingredient for Join {
    fn ancestors(&self) -> Vec<NodeIndex> {
        vec![self.left.as_global(), self.right.as_global()]
    }

    fn is_join(&self) -> bool {
        true
    }

    fn must_replay_among(&self) -> Option<HashSet<NodeIndex>> {
        Some(Some(self.left.as_global()).into_iter().collect())
    }

    fn post_deserialize(&mut self) {
        self.recompute_emit_metadata();
    }

    impl_replace_sibling!(left, right);

    fn on_commit(&mut self, _: NodeIndex, remap: &HashMap<NodeIndex, IndexPair>) {
        self.left.remap(remap);
        self.right.remap(remap);
    }

    #[allow(clippy::cognitive_complexity)]
    fn on_input(
        &mut self,
        from: LocalNodeIndex,
        rs: Records,
        replay: &ReplayContext<'_>,
        nodes: &DomainNodes,
        state: &StateMap,
        _auxiliary_node_states: &mut AuxiliaryNodeStateMap,
    ) -> ReadySetResult<ProcessingResult> {
        let join_execution_mode = self.execution_type_for_replay(replay, from);
        debug!(
            "on_input join_execution_mode: {:?} for from: {:?} for replay: {:?}, records: {:?}, rhs_full_mat: {:?}",
            join_execution_mode,
            from,
            replay,
            rs.len(),
            self.rhs_full_mat
        );
        match join_execution_mode {
            JoinExecutionMode::RegularLookup => {
                self.execute_regular_lookup(replay, from, rs, nodes, state)
            }
            JoinExecutionMode::StraddledHashJoin => {
                self.execute_straddled_hash_join(replay, from, rs, nodes, state)
            }
            JoinExecutionMode::StraddledRegularLookup => {
                self.execute_straddled_regular_lookup(replay, from, rs, nodes, state)
            }
        }
    }

    fn suggest_indexes(&self, _this: NodeIndex) -> HashMap<NodeIndex, LookupIndex> {
        // Replays might have happened through our parents into keys *other* than the join key, and
        // we need to find those rows when looking up values to perform the join as part of forward
        // processing of normal writes - so we use a weak index here to avoid dropping writes in
        // that case.
        HashMap::from([
            (
                self.left.as_global(),
                LookupIndex::Weak(Index::hash_map(self.on_left())),
            ),
            (
                self.right.as_global(),
                LookupIndex::Weak(Index::hash_map(self.on_right())),
            ),
        ])
    }

    fn description(&self) -> String {
        let emit = self
            .emit
            .iter()
            .map(|&(side, col)| {
                let src = match side {
                    Side::Left => self.left,
                    Side::Right => self.right,
                };
                format!("{}:{}", src.as_global().index(), col)
            })
            .collect::<Vec<_>>()
            .join(", ");

        let op = match self.kind {
            JoinType::Left => "⋉",
            JoinType::Inner => "⋈",
        };

        format!(
            "[{}] {}:({}) {} {}:({})",
            emit,
            self.left.as_global().index(),
            self.on_left().into_iter().map(|i| i.to_string()).join(", "),
            op,
            self.right.as_global().index(),
            self.on_right()
                .into_iter()
                .map(|i| i.to_string())
                .join(", ")
        )
    }

    /// Called for joins that are partial on columns that are sourced from both parents
    ///
    /// We receive an upquery with a set of (potentially multiple) keys, and need to split each of
    /// those into one upquery to each parent with the same total number of keys each.
    fn handle_upquery(&mut self, miss: ColumnMiss) -> ReadySetResult<Vec<ColumnMiss>> {
        // reminder: this function *only* gets called for column indices that are sourced from
        // both parents

        // First, which sides does each column go to?
        let mut left_cols = vec![];
        let mut right_cols = vec![];
        let mut col_sides = vec![];
        for &col in miss.column_indices.iter() {
            // A join column's value goes to both parents, so each replay holds only rows at that
            // value, unless the right input is fully materialized: the join then looks the right
            // input up on its join columns.
            let (left_idx, right_idx) = self.resolve_col(col);
            let right_idx = right_idx.filter(|_| left_idx.is_none() || !self.rhs_full_mat);
            if left_idx.is_none() && right_idx.is_none() {
                internal!("could not resolve col {} in join upquery", col);
            }
            left_cols.extend(left_idx);
            right_cols.extend(right_idx);
            col_sides.push((left_idx.is_some(), right_idx.is_some()));
        }
        // Puts each value of a key into the key of each side its column goes to.
        let split = |values: Vec1<DfValue>, left: &mut Vec<DfValue>, right: &mut Vec<DfValue>| {
            for (value, &(to_left, to_right)) in values.into_iter().zip(&col_sides) {
                match (to_left, to_right) {
                    (true, true) => {
                        left.push(value.clone());
                        right.push(value);
                    }
                    (true, false) => left.push(value),
                    (false, _) => right.push(value),
                }
            }
        };

        // Now, split each of the keys into an upquery to each of the left and the right
        let mut left_keys = Vec::with_capacity(miss.missed_keys.len());
        let mut right_keys = Vec::with_capacity(miss.missed_keys.len());
        for key in miss.missed_keys {
            let (left_key, right_key) = match key {
                KeyComparison::Equal(key) => {
                    let mut left_key = Vec::with_capacity(left_cols.len());
                    let mut right_key = Vec::with_capacity(right_cols.len());
                    split(key, &mut left_key, &mut right_key);

                    // If either of these is empty, that means the columns weren't actually
                    // straddling both parents - which is an invariant of this function!
                    (
                        left_key.try_into().map_err(|_| {
                            internal_err!("Join handle_upquery passed a non-straddled join key")
                        })?,
                        right_key.try_into().map_err(|_| {
                            internal_err!("Join handle_upquery passed a non-straddled join key")
                        })?,
                    )
                }
                KeyComparison::Range((lower, upper)) => {
                    let mut left_lower =
                        lower.as_ref().map(|_| Vec::with_capacity(left_cols.len()));
                    let mut right_lower =
                        lower.as_ref().map(|_| Vec::with_capacity(right_cols.len()));
                    let mut left_upper =
                        upper.as_ref().map(|_| Vec::with_capacity(left_cols.len()));
                    let mut right_upper =
                        upper.as_ref().map(|_| Vec::with_capacity(right_cols.len()));

                    if let Some(lower_endpoint) = into_bound_endpoint(lower.into()) {
                        split(
                            lower_endpoint,
                            left_lower.inner_mut(),
                            right_lower.inner_mut(),
                        );
                    }

                    if let Some(upper_endpoint) = into_bound_endpoint(upper.into()) {
                        split(
                            upper_endpoint,
                            left_upper.inner_mut(),
                            right_upper.inner_mut(),
                        );
                    }

                    #[allow(clippy::unwrap_used)]
                    // If any of these is empty, that means the columns weren't actually straddling
                    // both parents - which is an invariant of this function!
                    (
                        KeyComparison::Range((
                            left_lower.map(|k| k.try_into().unwrap()),
                            left_upper.map(|k| k.try_into().unwrap()),
                        )),
                        KeyComparison::Range((
                            right_lower.map(|k| k.try_into().unwrap()),
                            right_upper.map(|k| k.try_into().unwrap()),
                        )),
                    )
                }
            };

            left_keys.push(left_key);
            right_keys.push(right_key);
        }

        Ok(vec![
            ColumnMiss {
                node: *self.left,
                column_indices: left_cols.into(),
                missed_keys: Vec1::try_from(left_keys).unwrap(),
            },
            ColumnMiss {
                node: *self.right,
                column_indices: right_cols.into(),
                missed_keys: Vec1::try_from(right_keys).unwrap(),
            },
        ])
    }

    /// Based on a list of input column indices, get a list of column outputs required to fulfill the join
    ///
    /// # Arguments
    ///
    /// * `cols` - A list of column indices to get the column source for. Based on the join PREDICATES
    ///
    /// # Returns
    ///
    /// A `ColumnSource` object that represents the column source for the given column indices
    /// In case of a straddled join, we return the mapping from cols (input) tracing if they came
    /// from left or right, and also the ON columns so we can do a single lookup with PREDICATE + ON columns
    fn column_source(&self, cols: &[usize]) -> ColumnSource {
        // NOTE: This function relies pretty heavily on the fact that upqueries for NULLs are not
        // possible. If they were possible, you could return incorrect results, because
        //   SELECT * FROM a LEFT JOIN b where b.col IS NULL;
        // means "get me all rows in a not in b" (i.e. a \ b), not "get me rows in b where col
        // is NULL" (which is what this function would do).

        // column indices in the left parent
        let mut left_cols = vec![];
        // column indices in the right parent
        let mut right_cols = vec![];
        for (left_idx, right_idx) in cols.iter().map(|&col| self.resolve_col(col)) {
            left_cols.push(left_idx);
            right_cols.push(right_idx);
        }
        if left_cols.iter().all(|x| x.is_some()) {
            // the left parent has all the columns in `cols`
            // we can just 1:1 index the left parent and do the joining bits on replay
            ColumnSource::exact_copy(
                self.left.as_global(),
                left_cols.into_iter().flatten().collect::<Vec<_>>(),
            )
        } else if right_cols.iter().all(|x| x.is_some()) {
            // same for right parent
            ColumnSource::exact_copy(
                self.right.as_global(),
                right_cols.into_iter().flatten().collect::<Vec<_>>(),
            )
        } else if self.is_rhs_full_mat() {
            let right_cols = right_cols
                .into_iter()
                .enumerate()
                // don't include columns in the right that also come from the left
                .filter_map(|(idx, col)| col.filter(|_| left_cols[idx].is_none()))
                .collect::<Vec<_>>();
            let left_cols = left_cols.into_iter().flatten().collect::<Vec<_>>();
            let mut join_right_cols = self.on.iter().map(|(_l, r)| *r).collect::<Vec<_>>();
            join_right_cols.extend(right_cols.iter().copied());
            ColumnSource::GeneratedFromColumns(vec1![
                ColumnRef {
                    node: self.left.as_global(),
                    columns: left_cols
                },
                ColumnRef {
                    node: self.right.as_global(),
                    columns: join_right_cols
                }
            ])
        } else {
            // A join column goes to both parents.
            ColumnSource::GeneratedFromColumns(vec1![
                ColumnRef {
                    node: self.left.as_global(),
                    columns: left_cols.into_iter().flatten().collect()
                },
                ColumnRef {
                    node: self.right.as_global(),
                    columns: right_cols.into_iter().flatten().collect()
                },
            ])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops;

    fn setup() -> (ops::test::MockGraph, IndexPair, IndexPair) {
        setup_join(JoinType::Left, true)
    }

    /// `left(l0, l1)` joined with `right(r0, r1)` on `l0 = r0`, emitting `(l0, l1, r1)`.
    fn setup_join(
        kind: JoinType,
        rhs_full_mat: bool,
    ) -> (ops::test::MockGraph, IndexPair, IndexPair) {
        let mut g = ops::test::MockGraph::new();
        let l = g.add_base("left", &["l0", "l1"]);
        let r = g.add_base("right", &["r0", "r1"]);

        let j = Join::new(
            l.as_global(),
            r.as_global(),
            kind,
            vec![(0, 0)],
            vec![(Side::Left, 0), (Side::Left, 1), (Side::Right, 1)],
            rhs_full_mat,
            None,
        );

        g.set_op("join", &["j0", "j1", "j2"], j, false);
        (g, l, r)
    }

    mod straddled {
        use std::sync::Arc;

        use super::*;

        fn key(values: &[i32]) -> KeyComparison {
            let values = values.iter().map(|&v| DfValue::from(v)).collect::<Vec<_>>();
            KeyComparison::Equal(Vec1::try_from(values).unwrap())
        }

        /// An index on `(l1, r1, l0)` straddles an inner join on `l0 = r0` whose right input is
        /// partial. A miss on it carries its `l0` to both inputs, so each replay holds only the
        /// rows at that value.
        #[test]
        fn column_source_gives_join_columns_to_both_sides() {
            let (g, l, r) = setup_join(JoinType::Inner, false);
            let ColumnSource::GeneratedFromColumns(refs) = g.node().column_source(&[1, 2, 0])
            else {
                panic!("a straddled index has generated columns");
            };
            let refs = refs
                .iter()
                .map(|c| (c.node, c.columns.to_vec()))
                .collect::<Vec<_>>();
            assert_eq!(
                refs,
                [(l.as_global(), vec![1, 0]), (r.as_global(), vec![1, 0])]
            );

            let node = g.node().local_addr();
            let misses = g
                .node_mut()
                .handle_upquery(ColumnMiss {
                    node,
                    column_indices: Arc::from([1, 2, 0]),
                    missed_keys: vec1![key(&[1, 10, 5])],
                })
                .unwrap();
            let misses = misses
                .iter()
                .map(|m| (m.node, m.column_indices.to_vec(), m.missed_keys.to_vec()))
                .collect::<Vec<_>>();
            assert_eq!(
                misses,
                [
                    (*l, vec![1, 0], vec![key(&[1, 5])]),
                    (*r, vec![1, 0], vec![key(&[10, 5])])
                ]
            );
        }
    }

    mod straddled_lookup {
        use dataflow_state::MaterializedNodeState;
        use readyset_client::ReplayKeys;

        use super::*;
        use crate::ops::NodeOperator;

        /// The inner join of [`setup_join`] with both inputs partial on their column 1, so a key on
        /// `[1, 2]` straddles them.
        fn setup() -> (ops::test::MockGraph, IndexPair, IndexPair) {
            let (mut g, l, r) = setup_join(JoinType::Inner, false);
            for (input, tag) in [(l, Tag::new(1)), (r, Tag::new(2))] {
                let mut state = MemoryState::default();
                state.add_index(Index::hash_map(vec![1]), Some(vec![tag]));
                g.states
                    .insert(*input, MaterializedNodeState::Memory(state));
            }
            (g, l, r)
        }

        fn fill(g: &mut ops::test::MockGraph, input: IndexPair, tag: Tag, rows: &[[i32; 2]]) {
            let state = g.states.get_mut(*input).unwrap();
            for row in rows {
                state.mark_filled(vec1![row[1].into()].into(), tag);
            }
            for row in rows {
                g.seed(input, row.iter().map(|&v| v.into()).collect());
            }
        }

        /// Sends the left half holding `rows`, filling the keys `fills`, and returns the rows and
        /// the fills left unpaired.
        fn left_half(
            g: &mut ops::test::MockGraph,
            l: IndexPair,
            rows: &[[i32; 2]],
            fills: Vec<KeyComparison>,
        ) -> (Records, Vec<KeyComparison>) {
            fn join(g: &ops::test::MockGraph, f: impl FnOnce(&mut Join)) {
                match g.node_mut().as_mut_internal() {
                    Some(NodeOperator::Join(j)) => f(j),
                    _ => panic!("the node under test is not a join"),
                }
            }
            join(g, |j| j.set_straddled_fills(fills));
            let keys: ReplayKeys = rows.iter().map(|r| vec1![r[1].into()].into()).collect();
            let replay = ReplayContext::Partial {
                key_cols: &[1, 2],
                keys: &keys,
                tag: Tag::new(1),
            };
            let rows = rows
                .iter()
                .map(|r| r.iter().map(|&v| v.into()).collect())
                .collect::<Vec<Vec<DfValue>>>();
            let RawProcessingResult::Regular(res) = g.input_raw(l, rows, replay, false) else {
                panic!("join returned a non-regular result");
            };
            let mut unpaired = vec![];
            join(g, |j| unpaired = j.take_straddled_unpaired());
            (res.results, unpaired)
        }

        /// A half joins the other halves of all the keys it fills at once, so it emits only the
        /// rows of each key: not those of one key's half with another key's other half.
        #[test]
        fn halves_join_only_their_own_keys() {
            let (mut g, l, r) = setup();
            fill(&mut g, r, Tag::new(2), &[[10, 7], [10, 8]]);
            let key = |l1: i32, r1: i32| KeyComparison::from(vec1![l1.into(), r1.into()]);
            let fills = vec![key(1, 7), key(2, 8)];
            let (rows, unpaired) = left_half(&mut g, l, &[[10, 1], [10, 2]], fills);
            let rows = rows.into_iter().sorted().collect::<Records>();
            assert_eq!(
                rows,
                vec![
                    vec![10.into(), 1.into(), 7.into()],
                    vec![10.into(), 2.into(), 8.into()],
                ]
                .into()
            );
            assert!(unpaired.is_empty());
        }

        /// A write that reaches the right input after its half was replayed there, and before the
        /// left half arrives, is joined with the left half.
        #[test]
        fn write_between_the_halves_is_joined() {
            let (mut g, l, r) = setup();
            fill(&mut g, r, Tag::new(2), &[[10, 7]]);
            g.seed(r, vec![20.into(), 7.into()]);
            let key = KeyComparison::from(vec1![1.into(), 7.into()]);
            let (rows, unpaired) = left_half(&mut g, l, &[[10, 1], [20, 1]], vec![key]);
            let rows = rows.into_iter().sorted().collect::<Records>();
            assert_eq!(
                rows,
                vec![
                    vec![10.into(), 1.into(), 7.into()],
                    vec![20.into(), 1.into(), 7.into()],
                ]
                .into()
            );
            assert!(unpaired.is_empty());
        }

        /// A key whose other half is a hole in its input emits nothing and is unpaired.
        #[test]
        fn half_whose_other_half_was_evicted_is_unpaired() {
            let (mut g, l, r) = setup();
            fill(&mut g, r, Tag::new(2), &[[10, 8]]);
            let key = KeyComparison::from(vec1![1.into(), 7.into()]);
            let (rows, unpaired) = left_half(&mut g, l, &[[10, 1], [20, 1]], vec![key.clone()]);
            assert!(rows.is_empty(), "an unpaired key emits {rows:?}");
            assert_eq!(unpaired, vec![key]);
        }
    }

    #[test]
    fn it_describes() {
        let (j, l, r) = setup();
        assert_eq!(
            j.node().description(),
            format!("[{l}:0, {l}:1, {r}:1] {l}:(0) ⋉ {r}:(0)")
        );
    }

    #[test]
    fn it_works() {
        let (mut j, l, r) = setup();
        let l_a1 = vec![1.into(), "a".into()];
        let l_b2 = vec![2.into(), "b".into()];
        let l_c3 = vec![3.into(), "c".into()];

        let r_x1 = vec![1.into(), "x".into()];
        let r_y1 = vec![1.into(), "y".into()];
        let r_z2 = vec![2.into(), "z".into()];
        let r_w3 = vec![3.into(), "w".into()];
        let r_v4 = vec![4.into(), "w".into()];

        let r_nop: Vec<Record> = vec![
            (vec![3.into(), "w".into()], false).into(),
            (vec![3.into(), "w".into()], true).into(),
        ];

        j.seed(r, r_x1.clone());
        j.seed(r, r_y1.clone());
        j.seed(r, r_z2.clone());

        j.one_row(r, r_x1, false);
        j.one_row(r, r_y1, false);
        j.one_row(r, r_z2, false);

        // forward c3 from left; should produce [c3 + None] since no records in right are 3
        let null = vec![(vec![3.into(), "c".into(), DfValue::None], true)].into();
        j.seed(l, l_c3.clone());
        let rs = j.one_row(l, l_c3.clone(), false);
        assert_eq!(rs, null);

        // doing it again should produce the same result
        j.seed(l, l_c3.clone());
        let rs = j.one_row(l, l_c3, false);
        assert_eq!(rs, null);

        // record from the right should revoke the nulls and replace them with full rows
        j.seed(r, r_w3.clone());
        let rs = j.one_row(r, r_w3.clone(), false);
        assert_eq!(
            rs,
            vec![
                (vec![3.into(), "c".into(), "w".into()], true),
                (vec![3.into(), "c".into(), "w".into()], true),
                (vec![3.into(), "c".into(), DfValue::None], false),
                (vec![3.into(), "c".into(), DfValue::None], false),
            ]
            .into()
        );

        // Negative followed by positive should not trigger nulls.
        // TODO: it shouldn't trigger any updates at all...
        let rs = j.one(r, r_nop, false);
        assert_eq!(
            rs,
            vec![
                (vec![3.into(), "c".into(), "w".into()], false),
                (vec![3.into(), "c".into(), "w".into()], false),
                (vec![3.into(), "c".into(), "w".into()], true),
                (vec![3.into(), "c".into(), "w".into()], true),
            ]
            .into()
        );

        // forward from left with single matching record on right
        j.seed(l, l_b2.clone());
        let rs = j.one_row(l, l_b2, false);
        assert_eq!(
            rs,
            vec![(vec![2.into(), "b".into(), "z".into()], true)].into()
        );

        // forward from left with two matching records on right
        j.seed(l, l_a1.clone());
        let rs = j.one_row(l, l_a1, false);
        assert_eq!(rs.len(), 2);
        assert!(rs.has_positive(&[1.into(), "a".into(), "x".into()][..]));
        assert!(rs.has_positive(&[1.into(), "a".into(), "y".into()][..]));

        // forward from right with two matching records on left (and one more on right)
        j.seed(r, r_w3.clone());
        let rs = j.one_row(r, r_w3, false);
        assert_eq!(
            rs,
            vec![
                (vec![3.into(), "c".into(), "w".into()], true),
                (vec![3.into(), "c".into(), "w".into()], true),
            ]
            .into()
        );

        // unmatched forward from right should have no effect
        j.seed(r, r_v4.clone());
        let rs = j.one_row(r, r_v4, false);
        assert_eq!(rs.len(), 0);
    }

    #[test]
    fn nulls_from_left() {
        let (mut j, l, r) = setup();

        let r_1x = vec![1.into(), "x".into()];
        j.seed(r, r_1x.clone());
        j.one_row(r, r_1x, false);

        let r_nullx = vec![DfValue::None, "y".into()];
        j.seed(r, r_nullx.clone());
        j.one_row(r, r_nullx, false);

        let l_nulla = vec![DfValue::None, "a".into()];

        j.seed(l, l_nulla.clone());
        let rs = j.one_row(l, l_nulla, false);
        assert_eq!(
            rs,
            vec![(vec![DfValue::None, "a".into(), DfValue::None], true)].into()
        );
    }

    #[test]
    fn nulls_from_right() {
        let (mut j, l, r) = setup();

        let l_nulla = vec![DfValue::None, "a".into()];
        j.seed(l, l_nulla.clone());
        j.one_row(l, l_nulla, false);

        let r_nullx = vec![DfValue::None, "y".into()];
        j.seed(r, r_nullx.clone());
        let rs = j.one_row(r, r_nullx, false);
        assert_eq!(rs, Records::default());
    }

    /// The net change a batch of deltas makes to each row's multiplicity.
    fn net_deltas(rs: Records) -> HashMap<Vec<DfValue>, isize> {
        let mut net = HashMap::new();
        for r in rs {
            let (row, positive) = r.extract();
            *net.entry(row).or_default() += if positive { 1 } else { -1 };
        }
        net.retain(|_, n| *n != 0);
        net
    }

    // In each test below, one right-side batch carries key 1's records on either side of a key 2
    // record, and the right parent's state has absorbed the whole batch before the join sees it.

    #[test]
    fn left_join_interleaved_right_inserts_retract_null_once() {
        let (mut j, l, r) = setup();
        j.seed(l, vec![1.into(), "a".into()]);

        let batch: Vec<Vec<DfValue>> = vec![
            vec![1.into(), "x".into()],
            vec![2.into(), "z".into()],
            vec![1.into(), "y".into()],
        ];
        for row in &batch {
            j.seed(r, row.clone());
        }
        let rs = j.one(r, batch, false);

        assert_eq!(
            net_deltas(rs),
            HashMap::from([
                (vec![1.into(), "a".into(), "x".into()], 1),
                (vec![1.into(), "a".into(), "y".into()], 1),
                (vec![1.into(), "a".into(), DfValue::None], -1),
            ])
        );
    }

    #[test]
    fn left_join_interleaved_right_deletes_emit_null_once() {
        let (mut j, l, r) = setup();
        j.seed(l, vec![1.into(), "a".into()]);

        let rs = j.one(
            r,
            vec![
                (vec![1.into(), "x".into()], false),
                (vec![2.into(), "z".into()], false),
                (vec![1.into(), "y".into()], false),
            ],
            false,
        );

        assert_eq!(
            net_deltas(rs),
            HashMap::from([
                (vec![1.into(), "a".into(), "x".into()], -1),
                (vec![1.into(), "a".into(), "y".into()], -1),
                (vec![1.into(), "a".into(), DfValue::None], 1),
            ])
        );
    }

    #[test]
    fn left_join_interleaved_right_insert_and_delete_keep_null() {
        let (mut j, l, r) = setup();
        j.seed(l, vec![1.into(), "a".into()]);
        j.seed(r, vec![2.into(), "z".into()]);

        // Key 1 gains its only match and loses it again within the batch.
        let rs = j.one(
            r,
            vec![
                (vec![1.into(), "x".into()], true),
                (vec![2.into(), "z".into()], true),
                (vec![1.into(), "x".into()], false),
            ],
            false,
        );

        assert_eq!(net_deltas(rs), HashMap::new());
    }

    #[test]
    fn it_suggests_indices() {
        let me = 2.into();
        let (g, l, r) = setup();
        let expected = HashMap::from([
            (l.as_global(), LookupIndex::Weak(Index::hash_map(vec![0]))), // join column for left
            (r.as_global(), LookupIndex::Weak(Index::hash_map(vec![0]))), // join column for right
        ]);
        assert_eq!(g.node().suggest_indexes(me), expected);
    }

    #[test]
    fn parent_join_columns() {
        let (g, l, _) = setup();
        let res = g.node().parent_columns(0);
        assert_eq!(res, vec![(l.as_global(), Some(0))]);
    }

    mod handle_upquery {
        use std::sync::Arc;

        use readyset_data::{Bound, IntoBoundedRange};

        use super::*;

        #[test]
        fn compound_key() {
            let (j, l, r) = setup();
            let node = j.node().local_addr();
            let res = j
                .node_mut()
                .handle_upquery(ColumnMiss {
                    node,
                    column_indices: Arc::from([0, 1, 2]),
                    missed_keys: vec1![
                        vec1![DfValue::from(1), DfValue::from(2), DfValue::from(3)].into()
                    ],
                })
                .unwrap();

            let left_miss = res.iter().find(|miss| miss.node == *l).unwrap();
            let right_miss = res.iter().find(|miss| miss.node == *r).unwrap();

            assert_eq!(*left_miss.column_indices, [0, 1]);
            assert_eq!(*right_miss.column_indices, [1]);

            assert_eq!(
                left_miss.missed_keys,
                vec1![vec1![DfValue::from(1), DfValue::from(2)].into()]
            );
            assert_eq!(
                right_miss.missed_keys,
                vec1![vec1![DfValue::from(3)].into()]
            );
        }

        #[test]
        fn multiple_compound_keys() {
            let (j, l, r) = setup();
            let node = j.node().local_addr();
            let res = j
                .node_mut()
                .handle_upquery(ColumnMiss {
                    node,
                    column_indices: Arc::from([0, 1, 2]),
                    missed_keys: vec1![
                        vec1![DfValue::from(1), DfValue::from(2), DfValue::from(3)].into(),
                        vec1![DfValue::from(4), DfValue::from(5), DfValue::from(6)].into()
                    ],
                })
                .unwrap();

            let left_miss = res.iter().find(|miss| miss.node == *l).unwrap();
            let right_miss = res.iter().find(|miss| miss.node == *r).unwrap();

            assert_eq!(*left_miss.column_indices, [0, 1]);
            assert_eq!(*right_miss.column_indices, [1]);

            assert_eq!(
                left_miss.missed_keys,
                vec1![
                    vec1![DfValue::from(1), DfValue::from(2)].into(),
                    vec1![DfValue::from(4), DfValue::from(5)].into()
                ]
            );
            assert_eq!(
                right_miss.missed_keys,
                vec1![
                    vec1![DfValue::from(3)].into(),
                    vec1![DfValue::from(6)].into()
                ]
            );
        }

        #[test]
        fn range_key_double_ended() {
            let (j, l, r) = setup();
            let node = j.node().local_addr();
            let res = j
                .node_mut()
                .handle_upquery(ColumnMiss {
                    node,
                    column_indices: Arc::from([0, 1, 2]),
                    missed_keys: vec1![KeyComparison::Range((
                        Bound::Included(vec1![
                            DfValue::from(1),
                            DfValue::from(2),
                            DfValue::from(3)
                        ]),
                        Bound::Excluded(vec1![
                            DfValue::from(4),
                            DfValue::from(5),
                            DfValue::from(6)
                        ])
                    ))],
                })
                .unwrap();

            let left_miss = res.iter().find(|miss| miss.node == *l).unwrap();
            let right_miss = res.iter().find(|miss| miss.node == *r).unwrap();

            assert_eq!(*left_miss.column_indices, [0, 1]);
            assert_eq!(*right_miss.column_indices, [1]);

            assert_eq!(
                left_miss.missed_keys,
                vec1![KeyComparison::Range((
                    Bound::Included(vec1![DfValue::from(1), DfValue::from(2)]),
                    Bound::Excluded(vec1![DfValue::from(4), DfValue::from(5)])
                ))]
            );
            assert_eq!(
                right_miss.missed_keys,
                vec1![KeyComparison::Range((
                    Bound::Included(vec1![DfValue::from(3)]),
                    Bound::Excluded(vec1![DfValue::from(6)])
                ))]
            );
        }

        #[test]
        fn range_key_one_side_unbounded() {
            let (j, l, r) = setup();
            let node = j.node().local_addr();
            let res = j
                .node_mut()
                .handle_upquery(ColumnMiss {
                    node,
                    column_indices: Arc::from([0, 1, 2]),
                    missed_keys: vec1![KeyComparison::Range(
                        vec1![DfValue::from(1), DfValue::from(2), DfValue::from(3)]
                            .range_from_inclusive()
                    )],
                })
                .unwrap();

            let left_miss = res.iter().find(|miss| miss.node == *l).unwrap();
            let right_miss = res.iter().find(|miss| miss.node == *r).unwrap();

            assert_eq!(*left_miss.column_indices, [0, 1]);
            assert_eq!(*right_miss.column_indices, [1]);

            assert_eq!(
                left_miss.missed_keys,
                vec1![KeyComparison::Range(
                    vec1![DfValue::from(1), DfValue::from(2)].range_from_inclusive()
                )]
            );
            assert_eq!(
                right_miss.missed_keys,
                vec1![KeyComparison::Range(
                    vec1![DfValue::from(3)].range_from_inclusive()
                )]
            );
        }
    }

    /// REA-6339: When a LEFT JOIN replay is keyed on a non-join-key column
    /// (e.g. column 2 = Right.r1) and the right-side join-key lookup misses
    /// (because the partial index on the join key has a hole for that value),
    /// the record must NOT be dropped. The old code treated this as Case 1
    /// (replay-key == join-key) and issued `continue`, discarding the row.
    #[test]
    fn left_join_replay_non_join_key_miss_proceeds() {
        use readyset_client::ReplayKeys;

        use dataflow_state::MaterializedNodeState;
        use readyset_client::KeyComparison;

        // Standard left-join setup:
        //   left  [l0, l1]       right [r0, r1]
        //   join on (l0 = r0)
        //   emit  [L0, L1, R1]  →  output columns j0, j1, j2
        let (mut g, l, r) = setup();

        // ---- make right's join-key index PARTIAL ----
        // Replace right's state so that column-0 (the join key) is a partial
        // index with tag 0. Keys that haven't been explicitly filled are holes.
        let tag = Tag::new(0);
        let mut partial_state = MemoryState::default();
        partial_state.add_index(Index::hash_map(vec![0]), Some(vec![tag]));
        // Also need the weak index that suggest_indexes added, so the
        // non-replay weak-lookup path still works.
        partial_state.add_weak_index(Index::hash_map(vec![0]));
        g.states
            .insert(*r, MaterializedNodeState::Memory(partial_state));

        // ---- seed left (non-partial) with a row whose join key = 5 ----
        g.seed(l, vec![5.into(), "left_val".into()]);

        // ---- build the partial replay context ----
        // Replay key is emitted column 2, which maps to Right.r1.
        // trace_replay_column_source will return [1] (right col 1),
        // which differs from on_cols_ts = [0] (right col 0).
        let replay_key: KeyComparison = vec1!["rval".into()].into();
        let replay_keys: ReplayKeys = [replay_key].into_iter().collect();
        let replay_ctx = ReplayContext::Partial {
            key_cols: &[2], // emitted column 2 = Right.r1
            keys: &replay_keys,
            tag,
        };

        // ---- send a right-side record during the replay ----
        // join-key = 5, r1 = "rval". The partial index on right col 0
        // does NOT have key=5 filled, so the self-lookup at line 482
        // returns Miss. With the fix (Case 2), we proceed anyway.
        let right_record: Record = vec![5.into(), "rval".into()].into();
        let res = g.input_raw(r, vec![right_record], replay_ctx, false);

        // The Join operator returns Regular (not ReplayPiece) — replay
        // buffering happens at a higher layer. Verify the rows are present.
        match res {
            RawProcessingResult::Regular(ref pr) => {
                assert!(
                    !pr.results.is_empty(),
                    "replay records should not be dropped when replay key != join key"
                );
                assert!(
                    pr.results
                        .has_positive(&[5.into(), "left_val".into(), "rval".into()][..]),
                    "expected joined row (5, left_val, rval), got: {:?}",
                    pr.results
                );
            }
            other => panic!("expected Regular processing result, got: {:?}", other),
        }
    }

    /// A right arrival that empties a key the partial right input holds filled swaps the left
    /// rows' match for their NULL extension.
    #[test]
    fn right_arrival_emptying_a_filled_partial_key_null_extends_left_rows() {
        use dataflow_state::MaterializedNodeState;
        use readyset_client::KeyComparison;

        let (mut g, l, r) = setup();
        let tag = Tag::new(0);
        let mut right = MemoryState::default();
        right.add_index(Index::hash_map(vec![0]), Some(vec![tag]));
        right.add_weak_index(Index::hash_map(vec![0]));
        right.mark_filled(KeyComparison::from(vec1![5.into()]), tag);
        g.states.insert(*r, MaterializedNodeState::Memory(right));
        g.seed(l, vec![5.into(), "left".into()]);

        // The right input applies the retraction of its only row under the key before the join
        // processes it.
        let row: Vec<DfValue> = vec![5.into(), "right".into()];
        g.seed(r, row.clone());
        g.states
            .get_mut(*r)
            .unwrap()
            .process_records(&mut vec![(row.clone(), false)].into(), None, None)
            .unwrap();

        let out = g.one_row(r, (row, false), false);
        assert!(
            out.has_negative(&[5.into(), "left".into(), "right".into()][..]),
            "the matched row is retracted: {out:?}"
        );
        assert!(
            out.has_positive(&[5.into(), "left".into(), DfValue::None][..]),
            "the left row is NULL-extended: {out:?}"
        );
    }

    mod compound_keys {
        use super::*;

        pub(super) fn setup() -> (ops::test::MockGraph, IndexPair, IndexPair) {
            let mut g = ops::test::MockGraph::new();
            let l = g.add_base("left", &["l0", "l1", "l2"]);
            let r = g.add_base("right", &["r0", "r1", "r2"]);

            let j = Join::new(
                l.as_global(),
                r.as_global(),
                JoinType::Left,
                vec![(0, 0), (1, 1)],
                vec![
                    (Side::Left, 0),
                    (Side::Left, 1),
                    (Side::Left, 2),
                    (Side::Right, 2),
                ],
                true,
                None,
            );

            g.set_op("join", &["j0", "j1", "j2", "j3"], j, false);
            (g, l, r)
        }

        #[test]
        fn left_join_null() {
            let (mut j, l, r) = setup();

            // forward row from left; should produce [row + None] since no records in right match
            j.seed(l, vec![3.into(), 4.into(), "c".into()]);
            let rs = j.one_row(l, vec![3.into(), 4.into(), "c".into()], false);
            assert_eq!(
                rs,
                vec![(vec![3.into(), 4.into(), "c".into(), DfValue::None], true)].into()
            );

            // Both of the keys have to match to give us a match
            j.seed(r, vec![3.into(), 3.into(), "w".into()]);
            assert!(
                j.one_row(r, vec![3.into(), 3.into(), "w".into()], false)
                    .is_empty()
            );

            // Once we get a match, we should revoke the nulls and replace it with a full row
            j.seed(r, vec![3.into(), 4.into(), "w".into()]);
            let rs = j.one_row(r, vec![3.into(), 4.into(), "w".into()], false);
            assert_eq!(
                rs,
                vec![
                    (vec![3.into(), 4.into(), "c".into(), "w".into()], true),
                    (vec![3.into(), 4.into(), "c".into(), DfValue::None], false)
                ]
                .into()
            );
        }

        #[test]
        fn lookup_matching() {
            let (mut j, l, r) = setup();

            j.seed(r, vec![1.into(), 2.into(), "x".into()]);
            j.seed(r, vec![2.into(), 2.into(), "y".into()]);
            j.seed(r, vec![2.into(), 2.into(), "z".into()]);

            j.one_row(r, vec![1.into(), 2.into(), "x".into()], false);
            j.one_row(r, vec![2.into(), 2.into(), "y".into()], false);
            j.one_row(r, vec![2.into(), 2.into(), "z".into()], false);

            // forward from left with single matching record on right
            j.seed(l, vec![1.into(), 2.into(), "a".into()]);
            let rs = j.one_row(l, vec![1.into(), 2.into(), "a".into()], false);
            assert_eq!(
                rs,
                vec![(vec![1.into(), 2.into(), "a".into(), "x".into()], true)].into()
            );

            // forward from left with two matching records on right
            j.seed(l, vec![2.into(), 2.into(), "b".into()]);
            let mut rs: Vec<_> = j
                .one_row(l, vec![2.into(), 2.into(), "b".into()], false)
                .into();
            rs.sort();
            assert_eq!(
                rs,
                vec![
                    vec![2.into(), 2.into(), "b".into(), "y".into()].into(),
                    vec![2.into(), 2.into(), "b".into(), "z".into()].into()
                ]
            );
        }
    }

    /// Compound-key variant of left_join_replay_non_join_key_miss_proceeds.
    /// Replay key columns ARE the join key but listed in reversed order
    /// (downstream index chose [j1, j0] instead of [j0, j1]).  The
    /// set-equality check must still recognise this as Case 1 (skip).
    /// A plain slice comparison would give a false negative, incorrectly
    /// taking Case 2 (proceed without count).
    #[test]
    fn compound_join_key_reversed_order_is_case1() {
        use readyset_client::ReplayKeys;

        use dataflow_state::MaterializedNodeState;
        use readyset_client::KeyComparison;

        // Compound left-join setup:
        //   left  [l0, l1, l2]     right [r0, r1, r2]
        //   join ON (l0=r0, l1=r1)
        //   emit  [L0, L1, L2, R2]  →  output columns j0, j1, j2, j3
        let (mut g, l, r) = compound_keys::setup();

        // Make right's compound join-key index PARTIAL.
        let tag = Tag::new(0);
        let mut partial_state = MemoryState::default();
        partial_state.add_index(Index::hash_map(vec![0, 1]), Some(vec![tag]));
        partial_state.add_weak_index(Index::hash_map(vec![0, 1]));
        g.states
            .insert(*r, MaterializedNodeState::Memory(partial_state));

        // Seed left with a matching row.
        g.seed(l, vec![5.into(), 6.into(), "left_val".into()]);

        // Replay key_cols = [1, 0] (emitted columns j1, j0) — these map to
        // the join key columns but in REVERSED order relative to self.on
        // which declares [(0,0),(1,1)].
        //
        // trace_replay_column_source resolves:
        //   emit[1] = (Left,1) → right col 1 (via on)
        //   emit[0] = (Left,0) → right col 0 (via on)
        // So rkc = [1, 0], while on_cols_ts = [0, 1].
        // These represent the same set of columns → Case 1 (skip).
        let replay_key: KeyComparison = vec1![6.into(), 5.into()].into();
        let replay_keys: ReplayKeys = [replay_key].into_iter().collect();
        let replay_ctx = ReplayContext::Partial {
            key_cols: &[1, 0], // reversed order
            keys: &replay_keys,
            tag,
        };

        // Send a right-side record whose compound join key (5,6) is a HOLE
        // in right's partial index.  Case 1 should `continue` (skip it).
        let right_record: Record = vec![5.into(), 6.into(), "rval".into()].into();
        let res = g.input_raw(r, vec![right_record], replay_ctx, false);

        match res {
            RawProcessingResult::Regular(ref pr) => {
                // Case 1 skips the record, so output must be empty.
                assert!(
                    pr.results.is_empty(),
                    "replay key == join key (reversed order) should be Case 1 (skip), \
                     but got results: {:?}",
                    pr.results
                );
            }
            other => panic!("expected Regular processing result, got: {:?}", other),
        }
    }

    /// Compound-key join where the replay is on a non-join-key column.
    /// Should take Case 2 (proceed without right-side count).
    #[test]
    fn compound_join_non_join_key_replay_proceeds() {
        use readyset_client::ReplayKeys;

        use dataflow_state::MaterializedNodeState;
        use readyset_client::KeyComparison;

        // Compound left-join setup:
        //   left  [l0, l1, l2]     right [r0, r1, r2]
        //   join ON (l0=r0, l1=r1)
        //   emit  [L0, L1, L2, R2]  →  output columns j0, j1, j2, j3
        let (mut g, l, r) = compound_keys::setup();

        // Make right's compound join-key index PARTIAL.
        let tag = Tag::new(0);
        let mut partial_state = MemoryState::default();
        partial_state.add_index(Index::hash_map(vec![0, 1]), Some(vec![tag]));
        partial_state.add_weak_index(Index::hash_map(vec![0, 1]));
        g.states
            .insert(*r, MaterializedNodeState::Memory(partial_state));

        // Seed left with a matching row.
        g.seed(l, vec![5.into(), 6.into(), "left_val".into()]);

        // Replay key_cols = [3] (emitted column j3 = Right.r2).
        // trace_replay_column_source resolves emit[3] = (Right,2) → right col 2.
        // rkc = [2], on_cols_ts = [0, 1] → different set → Case 2 (proceed).
        let replay_key: KeyComparison = vec1!["rval".into()].into();
        let replay_keys: ReplayKeys = [replay_key].into_iter().collect();
        let replay_ctx = ReplayContext::Partial {
            key_cols: &[3], // emitted column 3 = Right.r2 (non-join-key)
            keys: &replay_keys,
            tag,
        };

        // Send a right-side record.  Compound join key (5,6) is a HOLE in
        // right's partial index, but replay key != join key → Case 2,
        // proceed and produce the joined row.
        let right_record: Record = vec![5.into(), 6.into(), "rval".into()].into();
        let res = g.input_raw(r, vec![right_record], replay_ctx, false);

        match res {
            RawProcessingResult::Regular(ref pr) => {
                assert!(
                    !pr.results.is_empty(),
                    "non-join-key replay on compound join should proceed (Case 2)"
                );
                assert!(
                    pr.results
                        .has_positive(&[5.into(), 6.into(), "left_val".into(), "rval".into()][..]),
                    "expected joined row, got: {:?}",
                    pr.results
                );
            }
            other => panic!("expected Regular processing result, got: {:?}", other),
        }
    }

    mod left_filter {
        use dataflow_expression::{BinaryOperator, Expr};
        use readyset_data::DfType;

        use super::*;

        /// Build a filter expression: left_column[col_idx] = literal_val
        fn eq_filter(col_idx: usize, literal_val: DfValue) -> Expr {
            Expr::Op {
                op: BinaryOperator::Equal,
                left: Box::new(Expr::Column {
                    index: col_idx,
                    ty: DfType::Int,
                }),
                right: Box::new(Expr::Literal {
                    val: literal_val,
                    ty: DfType::Int,
                }),
                ty: DfType::Bool,
            }
        }

        /// Setup a LEFT JOIN with a left_filter that checks l0 == 1.
        /// Columns: left (l0, l1), right (r0, r1)
        /// Emit: [l0, l1, r1]
        /// Join ON: l0 = r0
        fn setup_with_filter() -> (ops::test::MockGraph, IndexPair, IndexPair) {
            let mut g = ops::test::MockGraph::new();
            let l = g.add_base("left", &["l0", "l1"]);
            let r = g.add_base("right", &["r0", "r1"]);

            // Filter: left column 0 must equal 1
            let filter = eq_filter(0, DfValue::from(1));

            let j = Join::new(
                l.as_global(),
                r.as_global(),
                JoinType::Left,
                vec![(0, 0)],
                vec![(Side::Left, 0), (Side::Left, 1), (Side::Right, 1)],
                true,
                Some(filter),
            );

            g.set_op("join", &["j0", "j1", "j2"], j, false);
            (g, l, r)
        }

        #[test]
        fn left_row_passes_filter_normal_join_match() {
            let (mut j, l, r) = setup_with_filter();

            // Seed right side with a matching row (r0=1)
            let r_row = vec![1.into(), "x".into()];
            j.seed(r, r_row.clone());
            j.one_row(r, r_row, false);

            // Insert left row with l0=1 (passes filter l0==1), should match right
            let l_row = vec![1.into(), "a".into()];
            j.seed(l, l_row.clone());
            let rs = j.one_row(l, l_row, false);

            assert_eq!(
                rs,
                vec![(vec![1.into(), "a".into(), "x".into()], true)].into()
            );
        }

        #[test]
        fn left_row_fails_filter_null_extended() {
            let (mut j, l, r) = setup_with_filter();

            // Seed right side with a matching row (r0=2)
            let r_row = vec![2.into(), "x".into()];
            j.seed(r, r_row.clone());
            j.one_row(r, r_row, false);

            // Insert left row with l0=2 (fails filter l0==1).
            // Even though right has a matching row for key 2, it should be NULL-extended.
            let l_row = vec![2.into(), "b".into()];
            j.seed(l, l_row.clone());
            let rs = j.one_row(l, l_row, false);

            assert_eq!(
                rs,
                vec![(vec![2.into(), "b".into(), DfValue::None], true)].into()
            );
        }

        #[test]
        fn right_insert_left_passes_filter_matched() {
            let (mut j, l, r) = setup_with_filter();

            // Seed left side with a row that passes filter (l0=1)
            let l_row = vec![1.into(), "a".into()];
            j.seed(l, l_row.clone());
            j.one_row(l, l_row, false);

            // Now insert a matching right row
            let r_row = vec![1.into(), "x".into()];
            j.seed(r, r_row.clone());
            let rs = j.one_row(r, r_row, false);

            // Should emit the matched row plus revoke the null-extended row
            assert_eq!(
                rs,
                vec![
                    (vec![1.into(), "a".into(), "x".into()], true),
                    (vec![1.into(), "a".into(), DfValue::None], false),
                ]
                .into()
            );
        }

        #[test]
        fn right_insert_left_fails_filter_no_change() {
            let (mut j, l, r) = setup_with_filter();

            // Seed left side with a row that fails filter (l0=2)
            let l_row = vec![2.into(), "b".into()];
            j.seed(l, l_row.clone());
            j.one_row(l, l_row, false);

            // Insert a matching right row for key 2
            let r_row = vec![2.into(), "y".into()];
            j.seed(r, r_row.clone());
            let rs = j.one_row(r, r_row, false);

            // Left row fails filter, so no matched rows should be emitted
            assert_eq!(rs.len(), 0);
        }

        #[test]
        fn right_delete_left_passes_filter() {
            let (mut j, l, r) = setup_with_filter();

            // Seed right side with two rows for key 1
            j.seed(r, vec![1.into(), "x".into()]);
            j.one_row(r, vec![1.into(), "x".into()], false);
            j.seed(r, vec![1.into(), "y".into()]);
            j.one_row(r, vec![1.into(), "y".into()], false);

            // Seed left side (passes filter, l0=1)
            j.seed(l, vec![1.into(), "a".into()]);
            j.one_row(l, vec![1.into(), "a".into()], false);

            // Delete one right row — left row passes filter so matched row is revoked
            let rs = j.one_row(r, (vec![1.into(), "x".into()], false), false);
            assert!(rs.has_negative(&[1.into(), "a".into(), "x".into()][..]));
        }

        #[test]
        fn right_delete_left_fails_filter() {
            let (mut j, l, r) = setup_with_filter();

            // Seed right side with two rows for key 2
            j.seed(r, vec![2.into(), "x".into()]);
            j.one_row(r, vec![2.into(), "x".into()], false);
            j.seed(r, vec![2.into(), "y".into()]);
            j.one_row(r, vec![2.into(), "y".into()], false);

            // Seed left side (fails filter, l0=2)
            j.seed(l, vec![2.into(), "b".into()]);
            j.one_row(l, vec![2.into(), "b".into()], false);

            // Delete one right row — left row fails filter so no matched row
            // existed; the delete should not produce any output for this left row
            let rs = j.one_row(r, (vec![2.into(), "x".into()], false), false);
            assert_eq!(rs.len(), 0);
        }
    }

    #[test]
    fn post_deserialize_restores_emit_move_safe() {
        let l = NodeIndex::new(0);
        let r = NodeIndex::new(1);
        // Emit has no duplicate columns per side, so `emit_move_safe` should be true.
        let j = Join::new(
            l,
            r,
            JoinType::Left,
            vec![(0, 0)],
            vec![(Side::Left, 0), (Side::Left, 1), (Side::Right, 1)],
            true,
            None,
        );
        assert!(j.emit_move_safe, "new() should set emit_move_safe");

        let bytes = bincode::serialize(&j).unwrap();
        let mut round_tripped: Join = bincode::deserialize(&bytes).unwrap();
        assert!(
            !round_tripped.emit_move_safe,
            "deserialize should leave emit_move_safe at its Default (false)"
        );

        round_tripped.post_deserialize();
        assert!(
            round_tripped.emit_move_safe,
            "post_deserialize should recompute emit_move_safe"
        );
    }

    #[test]
    fn add_missing_upquery_keeps_one_entry_per_distinct_miss() {
        let l = NodeIndex::new(0);
        let r = NodeIndex::new(1);
        let mut j = Join::new(
            l,
            r,
            JoinType::Inner,
            vec![(0, 0)],
            vec![(Side::Left, 0), (Side::Left, 1), (Side::Right, 1)],
            true,
            None,
        );

        let key = vec![KeyComparison::Equal(vec1![DfValue::from(1)])];
        let miss = |k: i32| ColumnMiss {
            node: LocalNodeIndex::make(0),
            column_indices: std::sync::Arc::from(vec![1]),
            missed_keys: vec1![KeyComparison::Equal(vec1![DfValue::from(k)])],
        };

        // A union above the join gives every branch its own replay path, and each one misses on
        // the same key; the other side of the join should only be looked up once.
        let columns = [0, 2];
        let waiting = (key.clone(), Side::Left, columns.to_vec());
        j.add_missing_upquery(key.clone(), Side::Left, &columns, miss(2));
        j.add_missing_upquery(key.clone(), Side::Left, &columns, miss(2));
        assert_eq!(j.missing_upqueries[&waiting].len(), 1);

        // A miss on a different key, as `IN (?, ?)` produces, still gets its own lookup.
        j.add_missing_upquery(key.clone(), Side::Left, &columns, miss(3));
        assert_eq!(j.missing_upqueries[&waiting].len(), 2);

        // A miss on another index of the join that awaits the same key waits apart.
        j.add_missing_upquery(key.clone(), Side::Left, &[0, 2, 2], miss(2));
        assert_eq!(j.missing_upqueries[&waiting].len(), 2);
        assert_eq!(
            j.missing_upqueries[&(key, Side::Left, vec![0, 2, 2])].len(),
            1
        );
    }

    #[test]
    fn post_deserialize_leaves_emit_move_safe_false_when_duplicates() {
        let l = NodeIndex::new(0);
        let r = NodeIndex::new(1);
        // Emit contains (Left, 0) twice, so `emit_move_safe` must stay false.
        let mut j = Join::new(
            l,
            r,
            JoinType::Left,
            vec![(0, 0)],
            vec![(Side::Left, 0), (Side::Left, 0), (Side::Right, 1)],
            true,
            None,
        );
        assert!(!j.emit_move_safe);
        j.post_deserialize();
        assert!(!j.emit_move_safe);
    }
}
