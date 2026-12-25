use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet, hash_map};
use std::convert::{TryFrom, TryInto};

use itertools::Itertools;
use readyset_client::{KeyComparison, ReplayKeys};
use readyset_data::{Bound, hash_row, rows_identical};
use readyset_errors::{ReadySetResult, invariant};
use readyset_util::Indices;
use readyset_util::intervals::{cmp_endbound, cmp_startbound};
use readyset_util::ranges::RangeBounds;
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use test_strategy::Arbitrary;
use tracing::{debug, error, trace};
use vec1::Vec1;

use super::Side;
use crate::prelude::*;
use crate::processing::{ColumnRef, ColumnSource, LookupIndex};

/// Specification for how the union operator should operate with respect to rows that exist in both
/// the left and right parents.
#[derive(Clone, Copy, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub enum DuplicateMode {
    /// "Bag" (aka multi-set) union mode.
    ///
    /// For each distinct row in either parent this returns a number of duplicates of that row
    /// equal to the maximum number of duplicates of that row per parent.
    ///
    /// For example, a bag union of the bags `{1, 2, 3, 3, 3}` and `{3, 4, 5}` is equal to `{1, 2,
    /// 3, 3, 3, 4, 5}`
    ///
    /// Because it makes the implementation of the algorithm significantly simpler, BagUnion is
    /// currently only supported for Union nodes with exactly two parents
    BagUnion,

    /// "All" union mode - no duplicate removal is done. Each row in each parent is passed through
    /// unchanged
    UnionAll,
}

#[serde_as]
#[derive(Clone, Debug, Serialize, Deserialize)]
enum Emit {
    Project {
        #[serde_as(as = "Vec<(_, _)>")]
        emit: HashMap<IndexPair, Vec<usize>>,

        // generated
        #[serde_as(as = "Vec<(_, _)>")]
        emit_l: BTreeMap<LocalNodeIndex, Vec<usize>>,
        #[serde_as(as = "Vec<(_, _)>")]
        cols: HashMap<IndexPair, usize>,
        #[serde_as(as = "Vec<(_, _)>")]
        cols_l: BTreeMap<LocalNodeIndex, usize>,
    },
}

/// Part of a full replay that has been buffered at this union
#[derive(Debug)]
struct FullWait {
    /// The set of parent nodes we've received replays from for this full replay
    started: HashSet<LocalNodeIndex>,
    /// The number of full replays we've received from our parents
    finished: usize,
    /// The records we've received and buffered as part of this full replay
    buffered: Records,
    /// State for implementing [`DuplicateMode::BagUnion`]. If this is None, then the duplicate
    /// mode is [`DuplicateMode::UnionAll`]
    bag_union_state: Option<BagUnionState>,
}

#[serde_as]
#[derive(Clone, Debug, Serialize, Deserialize)]
struct ReplayPieces {
    #[serde_as(as = "Vec<(_, _)>")]
    buffered: HashMap<LocalNodeIndex, Records>,
    evict: bool,
}

/// State for [`DuplicateMode::BagUnion`]
///
/// Internally, this is a map from the hash of unique rows (so we don't retain the whole row) to the
/// parent with the most duplicates of that row, and the difference between number of copies of that
/// row stored in that parent and the number of copies stored in the other parent
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
struct BagUnionState {
    // We skip any state when serializing, as we will deserialize
    // when recovering.
    #[serde(skip)]
    state: HashMap<u64, (Side, usize)>,
}

impl BagUnionState {
    /// Process a single record through the bag union state, and return whether that record should
    /// be emitted
    fn process(&mut self, from_side: Side, record: &Record) -> bool {
        // Equal rows share a count, because a parent can delete a row with a record spelled
        // differently from the one it inserted.
        let row_hash = hash_row(record.row());
        match self.state.entry(row_hash) {
            hash_map::Entry::Occupied(mut entry) => {
                // If we already have state for this row, just update the size accordingly
                let (row_side, size) = entry.get_mut();
                let res = if *row_side == from_side {
                    if record.is_positive() {
                        *size += 1;
                    } else {
                        *size = size.saturating_sub(1);
                    }
                    true
                } else {
                    // deltas on a *different* side than the current maximum should be *subtracted*
                    // from the count
                    if record.is_positive() {
                        *size = size.saturating_sub(1);
                    } else {
                        *size += 1;
                    }
                    false
                };

                // If we end up with a size of 0, that means the row has been deleted from both
                // sides or has reached the same number of duplicates on both sides - either way, we
                // can remove it from the map
                if *size == 0 {
                    entry.remove();
                }
                res
            }

            hash_map::Entry::Vacant(entry) => {
                // If we don't have any state for this row, either we've never seen it before or
                // we've seen exactly the same number of duplicates of this row on both sides
                if record.is_positive() {
                    entry.insert((from_side, 1));
                    true
                } else {
                    // If the record is negative, then as a result the *other* side has one more
                    // duplicate than us
                    entry.insert((from_side.other_side(), 1));
                    false
                }
            }
        }
    }

    /// Processes a batch of records from one side and keeps only the ones to emit.
    ///
    /// An update between equal values with different spelling, such as a change of letter case
    /// under a case-insensitive collation, arrives as a delete and an insert of equal rows. When
    /// the union holds both back, it emits them anyway so the new spelling reaches the reader.
    /// Counting the pair leaves the state as it was.
    fn process_batch(&mut self, from_side: Side, records: &mut Records) {
        let mut keep = Vec::with_capacity(records.len());
        let mut held_deletes: HashMap<u64, Vec<usize>> = HashMap::new();
        for (i, rec) in records.iter().enumerate() {
            keep.push(self.process(from_side, rec));
            if keep[i] {
                continue;
            }
            let row = rec.row();
            if !rec.is_positive() {
                held_deletes.entry(hash_row(row)).or_default().push(i);
            } else if let Some(deletes) = held_deletes.get_mut(&hash_row(row)) {
                let is_respelling =
                    |&j: &usize| records[j].row() == row && !rows_identical(records[j].row(), row);
                if let Some(n) = deletes.iter().position(is_respelling) {
                    keep[deletes.remove(n)] = true;
                    keep[i] = true;
                }
            }
        }
        let mut keep = keep.into_iter();
        records.retain(|_| keep.next() == Some(true));
    }
}

fn process_records(
    from: LocalNodeIndex,
    rs: Records,
    emit: &Emit,
    bag_union_state: Option<&mut BagUnionState>,
) -> ReadySetResult<Records> {
    let Emit::Project { emit_l, .. } = emit;
    let mut results: Records = rs
        .into_iter()
        .map(move |rec| {
            let (r, pos) = rec.extract();

            // yield selected columns for this source
            // TODO: if emitting all in same order then avoid clone
            let res = emit_l[&from].iter().map(|&col| r[col].clone()).collect();

            // return new row with appropriate sign
            if pos {
                Record::Positive(res)
            } else {
                Record::Negative(res)
            }
        })
        .collect();

    if let Some(bus) = bag_union_state {
        let Emit::Project { cols_l, .. } = emit;
        let first_parent = cols_l.keys().next().ok_or_else(|| {
            internal_err!("Union node with DuplicateMode::BagUnion must have exactly 2 parents",)
        })?;
        let parent = if from == *first_parent {
            Side::Left
        } else {
            Side::Right
        };
        bus.process_batch(parent, &mut results);
    }

    Ok(results)
}

/// Key type for [`Union::replay_pieces`]. See the documentation on that field for more information
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, Arbitrary)]
pub struct BufferedReplayKey {
    tag: Tag,
    key: KeyComparison,
}

impl Ord for BufferedReplayKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.tag
            .cmp(&other.tag)
            .then_with(|| match (&self.key, &other.key) {
                (KeyComparison::Equal(k1), KeyComparison::Equal(k2)) => k1.cmp(k2),
                (KeyComparison::Range((l1, u1)), KeyComparison::Range((l2, u2))) => {
                    cmp_startbound(l1.as_ref().into(), l2.as_ref().into())
                        .then_with(|| cmp_endbound(u1.as_ref().into(), u2.as_ref().into()))
                }
                (KeyComparison::Equal(k), KeyComparison::Range((l, u))) => {
                    cmp_startbound(Bound::Included(k).into(), l.as_ref().into())
                        .then_with(|| cmp_endbound(Bound::Included(k).into(), u.as_ref().into()))
                }
                (KeyComparison::Range((u, l)), KeyComparison::Equal(k)) => {
                    cmp_startbound(l.as_ref().into(), Bound::Included(k).into())
                        .then_with(|| cmp_endbound(u.as_ref().into(), Bound::Included(k).into()))
                }
            })
    }
}

impl PartialOrd for BufferedReplayKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A union of a set of views.
#[serde_as]
#[derive(Debug, Serialize, Deserialize)]
pub struct Union {
    emit: Emit,

    /// State for implementing [`DuplicateMode::BagUnion`]. If this is None, then the duplicate
    /// mode is [`DuplicateMode::UnionAll`]
    bag_union_state: Option<BagUnionState>,

    /// This is a map from (Tag, LocalNodeIndex) to ColumnList
    #[serde_as(as = "Vec<(_, _)>")]
    replay_key: HashMap<(Tag, usize), Vec<usize>>,

    /// Buffered upquery responses that are waiting for more replay pieces.
    ///
    /// Stored as a btreemap so that when we iterate, we first get all the replays of one tag, then
    /// all the records of another tag, etc. This lets us avoid looking up info related to the same
    /// tag more than once.
    // We skip any state when serializing, as we will deserialize when recovering.
    #[serde(skip)]
    replay_pieces: BTreeMap<BufferedReplayKey, ReplayPieces>,

    required: usize,

    /// Map of buffered full replays *by tag*.
    ///
    /// Unions will receive replays as separate messages per parent, and need to wait until they've
    /// received replays from all their parents before they release the replay downstream. But they
    /// need to do this *by tag*, because unions with downstream unions will receive *multiple*
    /// replays, split across parents, and might receive the pieces of those replays in any order.
    /// For example, let's say we have the following graph:
    ///
    /// ```notrust
    ///    s
    ///    |
    /// +--+--+
    /// a     b
    /// +--+--+
    ///    |
    ///   u_1
    ///    |
    /// +--+--+
    /// c     d
    /// +--+--+
    ///    |
    ///   u_2
    ///    |
    ///    v
    /// ```
    ///
    /// That results in the following replay paths:
    ///
    /// 1. `s -> a -> u_1 -> c -> u_2 -> v`
    /// 2. `s -> b -> u_1 -> c -> u_2 -> v`
    /// 3. `s -> a -> u_1 -> d -> u_2 -> v`
    /// 4. `s -> b -> u_1 -> d -> u_2 -> v`
    ///
    /// If v intitiates a replay from `s`, that'll result in four replays being sent to `u_1`, one
    /// per path. But depending on how things happen concurrently, `u_1` might get the replays in
    /// the following order:
    ///
    /// 1. replay with tag 1 from `a`
    /// 2. replay with tag 3 from `a`
    /// 3. replay with tag 4 from `b`
    /// 4. replay with tag 2 from `b`
    ///
    /// What we want to do is buffer both replays 1 and 2 *separately* within the union, and only
    /// release the records from 1 once we receive replay 4, and release the records from 2 once we
    /// receive replay 3 (since those are the groups for downstream tags). We already have the
    /// grouping done for us (the domain remaps tags based on [`ReplayPathSegment::force_tag_to`],
    /// which is set based on tag grouping in the materialization planner), so we can pull that off
    /// by just storing the buffered replay data keyed by the tag of the full replay.
    ///
    /// [`ReplayPathSegment::force_tag_to`]: crate::payload::ReplayPathSegment::force_tag_to
    #[serde(skip)]
    // We skip any state when serializing, as we will deserialize when recovering.
    full_wait_state: HashMap<Tag, FullWait>,

    me: Option<NodeIndex>,
}

impl Clone for Union {
    fn clone(&self) -> Self {
        Union {
            emit: self.emit.clone(),
            bag_union_state: self.bag_union_state.clone(),
            required: self.required,
            replay_key: Default::default(),
            replay_pieces: Default::default(),
            full_wait_state: Default::default(),

            me: self.me,
        }
    }
}

impl Union {
    /// Construct a new union operator.
    ///
    /// When receiving an update from node `a`, a union will emit the columns selected in `emit[a]`.
    /// `emit` only supports omitting columns, not rearranging them.
    ///
    /// Invariants:
    ///
    /// * `emit` argument's values must be ordered lists already. Union does not support
    ///   re-arranging columns, only omitting them.
    pub fn new(
        emit: HashMap<NodeIndex, Vec<usize>>,
        duplicate_mode: DuplicateMode,
    ) -> ReadySetResult<Union> {
        invariant!(!emit.is_empty());
        for emit in emit.values() {
            let mut last = &emit[0];
            for i in emit {
                invariant!(
                    i >= last,
                    "union doesn't support column reordering; got emit = {:?}",
                    emit
                );
                last = i;
            }
        }
        let emit: HashMap<_, _> = emit.into_iter().map(|(k, v)| (k.into(), v)).collect();
        let parents = emit.len();
        Ok(Union {
            emit: Emit::Project {
                emit,
                emit_l: BTreeMap::new(),
                cols: HashMap::new(),
                cols_l: BTreeMap::new(),
            },
            bag_union_state: match duplicate_mode {
                DuplicateMode::BagUnion => Some(BagUnionState::default()),
                DuplicateMode::UnionAll => None,
            },
            required: parents,
            replay_key: Default::default(),
            replay_pieces: Default::default(),
            full_wait_state: Default::default(),
            me: None,
        })
    }

    /// Whether this is a `UNION ALL`, as opposed to a bag union
    pub fn is_union_all(&self) -> bool {
        self.bag_union_state.is_none()
    }
}

impl Ingredient for Union {
    fn ancestors(&self) -> Vec<NodeIndex> {
        let Emit::Project { ref emit, .. } = self.emit;
        emit.keys().map(IndexPair::as_global).collect()
    }

    fn probe(&self) -> HashMap<String, String> {
        let mut hm = HashMap::new();
        hm.insert("captured".into(), self.replay_pieces.len().to_string());
        hm
    }

    fn on_connected(&mut self, g: &Graph) {
        let Emit::Project {
            ref mut cols,
            ref emit,
            ..
        } = self.emit;
        cols.extend(emit.keys().map(|&n| (n, g[n.as_global()].columns().len())));
    }

    fn replace_sibling(&mut self, from_idx: NodeIndex, to_idx: NodeIndex) {
        let Emit::Project {
            emit,
            emit_l: _,
            cols,
            cols_l: _,
        } = &mut self.emit;
        if let Some(val) = emit.remove(&from_idx.into()) {
            emit.insert(to_idx.into(), val);
        }
        if let Some(val) = cols.remove(&from_idx.into()) {
            cols.insert(to_idx.into(), val);
        }
    }

    fn on_commit(&mut self, me: NodeIndex, remap: &HashMap<NodeIndex, IndexPair>) {
        self.me = Some(me);
        let Emit::Project {
            ref mut emit,
            ref mut cols,
            ref mut emit_l,
            ref mut cols_l,
        } = self.emit;
        let mapped_emit = emit
            .drain()
            .map(|(mut k, v)| {
                k.remap(remap);
                emit_l.insert(*k, v.clone());
                (k, v)
            })
            .collect();
        let mapped_cols = cols
            .drain()
            .map(|(mut k, v)| {
                k.remap(remap);
                cols_l.insert(*k, v);
                (k, v)
            })
            .collect();
        *emit = mapped_emit;
        *cols = mapped_cols;
    }

    fn on_input(
        &mut self,
        from: LocalNodeIndex,
        rs: Records,
        _: &ReplayContext,
        _: &DomainNodes,
        _: &StateMap,
        _: &mut AuxiliaryNodeStateMap,
    ) -> ReadySetResult<ProcessingResult> {
        let results = process_records(from, rs, &self.emit, self.bag_union_state.as_mut())?;

        Ok(ProcessingResult {
            results,
            ..Default::default()
        })
    }

    fn on_input_raw(
        &mut self,
        from: LocalNodeIndex,
        rs: Records,
        replay: ReplayContext,
        n: &DomainNodes,
        s: &StateMap,
        ans: &mut AuxiliaryNodeStateMap,
    ) -> ReadySetResult<RawProcessingResult> {
        use std::mem;

        match replay {
            ReplayContext::None => {
                // Have any tags currently absorbed a full replay?
                let absorb_for_full: Vec<Tag> = self
                    .full_wait_state
                    .iter()
                    .filter_map(|(tag, FullWait { started, .. })| {
                        // ongoing full replay. is this a record we need to not disappear (i.e.,
                        // message 2 in the explanation)?
                        (started.len() != self.required && started.contains(&from)).then_some(*tag)
                    })
                    .collect();

                let mut out = None;
                let mut rs = Some(rs); // we'll only take this once, to avoid cloning
                for tag in absorb_for_full {
                    trace!("union absorbing update for full replay");

                    // we shouldn't be stepping on any partial materialization toes, but let's
                    // make sure. i'm not 100% sure at this time if it's true.
                    //
                    // hello future self. clearly, i was correct that i might be incorrect. let me
                    // help: the only reason this assert is here is because we consume rs so that
                    // we can process it. the replay code below seems to require rs to be
                    // *unprocessed* (not sure why), and so once we add it to our buffer, we can't
                    // also execute the code below. if you fix that, you should be all good!
                    //
                    // TODO: why is this an || past self?
                    invariant!(self.replay_key.is_empty() || self.replay_pieces.is_empty());

                    // process the results, but only once (it'll always have the same result)
                    let rs = match &mut out {
                        None => out.insert(
                            self.on_input(from, rs.take().unwrap(), &replay, n, s, ans)?
                                .results,
                        ),
                        Some(rs) => rs,
                    };

                    // *then* borrow self.full_wait_state again, to absorb into the buffer
                    self.full_wait_state
                        .get_mut(&tag)
                        .unwrap()
                        .buffered
                        .extend(rs.iter().cloned());
                }

                if let Some(results) = out {
                    // Also return the processed results
                    return Ok(RawProcessingResult::Regular(ProcessingResult {
                        results,
                        ..Default::default()
                    }));
                }
                // If we get here, we never took `rs` above, so we can do that now safely
                let rs = rs.take().unwrap();

                if self.replay_pieces.is_empty() {
                    // no replay going on, so we're done.
                    return Ok(RawProcessingResult::Regular(
                        self.on_input(from, rs, &replay, n, s, ans)?,
                    ));
                }

                // partial replays are flowing through us, and at least one piece is being waited
                // for. we need to keep track of any records that succeed a replay piece (and thus
                // aren't included in it) before the other pieces come in. note that it's perfectly
                // safe for us to also forward them, since they'll just be dropped when they miss
                // in the downstream node. in fact, we *must* forward them, becuase there may be
                // *other* nodes downstream that do *not* have holes for the key in question.
                // TODO: is the *must* still true now that we take tags into account?
                //
                // unfortunately, finding out which things we need to merge is a bit of a pain,
                // since the bufferd upquery responses may be for different upquery paths with
                // different key columns. in other words, for each record, we conceptually need to
                // check each buffered replay.
                //
                // we have two options here. either, we iterate over the records in an outer loop
                // and the buffered upquery responses in the inner loop, or the other way around.
                // since iterating over the buffered upquery respones includes a btree lookup, we
                // want to do fewer of those, so we do those in the outer loop.
                let replays = self.replay_pieces.iter_mut();
                let mut replay_key = None;
                let mut last_tag = None;

                let rkey_from = from.id();

                for (
                    &BufferedReplayKey {
                        tag,
                        key: ref replaying_key,
                        ..
                    },
                    ref mut pieces,
                ) in replays
                {
                    invariant!(
                        !pieces.buffered.is_empty(),
                        "empty pieces bucket left in replay pieces"
                    );

                    // first, let's see if _any_ of the records in this batch even affect this
                    // buffered upquery response.
                    let buffered = if let Some(rs) = pieces.buffered.get_mut(&from) {
                        rs
                    } else {
                        // we haven't received a replay piece for this key from this ancestor yet,
                        // so we know that the eventual replay piece must include any records in
                        // this batch.
                        continue;
                    };

                    // make sure we use the right key columns for this tag
                    if last_tag.map(|lt| lt != tag).unwrap_or(true) {
                        // starting a new tag
                        replay_key = Some(&self.replay_key[&(tag, rkey_from)]);
                    }
                    let k = replay_key.unwrap();
                    last_tag = Some(tag);

                    // and finally, check all the records
                    for r in &rs {
                        if !replaying_key.contains(r.indices(k.iter().copied()).unwrap()) {
                            // this record is irrelevant as far as this buffered upquery response
                            // goes, since its key does not match the upquery's key.
                            continue;
                        }

                        // we've received a replay piece from this ancestor already for this
                        // key, and are waiting for replay pieces from other ancestors. we need
                        // to incorporate this record into the replay piece so that it doesn't
                        // end up getting lost.
                        buffered.push(r.clone());
                    }
                }

                Ok(RawProcessingResult::Regular(
                    self.on_input(from, rs, &replay, n, s, ans)?,
                ))
            }
            ReplayContext::Full { last, tag } => {
                // this part is actually surpringly straightforward, but the *reason* it is
                // straightforward is not. let's walk through what we know first:
                //
                //  - we know that there is only exactly one full replay going on
                //  - we know that the target domain buffers any messages not tagged as replays once
                //    it has seen the *first* replay
                //  - we know that the target domain will apply all bufferd messages after it sees
                //    last = true
                //
                // we therefore have two jobs to do:
                //
                //  1. ensure that we only send one message with last = true.
                //  2. ensure that all messages we forward after we allow the first replay message
                //     through logically follow the replay.
                //
                // step 1 is not too hard -- we only set last = true when we've seen last = true
                // from all our ancestors. The only thing we have to make sure about there is that
                // we actually have received a replay from *each* ancestor, and not just two
                // successive replays from the *same* ancestor. until that is the case, we just set
                // last = false in all
                // our outgoing messages (even if they had last set).
                //
                // step 2 is trickier. consider the following in a union U
                // across two ancestors, L and R:
                //
                //  1. L sends first replay
                //  2. L sends a normal message
                //  3. R sends a normal message
                //  4. R sends first replay
                //  5. U receives L's replay
                //  6. U receives R's message
                //  7. U receives R's replay
                //
                // when should U emit the first replay? if it does it eagerly (i.e., at 1), then
                // R's normal message at 3 (which is also present in R's replay) will be buffered
                // and replayed at the target domain, since it comes after the first replay
                // message. instead, we must delay sending the first replay until we have seen the
                // first replay from *every* ancestor. in other words, 1 must be captured, and only
                // emitted at 5. unfortunately, 2 also wants to cause us pain. it must *not* be
                // sent until after 5 either, because otherwise it would be dropped by the target
                // domain, which is *not* okay since it is not included in L's replay.
                //
                // phew.
                //
                // first, how do we emit *two* replay messages at 5? it turns out that we're in
                // luck. because only one replay can be going on at a time, the target domain
                // doesn't actually care about which tag we use for the forward (well, as long as
                // it is *one* of the full replay tags). and since we're a union, we can simply
                // fold 1 and 4 into a single update, and then emit that!
                //
                // second, how do we ensure that 2 also gets sent *after* the replay has started.
                // again, we're in luck. we can simply absorb 2 into the replay when we detect that
                // there's a replay which hasn't started yet! we do that above (in the other match
                // arm). feel free to go check. interestingly enough, it's also fine for us to
                // still emit 2 (i.e., not capture it), since it'll just be dropped by the target
                // domain.
                match self.full_wait_state.entry(tag) {
                    hash_map::Entry::Vacant(e) => {
                        if self.required == 1 {
                            // no need to ever buffer
                            return Ok(RawProcessingResult::FullReplay(
                                process_records(from, rs, &self.emit, None)?,
                                last,
                            ));
                        }

                        debug!(
                            "union captured start of full replay; has: {}, need: {}",
                            1, self.required
                        );

                        let mut bag_union_state =
                            self.bag_union_state.is_some().then(BagUnionState::default);
                        let buffered =
                            process_records(from, rs, &self.emit, bag_union_state.as_mut())?;

                        // we need to hold this back until we've received one from every ancestor
                        e.insert(FullWait {
                            started: HashSet::from([from]),
                            finished: usize::from(last),
                            buffered,
                            bag_union_state,
                        });
                        Ok(RawProcessingResult::CapturedFull)
                    }
                    hash_map::Entry::Occupied(mut wait) => {
                        let FullWait {
                            started,
                            finished,
                            buffered,
                            bag_union_state,
                        } = wait.get_mut();
                        if last {
                            *finished += 1;
                        }

                        let rs = process_records(from, rs, &self.emit, bag_union_state.as_mut())?;

                        if *finished == self.required {
                            // we can just send everything and we're done!
                            // make sure to include what's in *this* replay.
                            buffered.extend(rs);
                            debug!("union releasing end of full replay");
                            let res =
                                RawProcessingResult::FullReplay(buffered.split_off(0).into(), true);
                            self.bag_union_state = bag_union_state.take();
                            wait.remove();
                            Ok(res)
                        } else {
                            if started.len() != self.required {
                                if started.insert(from) && started.len() == self.required {
                                    // we can release all buffered replays!
                                    debug!("union releasing full replay");
                                    self.bag_union_state = bag_union_state.take();
                                    buffered.extend(rs);
                                    return Ok(RawProcessingResult::FullReplay(
                                        buffered.split_off(0).into(),
                                        false,
                                    ));
                                }
                            } else {
                                // common case: replay has started, and not yet finished
                                // no need to buffer, nothing to see here, move along
                                debug_assert_eq!(buffered.len(), 0);
                                return Ok(RawProcessingResult::FullReplay(rs, false));
                            }

                            debug!(
                                "union captured start of full replay; has: {}, need: {}",
                                started.len(),
                                self.required
                            );

                            // if we fell through here, it means we're still missing the first
                            // replay from at least one ancestor, so we need to buffer
                            buffered.extend(rs);
                            Ok(RawProcessingResult::CapturedFull)
                        }
                    }
                }
            }
            ReplayContext::FullStart { .. } => {
                // The replay-start barrier (REA-6688) carries no records; its only job is to flip
                // the target domain to `Replaying` ahead of the replay data. Forward it straight
                // through without touching `full_wait_state`/`bag_union_state`: folding an empty
                // barrier into the full-replay accounting consumes the shared `BagUnionState`
                // before any data arrives, which drops the deduplication that `a OR a` relies on
                // and doubles every overlapping row. One barrier crosses per ancestor; each is
                // empty, so the redundant downstream flips are harmless.
                Ok(RawProcessingResult::FullReplay(
                    process_records(from, rs, &self.emit, None)?,
                    false,
                ))
            }
            ReplayContext::Partial {
                key_cols,
                keys,
                tag,
            } => {
                let rkey_from = from.id();

                use std::collections::hash_map::Entry;
                if let Entry::Vacant(v) = self.replay_key.entry((tag, rkey_from)) {
                    // the replay key is for our *output* column
                    // which might translate to different columns in our inputs
                    let Emit::Project { ref emit_l, .. } = self.emit;
                    let emit = &emit_l[&from];
                    v.insert(key_cols.iter().map(|&c| emit[c]).collect());

                    // Also insert for all the other sources while we're at it
                    for (&src, emit) in emit_l {
                        if src != from {
                            self.replay_key.insert(
                                (tag, src.id()),
                                key_cols.iter().map(|&c| emit[c]).collect(),
                            );
                        }
                    }
                } else {
                    // we already know the meta info for this tag
                }

                trace!("union got replay piece: {:?} with context {:?}", rs, replay);

                let mut rs_by_key = rs
                    .into_iter()
                    .map(|r| {
                        (
                            Vec1::try_from(r.cloned_indices(key_cols.iter().copied()).unwrap())
                                .unwrap(),
                            r,
                        )
                    })
                    .fold(BTreeMap::new(), |mut m, (key, r)| {
                        #[allow(clippy::unwrap_or_default)]
                        m.entry(key).or_insert_with(Records::default).push(r);
                        m
                    });

                // we're going to pull a little hack here for the sake of performance.
                // (heard that before...)
                // we can't borrow self in both closures below, even though `self.on_input` doesn't
                // access `self.replay_pieces`. if only the compiler was more clever. we get around
                // this by mem::swapping a temporary (empty) HashMap (which doesn't allocate).
                let mut replay_pieces_tmp = mem::take(&mut self.replay_pieces);

                let me = self.me;
                let required = self.required; // can't borrow self in closures below
                let mut released = ReplayKeys::new();
                let mut captured = ReplayKeys::new();
                let rs = {
                    keys.iter_owned()
                        .filter_map(|key| {
                            let rs = rs_by_key
                                .range_mut::<Vec1<DfValue>, _>(key.as_std_range())
                                .flat_map(|(_, rs)| mem::take(rs))
                                .collect();

                            // store this replay piece
                            use std::collections::btree_map::Entry;
                            match replay_pieces_tmp.entry(BufferedReplayKey {
                                tag,
                                key: key.clone(),
                            }) {
                                Entry::Occupied(e) => {
                                    if e.get().buffered.contains_key(&from) {
                                        // This is a serious problem if we get two upquery
                                        // responses for the same key from the same parent.
                                        // In this case we should panic with a stacktrace
                                        // to diagnose how this could have possibly happened.
                                        unimplemented!(
                                            "double-requested key (node: {}, src: node {}, key cols: {:?})",
                                            me.unwrap().index(),
                                            n[from].borrow().global_addr().index(),
                                            key_cols,
                                        );
                                    }
                                    if e.get().buffered.len() == required - 1 {
                                        // release!
                                        let mut m = e.remove();
                                        m.buffered.insert(from, rs);
                                        Some((key, m))
                                    } else {
                                        e.into_mut().buffered.insert(from, rs);
                                        captured.insert(key.clone());
                                        None
                                    }
                                }
                                Entry::Vacant(h) => {
                                    let mut m = HashMap::new();
                                    m.insert(from, rs);
                                    if required == 1 {
                                        Some((
                                            key,
                                            ReplayPieces {
                                                buffered: m,
                                                evict: false,
                                            },
                                        ))
                                    } else {
                                        h.insert(ReplayPieces {
                                            buffered: m,
                                            evict: false,
                                        });
                                        captured.insert(key.clone());
                                        None
                                    }
                                }
                            }
                        })
                        .flat_map(|(key, pieces)| {
                            if pieces.evict {
                                // TODO XXX TODO XXX TODO XXX TODO
                                error!("!!! need to issue an eviction after replaying key");
                            }
                            released.insert(key.clone());
                            pieces.buffered.into_iter()
                        })
                        .map(|(from, rs)| {
                            Ok(self.on_input(from, rs, &replay, n, s, ans)?
                                .results)
                        })
                        // FIXME(eta): this iterator / result stuff makes me sad, and is probably
                        // inefficient...
                        .collect::<ReadySetResult<Vec<_>>>()?
                        .into_iter()
                        .flatten()
                        .collect()
                };

                // and swap back replay pieces
                self.replay_pieces = replay_pieces_tmp;

                Ok(RawProcessingResult::ReplayPiece {
                    rows: rs,
                    keys: released,
                    captured,
                })
            }
        }
    }

    fn on_eviction(
        &mut self,
        from: LocalNodeIndex,
        tag: Tag,
        keys: &[KeyComparison],
        _auxiliary_node_states: &mut AuxiliaryNodeStateMap,
    ) -> usize {
        for key in keys {
            // TODO: the key.clone()s here are really sad
            if let Some(e) = self.replay_pieces.get_mut(&BufferedReplayKey {
                tag,
                key: key.clone(),
            }) {
                if e.buffered.contains_key(&from) {
                    // we've already received something from left, but it has now been evicted.
                    // we can't remove the buffered replay, since we'll then get confused when the
                    // other parts of the replay arrive from the other sides. we also can't drop
                    // the eviction, because the eviction might be there to, say, ensure key
                    // monotonicity in the face of joins. instead, we have to *buffer* the eviction
                    // and emit it immediately after releasing the replay for this key. we do need
                    // to emit the replay, as downstream nodes are waiting for it.
                    //
                    // NOTE: e.evict may already be true here, as we have no guarantee that
                    // upstream nodes won't send multiple evictions in a row (e.g., joins evictions
                    // could cause this).
                    e.evict = true;
                } else if !e.buffered.is_empty() {
                    // we've received replay pieces for this key from other ancestors, but not from
                    // this one. this indicates that the eviction happened logically before the
                    // replay requset came in, so we do in fact want to do the replay first
                    // downstream.
                }
            }
        }
        // Buffered replay pieces are marked for eviction, not dropped here, so no bytes are freed.
        0
    }

    fn suggest_indexes(&self, _: NodeIndex) -> HashMap<NodeIndex, LookupIndex> {
        // index nothing (?)
        HashMap::new()
    }

    fn column_source(&self, cols: &[usize]) -> ColumnSource {
        let Emit::Project { ref emit, .. } = self.emit;
        ColumnSource::Union(
            emit.iter()
                .map(|(src, emit)| ColumnRef {
                    node: src.as_global(),
                    columns: cols.iter().map(|&idx| emit[idx]).collect::<Vec<_>>(),
                })
                .collect::<Vec<_>>()
                .try_into()
                .unwrap(),
        )
    }

    fn description(&self) -> String {
        // Ensure we get a consistent output by sorting.
        let Emit::Project { ref emit, .. } = self.emit;
        let symbol = if self.bag_union_state.is_none() {
            '⋃' // DuplicateMode::UnionAll
        } else {
            '⊎' // DuplicateMode::BagUnion
        };
        emit.iter()
            .sorted()
            .map(|(src, emit)| {
                let cols = emit
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("{}:[{}]", src.as_global().index(), cols)
            })
            .join(&format!(" {symbol} "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops;

    fn setup(duplicate_mode: DuplicateMode) -> (ops::test::MockGraph, IndexPair, IndexPair) {
        let mut g = ops::test::MockGraph::new();
        let l = g.add_base("left", &["l0", "l1"]);
        let r = g.add_base("right", &["r0", "r1", "r2"]);

        let mut emits = HashMap::new();
        emits.insert(l.as_global(), vec![0, 1]);
        emits.insert(r.as_global(), vec![0, 2]);
        g.set_op(
            "union",
            &["u0", "u1"],
            Union::new(emits, duplicate_mode).unwrap(),
            false,
        );
        (g, l, r)
    }

    #[test]
    fn it_describes() {
        let (u, l, r) = setup(DuplicateMode::UnionAll);
        assert_eq!(u.node().description(), format!("{l}:[0, 1] ⋃ {r}:[0, 2]"));
    }

    #[test]
    fn it_works() {
        let (mut u, l, r) = setup(DuplicateMode::UnionAll);

        // forward from left should emit original record
        let left = vec![1.into(), "a".into()];
        assert_eq!(u.one_row(l, left.clone(), false), vec![left].into());

        // forward from right should emit subset record
        let right = vec![1.into(), "skipped".into(), "x".into()];
        assert_eq!(
            u.one_row(r, right, false),
            vec![vec![1.into(), "x".into()]].into()
        );
    }

    #[test]
    fn it_suggests_indices() {
        use std::collections::HashMap;
        let (u, _, _) = setup(DuplicateMode::UnionAll);
        let me = 1.into();
        assert_eq!(u.node().suggest_indexes(me), HashMap::new());
    }

    #[test]
    fn it_resolves() {
        let (u, l, r) = setup(DuplicateMode::UnionAll);
        let r0 = u.node().resolve(0);
        assert!(
            r0.as_ref()
                .unwrap()
                .iter()
                .any(|&(n, c)| n == l.as_global() && c == 0)
        );
        assert!(
            r0.as_ref()
                .unwrap()
                .iter()
                .any(|&(n, c)| n == r.as_global() && c == 0)
        );
        let r1 = u.node().resolve(1);
        assert!(
            r1.as_ref()
                .unwrap()
                .iter()
                .any(|&(n, c)| n == l.as_global() && c == 1)
        );
        assert!(
            r1.as_ref()
                .unwrap()
                .iter()
                .any(|&(n, c)| n == r.as_global() && c == 2)
        );
    }

    mod buffered_replay_key {
        use readyset_util::ord_laws;

        use super::*;

        ord_laws!(BufferedReplayKey);
    }

    mod replay_capturing {
        use vec1::vec1;

        use super::*;

        #[test]
        fn left_then_right() {
            let (mut g, left, right) = setup(DuplicateMode::UnionAll);
            let tag = Tag::new(0);
            let key: KeyComparison = vec1![1.into()].into();
            let keys: ReplayKeys = [key.clone()].into_iter().collect();
            let replay_ctx = || ReplayContext::Partial {
                key_cols: &[0],
                keys: &keys,
                tag,
            };

            // point-key replay on the left
            let res = g.input_raw(
                left,
                vec![vec![DfValue::from(1), DfValue::from("a")]],
                replay_ctx(),
                false,
            );
            match res {
                RawProcessingResult::ReplayPiece { rows, captured, .. } => {
                    // We should capture the replay and emit no records
                    assert_eq!(rows, Records::default());
                    assert_eq!(captured, ReplayKeys::from_iter([key.clone()]));
                }
                _ => panic!("expected replay piece, got: {res:?}"),
            }

            // then a point-key replay on the right
            let res = g.input_raw(
                right,
                vec![vec![
                    DfValue::from(1),
                    DfValue::from("skipped"),
                    DfValue::from("b"),
                ]],
                replay_ctx(),
                false,
            );

            match res {
                RawProcessingResult::ReplayPiece {
                    rows,
                    captured,
                    keys,
                    ..
                } => {
                    // we should emit both the originally captured record from the left and the one
                    // from the right
                    assert!(rows.contains(&Record::Positive(vec![1.into(), "a".into()])));
                    assert!(rows.contains(&Record::Positive(vec![1.into(), "b".into()])));

                    assert!(captured.is_empty());
                    assert_eq!(keys, ReplayKeys::from_iter([key]));
                }
                _ => panic!("Expected replay piece, got: {res:?}"),
            }
        }

        #[test]
        fn left_then_update_then_right() {
            let (mut g, left, right) = setup(DuplicateMode::UnionAll);
            let tag = Tag::new(0);
            let key: KeyComparison = vec1![1.into()].into();
            let keys: ReplayKeys = [key.clone()].into_iter().collect();
            let replay_ctx = || ReplayContext::Partial {
                key_cols: &[0],
                keys: &keys,
                tag,
            };

            // replay on the left
            let res = g.input_raw(
                left,
                vec![
                    vec![DfValue::from(1), DfValue::from("a")],
                    vec![DfValue::from(1), DfValue::from("c")],
                ],
                replay_ctx(),
                false,
            );
            match res {
                RawProcessingResult::ReplayPiece { rows, captured, .. } => {
                    // We should capture the replay and emit no records
                    assert_eq!(rows, Records::default());
                    assert_eq!(captured, ReplayKeys::from_iter([key.clone()]));
                }
                _ => panic!("expected replay piece, got: {res:?}"),
            }

            // then an update from the left
            let res = g.input_raw(
                left,
                vec![
                    (vec![DfValue::from(1), DfValue::from("d")], true),
                    (vec![DfValue::from(1), DfValue::from("c")], false),
                ],
                ReplayContext::None,
                false,
            );
            assert!(matches!(res, RawProcessingResult::Regular(_)));

            // then a replay on the right
            let res = g.input_raw(
                right,
                vec![vec![
                    DfValue::from(1),
                    DfValue::from("skipped"),
                    DfValue::from("b"),
                ]],
                replay_ctx(),
                false,
            );

            match res {
                RawProcessingResult::ReplayPiece {
                    rows,
                    captured,
                    keys,
                    ..
                } => {
                    // we should emit both the captured record from the left with the updates
                    // applied, and the records from the right
                    assert!(rows.contains(&Record::Positive(vec![1.into(), "a".into()])));
                    assert!(rows.contains(&Record::Positive(vec![1.into(), "b".into()])));
                    // assert!(!rows.contains(&Record::Positive(vec![1.into(),
                    // "c".into()])));
                    assert!(rows.contains(&Record::Positive(vec![1.into(), "d".into()])));

                    assert!(captured.is_empty());
                    assert_eq!(keys, ReplayKeys::from_iter([key]));
                }
                _ => panic!("Expected replay piece, got: {res:?}"),
            }
        }

        #[test]
        fn left_then_left_then_right_then_right() {
            let (mut g, left, right) = setup(DuplicateMode::UnionAll);
            let t0 = Tag::new(0);
            let t1 = Tag::new(1);

            let res = g.input_raw(
                left,
                vec![vec![DfValue::from(1), DfValue::from("a")]],
                ReplayContext::Full {
                    last: true,
                    tag: t0,
                },
                false,
            );
            assert!(matches!(res, RawProcessingResult::CapturedFull));

            let res = g.input_raw(
                left,
                vec![vec![DfValue::from(1), DfValue::from("a")]],
                ReplayContext::Full {
                    last: true,
                    tag: t1,
                },
                false,
            );
            assert!(matches!(res, RawProcessingResult::CapturedFull));

            let res = g.input_raw(
                right,
                vec![vec![DfValue::from(2), DfValue::None, DfValue::from("b")]],
                ReplayContext::Full {
                    last: true,
                    tag: t1,
                },
                false,
            );
            match res {
                RawProcessingResult::FullReplay(records, last) => {
                    assert!(last);
                    assert_eq!(
                        *records,
                        vec![
                            vec![DfValue::from(1), DfValue::from("a")].into(),
                            vec![DfValue::from(2), DfValue::from("b")].into()
                        ]
                    )
                }
                _ => panic!(),
            }

            let res = g.input_raw(
                right,
                vec![vec![DfValue::from(2), DfValue::None, DfValue::from("b")]],
                ReplayContext::Full {
                    last: true,
                    tag: t0,
                },
                false,
            );
            match res {
                RawProcessingResult::FullReplay(records, last) => {
                    assert!(last);
                    assert_eq!(
                        *records,
                        vec![
                            vec![DfValue::from(1), DfValue::from("a")].into(),
                            vec![DfValue::from(2), DfValue::from("b")].into()
                        ]
                    )
                }
                _ => panic!(),
            }
        }

        #[test]
        fn left_then_left_then_update_then_right_then_right() {
            let (mut g, left, right) = setup(DuplicateMode::UnionAll);
            let t0 = Tag::new(0);
            let t1 = Tag::new(1);

            let res = g.input_raw(
                left,
                vec![vec![DfValue::from(1), DfValue::from("a")]],
                ReplayContext::Full {
                    last: true,
                    tag: t0,
                },
                false,
            );
            assert!(matches!(res, RawProcessingResult::CapturedFull));

            let res = g.input_raw(
                left,
                vec![vec![DfValue::from(1), DfValue::from("b")]],
                ReplayContext::Full {
                    last: true,
                    tag: t1,
                },
                false,
            );
            assert!(matches!(res, RawProcessingResult::CapturedFull));

            g.input(
                left,
                vec![vec![DfValue::from(10), DfValue::from("aa")]],
                false,
            );

            let res = g.input_raw(
                right,
                vec![vec![DfValue::from(2), DfValue::None, DfValue::from("b")]],
                ReplayContext::Full {
                    last: true,
                    tag: t1,
                },
                false,
            );
            match res {
                RawProcessingResult::FullReplay(records, last) => {
                    assert!(last);
                    assert_eq!(
                        *records,
                        vec![
                            vec![DfValue::from(1), DfValue::from("b")].into(),
                            vec![DfValue::from(10), DfValue::from("aa")].into(),
                            vec![DfValue::from(2), DfValue::from("b")].into()
                        ]
                    )
                }
                _ => panic!(),
            }

            let res = g.input_raw(
                right,
                vec![vec![DfValue::from(2), DfValue::None, DfValue::from("a")]],
                ReplayContext::Full {
                    last: true,
                    tag: t0,
                },
                false,
            );
            match res {
                RawProcessingResult::FullReplay(records, last) => {
                    assert!(last);
                    assert_eq!(
                        *records,
                        vec![
                            vec![DfValue::from(1), DfValue::from("a")].into(),
                            vec![DfValue::from(10), DfValue::from("aa")].into(),
                            vec![DfValue::from(2), DfValue::from("a")].into()
                        ]
                    )
                }
                _ => panic!(),
            }
        }

        #[test]
        fn captured_full_replay_bag_union() {
            let (mut g, left, right) = setup(DuplicateMode::BagUnion);
            let t0 = Tag::new(0);
            let t1 = Tag::new(1);

            g.input_raw(
                left,
                vec![
                    vec![DfValue::from(1), DfValue::from("a")],
                    vec![DfValue::from(2), DfValue::from("a")],
                ],
                ReplayContext::Full {
                    last: true,
                    tag: t0,
                },
                false,
            );
            g.input_raw(
                right,
                vec![vec![DfValue::from(1), DfValue::None, DfValue::from("a")]],
                ReplayContext::Full {
                    last: true,
                    tag: t1,
                },
                false,
            );
            let res = g.input_raw(
                right,
                vec![vec![DfValue::from(1), DfValue::None, DfValue::from("a")]],
                ReplayContext::Full {
                    last: true,
                    tag: t0,
                },
                false,
            );

            match res {
                RawProcessingResult::FullReplay(records, last) => {
                    assert!(last);
                    assert_eq!(
                        *records,
                        vec![
                            vec![DfValue::from(1), DfValue::from("a")].into(),
                            vec![DfValue::from(2), DfValue::from("a")].into()
                        ]
                    );
                }
                _ => panic!(),
            }

            // A subsequent regular update (eg a delete) should now pass through as expected
            let res = g.input(
                left,
                vec![(vec![DfValue::from(2), DfValue::from("a")], false)],
                false,
            );
            assert_eq!(
                *res.results,
                vec![(vec![DfValue::from(2), DfValue::from("a")], false).into()]
            )
        }
    }

    /// An oracle implementation of the "bag union" algorithm that unions implement for
    /// [`DuplicateMode::BagUnion`], and a property test showing its theoretical correctness
    mod bag_union {
        use std::cmp::max;

        use readyset_data::Collation;
        use test_strategy::{Arbitrary, proptest};
        use test_utils::tags;

        use super::*;

        #[derive(Debug, Arbitrary, PartialEq, Eq, Clone, Copy)]
        enum Input {
            PosLeft,
            NegLeft,
            PosRight,
            NegRight,
        }

        #[tags(no_retry)]
        #[proptest]
        fn bag_union_state_returns_correct_state_size(inputs: Vec<Input>) {
            let (total_lefts, total_rights) =
                inputs
                    .iter()
                    .fold((0_isize, 0_isize), |(l, r), input| match input {
                        Input::PosLeft => (l + 1, r),
                        Input::NegLeft => (l - 1, r),
                        Input::PosRight => (l, r + 1),
                        Input::NegRight => (l, r - 1),
                    });
            let expected = max(total_lefts, total_rights);
            let row = vec![DfValue::from(1i32)];
            let mut bag_union_state = BagUnionState::default();

            let state_size = inputs
                .into_iter()
                .map(|input| match input {
                    Input::PosLeft => (Side::Left, Record::Positive(row.clone())),
                    Input::NegLeft => (Side::Left, Record::Negative(row.clone())),
                    Input::PosRight => (Side::Right, Record::Positive(row.clone())),
                    Input::NegRight => (Side::Right, Record::Negative(row.clone())),
                })
                .filter(|(side, rec)| bag_union_state.process(*side, rec))
                .map(|(_, rec)| rec)
                .fold(
                    0_isize,
                    |acc, rec| {
                        if rec.is_positive() { acc + 1 } else { acc - 1 }
                    },
                );
            assert_eq!(state_size, expected)
        }

        #[test]
        fn bag_union_ingredient_returns_correct_results() {
            let (mut u, l, r) = setup(DuplicateMode::BagUnion);

            let left_row = vec![1.into(), "a".into()];
            let right_row = vec![1.into(), "skipped".into(), "a".into()];
            assert_eq!(
                u.one_row(l, left_row.clone(), false),
                vec![left_row.clone()].into()
            );
            assert_eq!(
                u.one_row(l, left_row.clone(), false),
                vec![left_row.clone()].into()
            );
            assert_eq!(u.one_row(r, right_row.clone(), false), Default::default());
            assert_eq!(u.one_row(r, right_row.clone(), false), Default::default());
            assert_eq!(u.one_row(r, right_row, false), vec![left_row].into());
        }

        #[test]
        fn bag_union_passes_on_an_update_between_equal_values() {
            let (mut u, l, r) = setup(DuplicateMode::BagUnion);
            let ci = |s| DfValue::from_str_and_collation(s, Collation::Utf8AiCi);
            let left = |s| vec![1.into(), ci(s)];
            let right = |s| vec![1.into(), "skipped".into(), ci(s)];
            let (old, new) = ("cafe", "Café");
            let update = vec![Record::Negative(left(old)), Record::Positive(left(new))];

            assert_eq!(u.one_row(l, left(old), false), vec![left(old)].into());
            assert_eq!(u.one_row(r, right(old), false), Default::default());
            assert_eq!(u.one(l, update.clone(), false), update.clone().into());
            let right_update = vec![Record::Negative(right(old)), Record::Positive(right(new))];
            assert_eq!(u.one(r, right_update, false), update.into());
        }
    }
}
