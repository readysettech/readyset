use std::borrow::{Borrow, Cow};
use std::collections::{BTreeMap, HashMap, HashSet, btree_map};
use std::hash::Hash;
use std::{fmt, iter, ops};

use itertools::Either;
use readyset_client::KeyComparison;
use readyset_client::internal::LocalNodeIndex;
use serde::{Deserialize, Serialize};
use vec1::Vec1;

use super::{RemappedKeys, ReplayConstants, TriggerEndpoint};
use crate::NodeMap;
use crate::prelude::*;

/// Information about the subset of a replay path that is relevant to a particular domain.
///
/// For more information about replay paths, see the [docs page][]
///
/// [docs page]: http://docs/dataflow/replay_paths.html
#[derive(Debug, Serialize, Deserialize)]
pub struct ReplayPath {
    pub(super) source: Option<LocalNodeIndex>,
    /// Partial index (if any) at the *destination* of this replay path (the last node in the path).
    /// For extended replay paths with multiple downstream indices sharing the same upstream index,
    /// this tracks which specific downstream index this path is for.
    pub(super) destination_index: Option<Index>,
    /// Partial index (if any) at the *target* of this replay path.
    pub(super) target_index: Option<Index>,
    /// The nodes in the replay path.
    pub(super) path: Vec1<ReplayPathSegment>,
    pub(super) notify_done: bool,
    pub(super) trigger: TriggerEndpoint,
    /// The constants the source puts in front of each key, if it is a base table followed by a
    /// filter node with constants
    pub(super) constants: Option<ReplayConstants>,
}

impl fmt::Display for ReplayPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ReplayPath {{ source: {:?}, destination_index: {:?}, target_index: {:?}, path: {:?}, notify_done: {:?}, trigger: {:?}, constants: {:?} }}",
            self.source,
            self.destination_index,
            self.target_index,
            self.path,
            self.notify_done,
            self.trigger,
            self.constants.as_ref().map(ToString::to_string)
        )
    }
}

impl ReplayPath {
    /// Return a reference to the last [`ReplayPathSegment`] of this replay path
    pub(crate) fn last_segment(&self) -> &ReplayPathSegment {
        self.path.last()
    }

    /// If the target of this replay path is in this domain, return the node index of that target
    pub(crate) fn target_node(&self) -> Option<LocalNodeIndex> {
        self.path
            .iter()
            .find(|segment| segment.is_target)
            .map(|segment| segment.node)
            .or(self.source)
    }
}

/// Wrapper containing all information needed to convert a ReplayPath to ReplayPathInfo
///
/// Bundles domain index, tag, and the replay path itself to enable conversion to the
/// client-facing ReplayPathInfo type.
pub struct ReplayPathWithContext {
    pub domain_idx: crate::DomainIndex,
    pub tag: Tag,
    pub path: ReplayPath,
}

impl From<ReplayPathWithContext> for readyset_client::replay_path::ReplayPathInfo {
    fn from(ctx: ReplayPathWithContext) -> Self {
        let path_segments: Vec<String> = ctx.path.path.iter().map(|seg| seg.to_string()).collect();

        Self {
            domain: ctx.domain_idx.index() as u32,
            tag: ctx.tag.into(),
            source: ctx.path.source.map(|n| n.id() as u32),
            destination_index: ctx.path.destination_index.as_ref().map(|i| i.to_string()),
            target_index: ctx.path.target_index.as_ref().map(|i| i.to_string()),
            path_segments,
            trigger_type: ctx.path.trigger.to_string(),
            trigger_index: ctx.path.trigger.trigger_index(),
            trigger_source_options: ctx.path.trigger.trigger_source_options(),
            constants: ctx.path.constants.as_ref().map(ToString::to_string),
        }
    }
}

/// Newtype wrapper for [`LocalNodeIndex`] explicitly signifying that it is the *destination* (the
/// last node) of a replay path.
///
/// Used to avoid mixing up argument order when specifying both the target and the destination of a
/// replay path adjacent to each other in a function
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Destination(pub(crate) LocalNodeIndex);

/// Newtype wrapper for [`LocalNodeIndex`] explicitly signifying that it is the *target* of a replay
/// path.
///
/// Used to avoid mixing up argument order when specifying both the target and the destination of a
/// replay path adjacent to each other in a function
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Target(pub(crate) LocalNodeIndex);

/// Information required to add a new replay path to the set of replay paths.
///
/// Used primarily as a temporary data struct to avoid an unwieldy argument list in
/// [`ReplayPaths::insert`]
pub(super) struct ReplayPathSpec {
    pub(super) tag: Tag,
    pub(super) source: Option<LocalNodeIndex>,
    pub(super) source_index: Option<Index>,
    pub(super) path: Vec1<ReplayPathSegment>,
    pub(super) notify_done: bool,
    pub(super) trigger: TriggerEndpoint,
    pub(super) constants: Option<ReplayConstants>,
}

/// Information about the source of some generated columns in a node
#[derive(Debug)]
struct GeneratedColumns {
    /// The downstream tag for a replay path which will attempt to query an index on these
    /// generated columns
    downstream_tag: Tag,
}

/// Data structure containing all the information about the replay paths that go through a single
/// domain. This struct contains multiple ways of efficiently resolving replay paths, including
/// looking them up by the index they can fill, and by the [`Tag`] which uniquely identifies them
///
/// In addition, this data structure tracks the set of nodes in a domain which contain [generated
/// columns][], and which tags will attempt to perform replays into those generated columns
///
/// For more information about replay paths, see the [docs page][]
///
/// [generated columns]: readyset_dataflow::processing::ColumnSource::GeneratedFromColumns
/// [docs page]: http://docs/dataflow/replay_paths.html
#[derive(Debug, Default)]
pub(super) struct ReplayPaths {
    /// Map of replay paths by tag
    by_tag: BTreeMap<Tag, ReplayPath>,

    /// Map from destination nodes of replay paths, to *target* nodes of replay paths, to indexes,
    /// to tags for those replay paths.
    ///
    /// The target of a replay path will almost always be the same as the destination, except in
    /// the case of *extended* replay paths. See [the docs section on straddled
    /// joins][straddled-joins] for more information about extended replay paths
    ///
    /// [straddled-joins]: http://docs/dataflow/replay_paths.html#straddled-joins
    by_dst: NodeMap<NodeMap<HashMap<Index, HashSet<Tag>>>>,

    /// Map from nodes, to columns which are "generated" by that node, meaning those columns do not
    /// appear unchanged in exactly one of that node's parents, to information about the source of
    /// those generated columns.
    ///
    /// If a node's columns appear as a key of this map, then misses on those columns require the
    /// use of [`Ingredient::handle_upquery`]
    generated_columns: NodeMap<HashMap<Vec<usize>, Vec<GeneratedColumns>>>,
}

impl ReplayPaths {
    /// Look up the replay path with the given tag in the set of replay paths, and return a
    /// reference to it if it exists.
    pub(super) fn get(&self, tag: Tag) -> Option<&ReplayPath> {
        self.by_tag.get(&tag)
    }

    /// Look up the replay path with the given tag in the set of replay paths, and return a
    /// mutable reference to it if it exists.
    pub(super) fn get_mut(&mut self, tag: Tag) -> Option<&mut ReplayPath> {
        self.by_tag.get_mut(&tag)
    }

    /// Look up the list of tags, if any, identifying replay paths targeting the given index in
    /// the given target node, and destined for the given destination node.
    ///
    /// The target of a replay path will almost always be the same as the destination, except in the
    /// case of *extended* replay paths. See [the docs section on straddled joins][straddled-joins]
    /// for more information about extended replay paths
    ///
    /// [straddled-joins]: http://docs/dataflow/replay_paths.html#straddled-joins
    pub(super) fn tags_for_index(
        &self,
        Destination(destination): Destination,
        Target(target): Target,
        index: &Index,
    ) -> Option<&HashSet<Tag>> {
        let indexes = self.by_dst.get(destination)?.get(target)?;
        indexes.get(index).or_else(|| {
            // we might be doing what is effectively a point lookup into a BTree index if we do
            // a lookup of a double-ended range where both ends are inclusive bounds of the same
            // value - if that happens, we still need to resolve the tag for the BTree index,
            // not the Hash index.
            if index.index_type == IndexType::HashMap {
                indexes.get(&Index::new(IndexType::BTreeMap, index.columns.clone()))
            } else {
                None
            }
        })
    }

    /// Return a list of all downstream paths and keys which "depend on" the given keys in the given
    /// index, and hence need to be evicted after those keys are evicted.
    pub(super) fn downstream_dependent_paths<'a>(
        &'a self,
        node: LocalNodeIndex,
        index: &'a Index,
        keys: &'a [KeyComparison],
        remapped_keys: &mut RemappedKeys,
    ) -> Vec<(Tag, &'a ReplayPath, Cow<'a, [KeyComparison]>)> {
        // TODO: this is a linear walk of replay paths -- we should make that not linear
        self.by_tag
            .iter()
            .filter(move |(_, path)| path.source == Some(node))
            .flat_map(move |(tag, path)| {
                match &path.trigger {
                    TriggerEndpoint::Local(key) | TriggerEndpoint::Start(key) => {
                        let downstream_keys = {
                            // The generated columns belong to the same node that holds the source
                            // columns (e.g. Paginate). The replay path's source is keyed on the
                            // generated columns, so the keys must be remapped first.
                            if key != index && self.columns_are_generated(node, &key.columns) {
                                let result = remapped_keys.remove(
                                    node,
                                    &key.columns,
                                    node,
                                    &index.columns,
                                    keys,
                                );
                                if result.is_some() {
                                    tracing::trace!(
                                        ?tag,
                                        ?node,
                                        ?index,
                                        target_node = ?path.last_segment().node,
                                        num_remapped = result.as_ref().map(|v| v.len()),
                                        "found remapped keys for eviction from the same node holding the source columns"
                                    );
                                }
                                result
                            } else if let Some(destination_index) = &path.destination_index
                                && self.columns_are_generated(
                                    path.last_segment().node,
                                    &destination_index.columns,
                                )
                            {
                                let result = remapped_keys.remove(
                                    path.last_segment().node, // The node with generated columns (join)
                                    &destination_index.columns,
                                    node,           // The source node we're evicting from
                                    &index.columns, // The columns we're evicting from in the source
                                    keys,           // The keys being evicted
                                );
                                if result.is_some() {
                                    tracing::trace!(
                                        ?tag,
                                        ?node,
                                        ?index,
                                        destination_index = ?destination_index,
                                        target_node = ?path.last_segment().node,
                                        num_remapped = result.as_ref().map(|v| v.len()),
                                        "found remapped keys for eviction"
                                    );
                                }
                                result
                            } else {
                                None
                            }
                        };

                        if let Some(downstream) = downstream_keys {
                            // CRITICAL: Use the ORIGINAL path (which either ends at a straddled join, or starts with the evicted Paginate node), but with the REMAPPED keys!
                            Either::Left(iter::once((*tag, path, Cow::Owned(downstream))))
                        } else if key == index {
                            // TODO: what if the key is the same, but with the columns in another
                            // order?
                            Either::Right(Either::Left(iter::once((
                                *tag,
                                path,
                                Cow::Borrowed(keys),
                            ))))
                        } else {
                            Either::Right(Either::Right(iter::empty()))
                        }
                    }
                    _ => Either::Right(Either::Right(iter::empty())),
                }
            })
            .collect()
    }

    /// If the given set of columns in the given node are generated, return the tag for the replay
    /// path with those columns at its source.
    pub(super) fn tags_for_generated_columns<Q>(
        &self,
        node: LocalNodeIndex,
        cols: &Q,
    ) -> Option<Vec<Tag>>
    where
        Vec<usize>: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        self.generated_columns
            .get(node)?
            .get(cols)
            .map(|gcs| gcs.iter().map(|gc| gc.downstream_tag).collect())
    }

    /// Are the given columns in the given node generated?
    pub(super) fn columns_are_generated<Q>(&self, node: LocalNodeIndex, columns: &Q) -> bool
    where
        Vec<usize>: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        self.generated_columns
            .get(node)
            .is_some_and(|by_cols| by_cols.contains_key(columns))
    }

    /// Whether a replay path fills `index` in `node`, that is, ends at that index.
    pub(super) fn fills(&self, node: LocalNodeIndex, index: &Index) -> bool {
        self.by_tag.values().any(|rp| {
            let destination = rp.last_segment();
            destination.node == node && destination.partial_index.as_ref() == Some(index)
        })
    }

    /// Return a list of all replay paths that pass through `from` into `node`, represented as the
    /// tag for the replay path, and the set of columns in the `node` which that replay path fills
    pub(super) fn paths_through(&self, node: &Node, from: NodeIndex) -> Vec<(Tag, Vec<usize>)> {
        // TODO: this is a linear walk of replay paths -- we should make that not linear
        self.by_tag
            .iter()
            .filter_map(|(&tag, rp)| {
                rp.path
                    .iter()
                    .find(|segment| segment.node == node.local_addr())
                    .and_then(|segment| segment.partial_index.as_ref())
                    .and_then(|index| {
                        // we need to find the *input* columns that produce that output.
                        //
                        // the key resolves as a whole, as it did when the path was planned, so
                        // a join column goes with the rest of the key to the parent the path's
                        // replays go through. if that parent is not the ancestor we got the
                        // update from, we don't need to issue an eviction for that path: its
                        // replays never went through that side, so the miss there cannot have
                        // dropped anything the path's downstream keys hold.
                        match node.column_source(&index.columns) {
                            ColumnSource::ExactCopy(ColumnRef {
                                node: parent,
                                columns,
                            }) if parent == from => Some(columns),
                            _ => None,
                        }
                    })
                    .map(move |k| (tag, k))
            })
            .collect()
    }

    /// Insert a new replay path into this set of replay paths
    pub(super) fn insert(&mut self, path: ReplayPathSpec) -> ReadySetResult<()> {
        let ReplayPathSpec {
            tag,
            source,
            source_index,
            path,
            notify_done,
            trigger,
            constants,
        } = path;

        let target_index = if let TriggerEndpoint::End { .. } | TriggerEndpoint::Local(..) = trigger
        {
            let (target_node, target_index) =
                if let Some(target_segment) = path.iter().find(|segment| segment.is_target) {
                    (
                        target_segment.node,
                        target_segment.partial_index.clone().unwrap(),
                    )
                } else {
                    (
                        source.ok_or_else(|| {
                            internal_err!("Path without target must have source in the same domain")
                        })?,
                        source_index.ok_or_else(|| {
                            // I think?
                            internal_err!("Partial replay path must have an index at the source")
                        })?,
                    )
                };

            self.by_dst
                .entry(path.last().node)
                .or_default()
                .entry(target_node)
                .or_default()
                .entry(target_index.clone())
                .or_default()
                .insert(tag);

            Some(target_index)
        } else {
            None
        };

        // Get the destination index from the last segment of the path
        let destination_index = path.last().partial_index.clone();

        self.by_tag.insert(
            tag,
            ReplayPath {
                source,
                destination_index,
                target_index,
                path,
                notify_done,
                trigger,
                constants,
            },
        );

        Ok(())
    }

    /// Record that a given set of columns are generated by a node, and that a particular tag is
    /// going to want to perform replays sourced at those columns
    pub(super) fn insert_generated_columns(
        &mut self,
        node: LocalNodeIndex,
        columns: Vec<usize>,
        tag: Tag,
    ) {
        self.generated_columns
            .entry(node)
            .or_default()
            .entry(columns)
            .or_default()
            .push(GeneratedColumns {
                downstream_tag: tag,
            });
    }
}

impl ops::Index<Tag> for ReplayPaths {
    type Output = ReplayPath;

    fn index(&self, tag: Tag) -> &Self::Output {
        &self.by_tag[&tag]
    }
}

impl<'a> IntoIterator for &'a ReplayPaths {
    type Item = (&'a Tag, &'a ReplayPath);

    type IntoIter = btree_map::Iter<'a, Tag, ReplayPath>;

    fn into_iter(self) -> Self::IntoIter {
        self.by_tag.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops;
    use crate::ops::Side;
    use crate::ops::join::{Join, JoinType};

    /// A replay path that fills `columns` of `node` and ends there.
    fn path_filling(tag: u32, node: LocalNodeIndex, columns: Vec<usize>) -> ReplayPathSpec {
        ReplayPathSpec {
            tag: Tag::new(tag),
            source: Some(LocalNodeIndex::make(0)),
            source_index: Some(Index::hash_map(columns.clone())),
            path: vec1![ReplayPathSegment {
                node,
                force_tag_to: None,
                partial_index: Some(Index::hash_map(columns.clone())),
                is_target: true
            }],
            notify_done: false,
            trigger: TriggerEndpoint::Local(Index::hash_map(columns)),
            constants: None,
        }
    }

    /// A key resolves into the parent its replays go to, so only writes and evictions from that
    /// parent reach it. The join emits its join column from the left.
    #[test]
    fn paths_through_a_join_resolve_a_key_into_the_parent_its_replays_go_to() {
        let mut g = ops::test::MockGraph::new();
        let l = g.add_base("left", &["l0", "l1"]);
        let r = g.add_base("right", &["r0", "r1", "r2"]);
        let join = Join::new(
            l.as_global(),
            r.as_global(),
            JoinType::Inner,
            vec![(1, 2)],
            vec![(Side::Left, 1), (Side::Right, 1)],
            false,
            None,
        );
        g.set_op("join", &["j0", "j1"], join, false);
        let node = g.node();
        let mut paths = ReplayPaths::default();
        // The join column beside a column only the right has: replays go to the right.
        paths
            .insert(path_filling(1, node.local_addr(), vec![1, 0]))
            .unwrap();
        // The join column alone: replays go to the left, which emits it.
        paths
            .insert(path_filling(2, node.local_addr(), vec![0]))
            .unwrap();

        assert_eq!(
            paths.paths_through(&node, r.as_global()),
            vec![(Tag::new(1), vec![1, 2])]
        );
        assert_eq!(
            paths.paths_through(&node, l.as_global()),
            vec![(Tag::new(2), vec![1])]
        );
    }

    #[test]
    fn insert_then_resolve_single_path() {
        let mut paths = ReplayPaths::default();
        paths
            .insert(ReplayPathSpec {
                tag: Tag::new(1),
                source: Some(LocalNodeIndex::make(0)),
                source_index: Some(Index::hash_map(vec![0])),
                path: vec1![ReplayPathSegment {
                    node: LocalNodeIndex::make(1),
                    force_tag_to: None,
                    partial_index: Some(Index::hash_map(vec![0])),
                    is_target: true
                }],
                notify_done: false,
                trigger: TriggerEndpoint::Local(Index::hash_map(vec![0])),
                constants: None,
            })
            .unwrap();

        let resolved_tags = paths.tags_for_index(
            Destination(LocalNodeIndex::make(1)),
            Target(LocalNodeIndex::make(1)),
            &Index::hash_map(vec![0]),
        );

        assert_eq!(resolved_tags, Some(&HashSet::from([Tag::new(1)])));
    }

    #[test]
    fn insert_then_resolve_extended_path() {
        let mut paths = ReplayPaths::default();
        paths
            .insert(ReplayPathSpec {
                tag: Tag::new(1),
                source: Some(LocalNodeIndex::make(0)),
                source_index: Some(Index::hash_map(vec![0])),
                path: vec1![ReplayPathSegment {
                    node: LocalNodeIndex::make(1),
                    force_tag_to: None,
                    partial_index: Some(Index::hash_map(vec![1, 2])),
                    is_target: false
                }],
                notify_done: false,
                trigger: TriggerEndpoint::Local(Index::hash_map(vec![0])),
                constants: None,
            })
            .unwrap();

        let resolved_tags = paths.tags_for_index(
            Destination(LocalNodeIndex::make(1)),
            Target(LocalNodeIndex::make(0)),
            &Index::hash_map(vec![0]),
        );

        assert_eq!(resolved_tags, Some(&HashSet::from([Tag::new(1)])));
    }
}
