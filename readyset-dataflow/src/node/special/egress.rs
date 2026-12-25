use std::collections::HashMap;

use metrics::counter;
use readyset_errors::{ReadySetResult, internal_err};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;

use crate::node::special::packet_filter::PacketFilter;
use crate::prelude::*;

#[derive(Serialize, Deserialize, Hash, PartialEq, Eq, Clone, Copy)]
struct EgressTxKey {
    node: NodeIndex,
    local: LocalNodeIndex,
    domain_index: DomainIndex,
    shard: usize,
}

#[derive(Serialize, Deserialize)]
pub struct EgressTx {
    node: NodeIndex,
    local: LocalNodeIndex,
    domain_index: DomainIndex,
    shard: usize,
}

impl EgressTx {
    pub fn new(
        node: NodeIndex,
        local: LocalNodeIndex,
        domain_index: DomainIndex,
        shard: usize,
    ) -> Self {
        Self {
            node,
            local,
            domain_index,
            shard,
        }
    }

    fn key(&self) -> EgressTxKey {
        EgressTxKey {
            node: self.node,
            local: self.local,
            domain_index: self.domain_index,
            shard: self.shard,
        }
    }

    fn inc_sent(&mut self) {
        counter!(metric::EGRESS_NODE_SENT_PACKETS).increment(1);
    }

    fn inc_dropped(&mut self) {
        counter!(metric::EGRESS_NODE_DROPPED_PACKETS).increment(1);
    }
}

#[serde_as]
#[derive(Serialize, Deserialize, Default)]
pub struct Egress {
    #[serde_as(as = "Vec<(_, _)>")]
    txs: HashMap<EgressTxKey, EgressTx>,
    #[serde_as(as = "Vec<(_, _)>")]
    tags: HashMap<Tag, NodeIndex>,
    packet_filter: PacketFilter,
}

impl Clone for Egress {
    fn clone(&self) -> Self {
        assert!(self.txs.is_empty());

        Self {
            txs: Default::default(),
            tags: self.tags.clone(),
            packet_filter: self.packet_filter.clone(),
        }
    }
}

impl Egress {
    pub fn add_tx(&mut self, tx: EgressTx) {
        self.txs.insert(tx.key(), tx);
    }

    /// Stop sending to the ingress `node`. Keep its replay tags, because a replay that is already
    /// running can still reach this egress, and a replay with an unknown tag is an error.
    pub fn remove_tx(&mut self, node: NodeIndex) {
        self.txs.retain(|key, _| key.node != node);
        self.packet_filter.remove(node);
    }

    pub fn add_for_filtering(&mut self, target: NodeIndex) {
        self.packet_filter.add_for_filtering(target);
    }

    pub fn add_tag(&mut self, tag: Tag, dst: NodeIndex) {
        self.tags.insert(tag, dst);
    }

    /// Sends a write barrier to every node this egress feeds.
    pub fn send_write_barrier(&self, output: &mut dyn Executor) {
        for tx in self.txs.values() {
            let node = tx.local;
            let barrier = WriteBarrier {
                node,
                barrier: None,
            };
            output.send(tx.domain_index, Packet::WriteBarrier(barrier));
        }
    }

    /// Send `message` to the nodes that this egress feeds. Always consume the message, even if
    /// there are no such nodes.
    pub fn process(
        &mut self,
        message: &mut Option<Packet>,
        keyed_by: Option<&[usize]>,
        shard: usize,
        output: &mut dyn Executor,
    ) -> ReadySetResult<()> {
        let Self {
            txs,
            tags,
            packet_filter,
        } = self;

        // send any queued updates to all external children
        let ntxs = txs.len();

        // we need to find the ingress node following this egress according to the path
        // with replay.tag, and then forward this message only on the channel corresponding
        // to that ingress node.
        let replay_to = message
            .as_ref()
            .unwrap()
            .tag()
            .map(|tag| {
                tags.get(&tag).cloned().ok_or_else(|| {
                    internal_err!("egress node told about replay message, but not on replay path")
                })
            })
            .transpose()?;

        for (txi, ref mut tx) in txs.values_mut().enumerate() {
            let mut take = txi + 1 == ntxs;
            if let Some(replay_to) = replay_to.as_ref() {
                if *replay_to == tx.node {
                    take = true;
                } else {
                    continue;
                }
            }

            // Avoid cloning if this is last send
            let mut m = if take {
                message.take().unwrap()
            } else {
                // we know this is a data (not a replay)
                // because, a replay will force a take
                message.as_ref().cloned().unwrap()
            };

            // src is usually ignored and overwritten by ingress
            // *except* if the ingress is marked as a shard merger
            // in which case it wants to know about the shard
            m.link_mut().src = LocalNodeIndex::make(shard as u32);
            m.link_mut().dst = tx.local;

            // Take the packet through the filter. The filter will make any necessary modifications
            // to the packet to be sent, and tell us if we should send the packet or drop it.
            if !packet_filter.process(&mut m, keyed_by, tx.node)? {
                tx.inc_dropped();
                continue;
            }
            tx.inc_sent();

            output.send(tx.domain_index, m);
            if take {
                break;
            }
        }
        *message = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::payload::Eviction;

    fn send(egress: &mut Egress, tag: u32) -> Vec<DomainIndex> {
        let mut message = Some(Packet::Evict(Evict {
            req: Eviction::Keys {
                link: Link::new(LocalNodeIndex::make(0), LocalNodeIndex::make(0)),
                tag: Tag::new(tag),
                keys: vec![],
            },
            barrier: None,
        }));
        let mut out = Outboxes::new();
        egress.process(&mut message, None, 0, &mut out).unwrap();
        assert_eq!(message, None);
        out.take_messages().into_iter().map(|(d, _)| d).collect()
    }

    #[test]
    fn removed_tx_receives_nothing() {
        let (kept, removed) = (NodeIndex::new(1), NodeIndex::new(2));
        let mut egress = Egress::default();
        for node in [kept, removed] {
            let domain = DomainIndex::new(node.index());
            egress.add_tx(EgressTx::new(node, LocalNodeIndex::make(0), domain, 0));
            egress.add_tag(Tag::new(node.index() as u32), node);
        }

        egress.remove_tx(removed);
        assert_eq!(send(&mut egress, 1), [DomainIndex::new(1)]);
        assert_eq!(send(&mut egress, 2), []);

        egress.remove_tx(kept);
        assert_eq!(send(&mut egress, 1), []);
    }
}
