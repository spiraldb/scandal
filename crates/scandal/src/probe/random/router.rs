//! Cluster-affinity `ProbeRouter` — the exact point-lookup dual of `Scan::splitter`.
//!
//! Routes incoming unsorted [`ProbeWave`]s across `N` stateful reader nodes (`NodeId(0..N)`) so
//! each node warms a disjoint subset of index/dictionary/data segments in its local [`crate::budget::S3FifoCache`],
//! while **bounded-load spillover** (`max_load_factor`) prevents hot-key skew from overloading a
//! single replica!

use std::ops::Range;

use vortex_array::scalar::Scalar;

use crate::kernel::SortOrder;

use super::batch::{CompositeKey, ProbeWave, RowAddress};

/// Cluster worker/reader node identifier (`0..num_nodes`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(pub u32);

/// Sub-wave routed to a single [`NodeId`], retaining `orig_request_indices` so the coordinator can
/// scatter node responses back into the caller's original wave order!
#[derive(Clone, Debug)]
pub struct RoutedSubWave {
    pub node: NodeId,
    pub orig_request_indices: Vec<u32>,
    pub wave: ProbeWave,
}

/// Partitioning strategy used by [`ProbeRouter`].
#[derive(Clone, Debug)]
pub enum ProbePartitioning {
    /// Contiguous global `_row_id` range partitions (`[(range, NodeId)]`).
    RowIdRanges(Vec<(Range<u64>, NodeId)>),
    /// Sorted primary-key upper-bound range partitions (`[(inclusive_max_key, NodeId)]`).
    KeyRanges {
        order: SortOrder,
        upper_bounds: Vec<(Scalar, NodeId)>,
    },
    /// Consistent jump-hash over `(file_idx, local_row / block_rows)` or `CompositeKey::routing_hash()`.
    ConsistentHash { row_block_size: u64 },
}

/// Cluster-affinity point-lookup router with optional bounded-load hot-key spillover.
#[derive(Clone, Debug)]
pub struct ProbeRouter {
    num_nodes: u32,
    partitioning: ProbePartitioning,
    /// Maximum load multiplier (`>= 1.0`, e.g. `1.25`) relative to ideal `ceil(wave_len / num_nodes)`.
    /// When `None`, routing is 100% strict-affinity without spillover.
    max_load_factor: Option<f64>,
}

impl ProbeRouter {
    /// Creates a consistent-hashing `ProbeRouter` across `num_nodes` (`row_block_size = 8_192` rows
    /// so nearby row IDs land on the same node and coalesce!).
    #[must_use]
    pub fn consistent_hash(num_nodes: u32) -> Self {
        Self {
            num_nodes: num_nodes.max(1),
            partitioning: ProbePartitioning::ConsistentHash {
                row_block_size: 8_192,
            },
            max_load_factor: None,
        }
    }

    /// Creates a `_row_id` range-partitioned `ProbeRouter`.
    #[must_use]
    pub fn row_id_ranges(num_nodes: u32, ranges: Vec<(Range<u64>, NodeId)>) -> Self {
        Self {
            num_nodes: num_nodes.max(1),
            partitioning: ProbePartitioning::RowIdRanges(ranges),
            max_load_factor: None,
        }
    }

    /// Creates a primary-key range-partitioned `ProbeRouter`.
    #[must_use]
    pub fn key_ranges(
        num_nodes: u32,
        order: SortOrder,
        upper_bounds: Vec<(Scalar, NodeId)>,
    ) -> Self {
        Self {
            num_nodes: num_nodes.max(1),
            partitioning: ProbePartitioning::KeyRanges {
                order,
                upper_bounds,
            },
            max_load_factor: None,
        }
    }

    /// Enables Google-style **Bounded-Load Consistent Hashing** (`max_load_factor >= 1.0`, e.g. `1.25`):
    /// deterministic home node is chosen first for cache affinity, spilling over to `(home + probe) % N`
    /// only when a skewed hot key exceeds `ceil((wave_len / N) * max_load_factor)`.
    #[must_use]
    pub fn with_bounded_load(mut self, max_load_factor: f64) -> Self {
        self.max_load_factor = Some(max_load_factor.max(1.0));
        self
    }

    /// Number of target cluster nodes.
    #[must_use]
    pub const fn num_nodes(&self) -> u32 {
        self.num_nodes
    }

    /// Computes the primary affinity [`NodeId`] for a physical [`RowAddress`].
    #[must_use]
    pub fn home_node_for_row(&self, addr: RowAddress) -> NodeId {
        match &self.partitioning {
            ProbePartitioning::RowIdRanges(ranges) => {
                for (r, node) in ranges {
                    if r.contains(&addr.local_row) {
                        return NodeId(node.0 % self.num_nodes);
                    }
                }
                let h = mix64((u64::from(addr.file_idx) << 48) ^ (addr.local_row / 8_192));
                NodeId(jump_consistent_hash(h, self.num_nodes))
            }
            ProbePartitioning::ConsistentHash { row_block_size } => {
                let blk = addr.local_row / (*row_block_size).max(1);
                let h = mix64((u64::from(addr.file_idx) << 48) ^ blk);
                NodeId(jump_consistent_hash(h, self.num_nodes))
            }
            ProbePartitioning::KeyRanges { .. } => {
                let h = mix64((u64::from(addr.file_idx) << 48) ^ (addr.local_row / 8_192));
                NodeId(jump_consistent_hash(h, self.num_nodes))
            }
        }
    }

    /// Computes the primary affinity [`NodeId`] for a logical [`CompositeKey`].
    #[must_use]
    pub fn home_node_for_key(&self, key: &CompositeKey) -> NodeId {
        match &self.partitioning {
            ProbePartitioning::KeyRanges {
                order,
                upper_bounds,
            } => {
                if let Some(first) = key.fields().first() {
                    for (ub, node) in upper_bounds {
                        if cmp_scalar_order(first, ub, *order).is_le() {
                            return NodeId(node.0 % self.num_nodes);
                        }
                    }
                    if let Some((_, last_node)) = upper_bounds.last() {
                        return NodeId(last_node.0 % self.num_nodes);
                    }
                }
                NodeId(jump_consistent_hash(key.routing_hash(), self.num_nodes))
            }
            _ => NodeId(jump_consistent_hash(key.routing_hash(), self.num_nodes)),
        }
    }

    /// Partitions `wave` into per-node [`RoutedSubWave`]s, preserving exact `orig_request_indices`
    /// and enforcing `max_load_factor` when configured.
    #[must_use]
    pub fn route_wave(&self, wave: &ProbeWave) -> Vec<RoutedSubWave> {
        let n = self.num_nodes as usize;
        let total = wave.len();
        if total == 0 {
            return Vec::new();
        }

        let cap_per_node = match self.max_load_factor {
            Some(factor) => {
                let avg = (total as f64) / (n as f64);
                #[allow(clippy::cast_possible_truncation)]
                let c = ((avg * factor).ceil() as usize).max(1);
                c
            }
            None => usize::MAX,
        };

        let mut loads = vec![0usize; n];
        let mut orig_idx_buckets: Vec<Vec<u32>> = vec![Vec::new(); n];

        match wave {
            ProbeWave::RowIds(addrs) => {
                let mut row_buckets: Vec<Vec<RowAddress>> = vec![Vec::new(); n];
                for (req_i, &addr) in addrs.iter().enumerate() {
                    let home = self.home_node_for_row(addr).0 as usize;
                    let chosen = pick_bounded_node(home, &mut loads, cap_per_node);
                    orig_idx_buckets[chosen].push(u32::try_from(req_i).unwrap_or(u32::MAX));
                    row_buckets[chosen].push(addr);
                }
                row_buckets
                    .into_iter()
                    .zip(orig_idx_buckets)
                    .enumerate()
                    .filter(|(_, (rows, _))| !rows.is_empty())
                    .map(|(nid, (rows, idxs))| RoutedSubWave {
                        node: NodeId(u32::try_from(nid).unwrap_or(0)),
                        orig_request_indices: idxs,
                        wave: ProbeWave::RowIds(rows),
                    })
                    .collect()
            }
            ProbeWave::Keys(keys) => {
                let mut key_buckets: Vec<Vec<CompositeKey>> = vec![Vec::new(); n];
                for (req_i, key) in keys.iter().enumerate() {
                    let home = self.home_node_for_key(key).0 as usize;
                    let chosen = pick_bounded_node(home, &mut loads, cap_per_node);
                    orig_idx_buckets[chosen].push(u32::try_from(req_i).unwrap_or(u32::MAX));
                    key_buckets[chosen].push(key.clone());
                }
                key_buckets
                    .into_iter()
                    .zip(orig_idx_buckets)
                    .enumerate()
                    .filter(|(_, (ks, _))| !ks.is_empty())
                    .map(|(nid, (ks, idxs))| RoutedSubWave {
                        node: NodeId(u32::try_from(nid).unwrap_or(0)),
                        orig_request_indices: idxs,
                        wave: ProbeWave::Keys(ks),
                    })
                    .collect()
            }
        }
    }
}

#[inline]
fn pick_bounded_node(home: usize, loads: &mut [usize], cap: usize) -> usize {
    let n = loads.len();
    for step in 0..n {
        let cand = (home + step) % n;
        if loads[cand] < cap {
            loads[cand] += 1;
            return cand;
        }
    }
    loads[home] += 1;
    home
}

#[inline]
fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Lamping & Veach O(ln N) Jump Consistent Hash: zero memory, monotonic minimal disruption.
#[inline]
fn jump_consistent_hash(mut key: u64, num_buckets: u32) -> u32 {
    let buckets = i64::from(num_buckets.max(1));
    let mut b: i64 = -1;
    let mut j: i64 = 0;
    while j < buckets {
        b = j;
        key = key.wrapping_mul(2_862_933_555_777_941_757).wrapping_add(1);
        let denom = ((key >> 33) + 1) as f64;
        #[allow(clippy::cast_possible_truncation)]
        {
            j = (((b + 1) as f64) * ((1_i64 << 31) as f64) / denom) as i64;
        }
    }
    u32::try_from(b.max(0)).unwrap_or(0)
}

fn cmp_scalar_order(a: &Scalar, b: &Scalar, order: SortOrder) -> std::cmp::Ordering {
    if let (Some(pa), Some(pb)) = (a.as_primitive_opt(), b.as_primitive_opt())
        && let (Some(va), Some(vb)) = (pa.pvalue(), pb.pvalue())
    {
        use vortex_array::scalar::PValue;
        match (va, vb) {
            (PValue::I64(x), PValue::I64(y)) => return order.cmp_ord(&x, &y),
            (PValue::I32(x), PValue::I32(y)) => return order.cmp_ord(&x, &y),
            (PValue::U64(x), PValue::U64(y)) => return order.cmp_ord(&x, &y),
            (PValue::U32(x), PValue::U32(y)) => return order.cmp_ord(&x, &y),
            (PValue::F64(x), PValue::F64(y)) => return order.cmp_f64_order(x, y),
            (PValue::F32(x), PValue::F32(y)) => {
                return order.cmp_f64_order(f64::from(x), f64::from(y));
            }
            _ => {}
        }
    }
    if let (Some(ua), Some(ub)) = (a.as_utf8_opt(), b.as_utf8_opt())
        && let (Some(sa), Some(sb)) = (ua.value(), ub.value())
    {
        return order.cmp_ord(&sa.as_bytes(), &sb.as_bytes());
    }
    a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)
}
