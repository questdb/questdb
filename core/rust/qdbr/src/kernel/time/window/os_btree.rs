/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

//! Order-statistic B+ tree over `(u64, multiplicity)` pairs backed by `QdbAllocator`.
//!
//! Powers sliding-window exact percentiles (`PERCENTILE_CONT`, `PERCENTILE_DISC`, `MEDIAN`)
//! and sliding-window approximate percentiles (`APPROX_PERCENTILE`, `APPROX_MEDIAN`) in
//! `O(log W)` per insert, remove, rank query, and non-mutating prevailing-row query.
//!
//! Nodes live in flat `AcVec` arenas with intrusive free lists, so steady-state sliding windows
//! recycle freed nodes with zero allocations and `remove` is completely infallible.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use std::simd::cmp::SimdPartialOrd;
use std::simd::u64x8;

/// Maximum entries per leaf and maximum children per internal node.
const MAX_LEN: usize = 16;
/// Minimum entries per non-root leaf and minimum children per non-root internal node.
const MIN_LEN: usize = MAX_LEN / 2;
/// Sentinel index for an empty tree or end of an intrusive free list.
const NONE: u32 = u32::MAX;
/// Maximum supported height (`8^16 > 2^48` distinct keys).
const MAX_HEIGHT: usize = 16;

#[derive(Copy, Clone)]
struct Leaf {
    len: u16,
    keys: [u64; MAX_LEN],
    counts: [u64; MAX_LEN],
}

impl Leaf {
    const EMPTY: Self = Self { len: 0, keys: [0; MAX_LEN], counts: [0; MAX_LEN] };

    #[inline(always)]
    fn total(&self) -> u64 {
        let len = self.len as usize;
        let mut sum = 0u64;
        for &c in &self.counts[..len] {
            sum += c;
        }
        sum
    }

    #[inline(always)]
    fn max_key(&self) -> u64 {
        debug_assert!(self.len > 0);
        self.keys[self.len as usize - 1]
    }
}

#[derive(Copy, Clone)]
struct Internal {
    len: u16,
    children: [u32; MAX_LEN],
    max_keys: [u64; MAX_LEN],
    totals: [u64; MAX_LEN],
}

impl Internal {
    const EMPTY: Self = Self {
        len: 0,
        children: [NONE; MAX_LEN],
        max_keys: [0; MAX_LEN],
        totals: [0; MAX_LEN],
    };

    #[inline(always)]
    fn total(&self) -> u64 {
        let len = self.len as usize;
        let mut sum = 0u64;
        for &t in &self.totals[..len] {
            sum += t;
        }
        sum
    }

    #[inline(always)]
    fn max_key(&self) -> u64 {
        debug_assert!(self.len > 0);
        self.max_keys[self.len as usize - 1]
    }
}

/// Returns the index of the first key in `keys[..len]` that is `>= key`, or `len` if all keys
/// are strictly less than `key`.
///
/// Must only be called from inside a [`SimdTask::run`].
#[inline(always)]
fn lower_bound_16_simd(keys: &[u64; MAX_LEN], len: usize, key: u64) -> usize {
    let target = u64x8::splat(key);
    let lo = u64x8::from_slice(&keys[0..8]).simd_lt(target).to_bitmask() as u32;
    let hi = u64x8::from_slice(&keys[8..16]).simd_lt(target).to_bitmask() as u32;
    let valid_mask = (1u32 << len) - 1;
    ((lo | (hi << 8)) & valid_mask).count_ones() as usize
}

struct CountLessThan<'a> {
    leaves: &'a [Leaf],
    internals: &'a [Internal],
    root: u32,
    height: u8,
    key: u64,
}

impl SimdTask for CountLessThan<'_> {
    type Output = u64;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> u64 {
        let Self { leaves, internals, mut root, height, key } = self;
        let mut acc = 0u64;
        for _ in 0..height {
            let internal = &internals[root as usize];
            let len = internal.len as usize;
            let idx = lower_bound_16_simd(&internal.max_keys, len, key);
            for &t in &internal.totals[..idx] {
                acc += t;
            }
            if idx == len {
                return acc;
            }
            root = internal.children[idx];
        }
        let leaf = &leaves[root as usize];
        let len = leaf.len as usize;
        let idx = lower_bound_16_simd(&leaf.keys, len, key);
        for &c in &leaf.counts[..idx] {
            acc += c;
        }
        acc
    }
}

struct InsertPath {
    path: [(u32, usize); MAX_HEIGHT],
    leaf_idx: u32,
    len: usize,
    pos: usize,
    is_existing: bool,
}

struct FindInsertPath<'a> {
    leaves: &'a [Leaf],
    internals: &'a [Internal],
    root: u32,
    height: usize,
    key: u64,
}

impl SimdTask for FindInsertPath<'_> {
    type Output = InsertPath;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> InsertPath {
        let Self { leaves, internals, root, height, key } = self;
        let mut path = [(0u32, 0usize); MAX_HEIGHT];
        let mut node = root;
        for level in (0..height).rev() {
            let internal = &internals[node as usize];
            let len = internal.len as usize;
            let idx = lower_bound_16_simd(&internal.max_keys, len, key);
            let slot = idx.min(len - 1);
            path[level] = (node, slot);
            node = internal.children[slot];
        }
        let leaf = &leaves[node as usize];
        let len = leaf.len as usize;
        let pos = lower_bound_16_simd(&leaf.keys, len, key);
        let is_existing = pos < len && leaf.keys[pos] == key;
        InsertPath { path, leaf_idx: node, len, pos, is_existing }
    }
}

struct RemovePath {
    path: [(u32, usize); MAX_HEIGHT],
    leaf_idx: u32,
    pos: usize,
}

struct FindRemovePath<'a> {
    leaves: &'a [Leaf],
    internals: &'a [Internal],
    root: u32,
    height: usize,
    key: u64,
}

impl SimdTask for FindRemovePath<'_> {
    type Output = Option<RemovePath>;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> Option<RemovePath> {
        let Self { leaves, internals, root, height, key } = self;
        let mut path = [(0u32, 0usize); MAX_HEIGHT];
        let mut node = root;
        for level in (0..height).rev() {
            let internal = &internals[node as usize];
            let len = internal.len as usize;
            let slot = lower_bound_16_simd(&internal.max_keys, len, key);
            if slot == len {
                return None;
            }
            path[level] = (node, slot);
            node = internal.children[slot];
        }
        let leaf = &leaves[node as usize];
        let len = leaf.len as usize;
        let pos = lower_bound_16_simd(&leaf.keys, len, key);
        if pos == len || leaf.keys[pos] != key {
            return None;
        }
        Some(RemovePath { path, leaf_idx: node, pos })
    }
}

/// Dynamic multiset of `u64` keys supporting `O(log K)` insert, remove, `min_key`, `max_key`,
/// `kth`, and `count_less_than` queries.
pub(crate) struct OsBTree {
    leaves: AcVec<Leaf>,
    internals: AcVec<Internal>,
    free_leaf: u32,
    free_internal: u32,
    root: u32,
    height: u8,
    total: u64,
    distinct: usize,
    tier: Tier,
}

impl Renew for OsBTree {
    fn renew(&mut self, excess: &mut Excess) {
        self.clear();
        let Self { leaves, internals, .. } = self;
        renew_all(&mut [leaves, internals], excess);
    }
}

impl OsBTree {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            leaves: AcVec::new_in(allocator.clone()),
            internals: AcVec::new_in(allocator.clone()),
            free_leaf: NONE,
            free_internal: NONE,
            root: NONE,
            height: 0,
            total: 0,
            distinct: 0,
            tier: Tier::detect(),
        }
    }

    #[cfg(test)]
    pub fn with_tier(allocator: &QdbAllocator, tier: Tier) -> Self {
        Self { tier, ..Self::new(allocator) }
    }

    #[inline(always)]
    pub fn total(&self) -> u64 {
        self.total
    }

    #[cfg(test)]
    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.total == 0
    }

    #[cfg(test)]
    pub fn distinct(&self) -> usize {
        self.distinct
    }

    pub fn allocated_bytes(&self) -> usize {
        self.leaves
            .capacity()
            .saturating_mul(size_of::<Leaf>())
            .saturating_add(
                self.internals
                    .capacity()
                    .saturating_mul(size_of::<Internal>()),
            )
    }

    /// Removes all elements while keeping arena capacity for reuse.
    pub fn clear(&mut self) {
        self.leaves.clear();
        self.internals.clear();
        self.free_leaf = NONE;
        self.free_internal = NONE;
        self.root = NONE;
        self.height = 0;
        self.total = 0;
        self.distinct = 0;
    }

    /// Releases arena backing memory when capacity exceeds `max_bytes`.
    pub fn trim(&mut self, max_bytes: usize) {
        self.clear();
        if self.allocated_bytes() > max_bytes {
            let alloc = self.leaves.allocator().clone();
            self.leaves = AcVec::new_in(alloc.clone());
            self.internals = AcVec::new_in(alloc);
        }
    }

    /// Minimum key currently in the tree, or `None` when empty.
    #[inline]
    pub fn min_key(&self) -> Option<u64> {
        if self.root == NONE {
            return None;
        }
        let mut node = self.root;
        for _ in 0..self.height {
            node = self.internals[node as usize].children[0];
        }
        let leaf = &self.leaves[node as usize];
        (leaf.len > 0).then(|| leaf.keys[0])
    }

    /// Maximum key currently in the tree, or `None` when empty.
    #[inline]
    pub fn max_key(&self) -> Option<u64> {
        if self.root == NONE {
            return None;
        }
        if self.height == 0 {
            let leaf = &self.leaves[self.root as usize];
            (leaf.len > 0).then(|| leaf.keys[leaf.len as usize - 1])
        } else {
            let root = &self.internals[self.root as usize];
            (root.len > 0).then(|| root.max_keys[root.len as usize - 1])
        }
    }

    /// Returns the element at 0-based order-statistic `rank` (`0..self.total()`).
    #[inline]
    pub fn kth(&self, mut rank: u64) -> Option<u64> {
        if rank >= self.total || self.root == NONE {
            return None;
        }
        let mut node = self.root;
        for _ in 0..self.height {
            let internal = &self.internals[node as usize];
            let len = internal.len as usize;
            let mut chosen = len - 1;
            for (i, &count) in internal.totals[..len].iter().enumerate() {
                if rank < count {
                    chosen = i;
                    break;
                }
                rank -= count;
            }
            node = internal.children[chosen];
        }
        let leaf = &self.leaves[node as usize];
        let len = leaf.len as usize;
        for i in 0..len {
            let count = leaf.counts[i];
            if rank < count {
                return Some(leaf.keys[i]);
            }
            rank -= count;
        }
        None
    }

    /// Counts how many elements (with multiplicity) are strictly less than `key`.
    #[inline]
    pub fn count_less_than(&self, key: u64) -> u64 {
        if self.root == NONE {
            return 0;
        }
        dispatch(
            self.tier,
            CountLessThan {
                leaves: &self.leaves,
                internals: &self.internals,
                root: self.root,
                height: self.height,
                key,
            },
        )
    }

    /// Returns the element at 0-based `rank` in the virtual multiset `self union extra` without
    /// mutating the tree. `less_than_extra` must equal `self.count_less_than(e)` when
    /// `extra == Some(e)`.
    #[inline(always)]
    pub fn kth_with_extra(
        &self,
        rank: u64,
        extra: Option<u64>,
        less_than_extra: u64,
    ) -> Option<u64> {
        match extra {
            None => self.kth(rank),
            Some(val) => {
                if rank < less_than_extra {
                    self.kth(rank)
                } else if rank == less_than_extra {
                    Some(val)
                } else {
                    self.kth(rank - 1)
                }
            }
        }
    }

    /// Inserts one copy of `key`. Pre-reserves arena capacity before mutating so an OOM leaves
    /// the tree untouched.
    pub fn insert(&mut self, key: u64) -> KernelResult<()> {
        if self.root == NONE {
            if self.free_leaf == NONE {
                self.leaves.reserve(1)?;
            }
            let idx = self.alloc_leaf_infallible();
            let leaf = &mut self.leaves[idx as usize];
            leaf.len = 1;
            leaf.keys[0] = key;
            leaf.counts[0] = 1;
            self.root = idx;
            self.height = 0;
            self.total = 1;
            self.distinct = 1;
            return Ok(());
        }

        let h = self.height as usize;
        if h >= MAX_HEIGHT {
            return Err(KernelError::invalid("order-statistic tree height exceeded"));
        }

        // Descend read-only first via SIMD 16-wide node search so duplicate increments and
        // non-splitting inserts perform zero reservations and zero free-list walks.
        let InsertPath { path, leaf_idx, len, pos, is_existing } = dispatch(
            self.tier,
            FindInsertPath {
                leaves: &self.leaves,
                internals: &self.internals,
                root: self.root,
                height: h,
                key,
            },
        );
        if is_existing {
            self.leaves[leaf_idx as usize].counts[pos] += 1;
            self.total += 1;
            for &(parent_idx, slot) in &path[..h] {
                self.internals[parent_idx as usize].totals[slot] += 1;
            }
            return Ok(());
        }

        if len < MAX_LEN {
            let leaf = &mut self.leaves[leaf_idx as usize];
            for i in (pos..len).rev() {
                leaf.keys[i + 1] = leaf.keys[i];
                leaf.counts[i + 1] = leaf.counts[i];
            }
            leaf.keys[pos] = key;
            leaf.counts[pos] = 1;
            leaf.len += 1;
            self.total += 1;
            self.distinct += 1;
            for &(parent_idx, slot) in &path[..h] {
                let parent = &mut self.internals[parent_idx as usize];
                parent.totals[slot] += 1;
                if key > parent.max_keys[slot] {
                    parent.max_keys[slot] = key;
                }
            }
            return Ok(());
        }

        // Leaf is full: pre-reserve the exact leaf and internal nodes needed for this split so
        // mutations remain atomic on OOM.
        let mut needed_internals = 0usize;
        for &(parent_idx, _) in &path[..h] {
            if (self.internals[parent_idx as usize].len as usize) < MAX_LEN {
                break;
            }
            needed_internals += 1;
        }
        if needed_internals == h {
            needed_internals += 1;
        }
        if self.free_leaf == NONE {
            self.leaves.reserve(1)?;
        }
        if needed_internals > 0 {
            let free_ints = self.count_free_internals(needed_internals);
            if free_ints < needed_internals {
                self.internals.reserve(needed_internals - free_ints)?;
            }
        }

        self.total += 1;
        self.distinct += 1;

        // Split full leaf (MAX_LEN + 1 = 17 entries -> 8 left, 9 right).
        let leaf = &mut self.leaves[leaf_idx as usize];
        let mut k17 = [0u64; MAX_LEN + 1];
        let mut c17 = [0u64; MAX_LEN + 1];
        k17[..pos].copy_from_slice(&leaf.keys[..pos]);
        c17[..pos].copy_from_slice(&leaf.counts[..pos]);
        k17[pos] = key;
        c17[pos] = 1;
        k17[pos + 1..].copy_from_slice(&leaf.keys[pos..MAX_LEN]);
        c17[pos + 1..].copy_from_slice(&leaf.counts[pos..MAX_LEN]);

        let right_len = MAX_LEN + 1 - MIN_LEN;
        leaf.len = MIN_LEN as u16;
        leaf.keys[..MIN_LEN].copy_from_slice(&k17[..MIN_LEN]);
        leaf.counts[..MIN_LEN].copy_from_slice(&c17[..MIN_LEN]);
        let mut left_max = leaf.max_key();
        let mut left_total = leaf.total();

        let mut right_idx = self.alloc_leaf_infallible();
        let right = &mut self.leaves[right_idx as usize];
        right.len = right_len as u16;
        right.keys[..right_len].copy_from_slice(&k17[MIN_LEN..]);
        right.counts[..right_len].copy_from_slice(&c17[MIN_LEN..]);
        let mut right_max = right.max_key();
        let mut right_total = right.total();

        // Propagate split upward.
        for level in 0..h {
            let (parent_idx, slot) = path[level];
            let parent = &mut self.internals[parent_idx as usize];
            parent.max_keys[slot] = left_max;
            parent.totals[slot] = left_total;
            let plen = parent.len as usize;
            let insert_at = slot + 1;

            if plen < MAX_LEN {
                for i in (insert_at..plen).rev() {
                    parent.children[i + 1] = parent.children[i];
                    parent.max_keys[i + 1] = parent.max_keys[i];
                    parent.totals[i + 1] = parent.totals[i];
                }
                parent.children[insert_at] = right_idx;
                parent.max_keys[insert_at] = right_max;
                parent.totals[insert_at] = right_total;
                parent.len += 1;

                let mut child_max = parent.max_key();
                for &(anc_idx, anc_slot) in &path[level + 1..h] {
                    let anc = &mut self.internals[anc_idx as usize];
                    anc.totals[anc_slot] += 1;
                    if child_max > anc.max_keys[anc_slot] {
                        anc.max_keys[anc_slot] = child_max;
                    }
                    child_max = anc.max_key();
                }
                return Ok(());
            }

            // Split full internal node (17 children -> 8 left, 9 right).
            let mut ch17 = [NONE; MAX_LEN + 1];
            let mut mk17 = [0u64; MAX_LEN + 1];
            let mut tt17 = [0u64; MAX_LEN + 1];
            ch17[..insert_at].copy_from_slice(&parent.children[..insert_at]);
            mk17[..insert_at].copy_from_slice(&parent.max_keys[..insert_at]);
            tt17[..insert_at].copy_from_slice(&parent.totals[..insert_at]);
            ch17[insert_at] = right_idx;
            mk17[insert_at] = right_max;
            tt17[insert_at] = right_total;
            ch17[insert_at + 1..].copy_from_slice(&parent.children[insert_at..MAX_LEN]);
            mk17[insert_at + 1..].copy_from_slice(&parent.max_keys[insert_at..MAX_LEN]);
            tt17[insert_at + 1..].copy_from_slice(&parent.totals[insert_at..MAX_LEN]);

            let rlen = MAX_LEN + 1 - MIN_LEN;
            parent.len = MIN_LEN as u16;
            parent.children[..MIN_LEN].copy_from_slice(&ch17[..MIN_LEN]);
            parent.max_keys[..MIN_LEN].copy_from_slice(&mk17[..MIN_LEN]);
            parent.totals[..MIN_LEN].copy_from_slice(&tt17[..MIN_LEN]);
            left_max = parent.max_key();
            left_total = parent.total();

            let new_right = self.alloc_internal_infallible();
            let rnode = &mut self.internals[new_right as usize];
            rnode.len = rlen as u16;
            rnode.children[..rlen].copy_from_slice(&ch17[MIN_LEN..]);
            rnode.max_keys[..rlen].copy_from_slice(&mk17[MIN_LEN..]);
            rnode.totals[..rlen].copy_from_slice(&tt17[MIN_LEN..]);
            right_max = rnode.max_key();
            right_total = rnode.total();
            right_idx = new_right;
        }

        // Split reached root: create a new root internal node.
        let old_root = self.root;
        let new_root = self.alloc_internal_infallible();
        let root = &mut self.internals[new_root as usize];
        root.len = 2;
        root.children[0] = old_root;
        root.max_keys[0] = left_max;
        root.totals[0] = left_total;
        root.children[1] = right_idx;
        root.max_keys[1] = right_max;
        root.totals[1] = right_total;
        self.root = new_root;
        self.height += 1;
        Ok(())
    }

    /// Removes one copy of `key`. Returns `true` if a copy was removed. Infallible.
    pub fn remove(&mut self, key: u64) -> bool {
        if self.root == NONE {
            return false;
        }
        let h = self.height as usize;
        let Some(RemovePath { path, leaf_idx, pos }) = dispatch(
            self.tier,
            FindRemovePath {
                leaves: &self.leaves,
                internals: &self.internals,
                root: self.root,
                height: h,
                key,
            },
        ) else {
            return false;
        };
        let leaf = &mut self.leaves[leaf_idx as usize];
        let len = leaf.len as usize;

        leaf.counts[pos] -= 1;
        self.total -= 1;
        if leaf.counts[pos] > 0 {
            for &(parent_idx, slot) in &path[..h] {
                self.internals[parent_idx as usize].totals[slot] -= 1;
            }
            return true;
        }

        // Multiplicity hit zero: remove entry from leaf.
        self.distinct -= 1;
        for i in pos + 1..len {
            leaf.keys[i - 1] = leaf.keys[i];
            leaf.counts[i - 1] = leaf.counts[i];
        }
        leaf.len -= 1;

        if h == 0 {
            if leaf.len == 0 {
                self.free_leaf_node(leaf_idx);
                self.root = NONE;
            }
            return true;
        }

        // Rebalance leaves at level 0, then internal nodes at levels 1..h.
        self.rebalance_leaf_child(path[0].0, path[0].1);
        for &(parent_idx, slot) in &path[1..h] {
            self.rebalance_internal_child(parent_idx, slot);
        }

        // Collapse root if it now has only one child.
        if self.height > 0 && self.internals[self.root as usize].len == 1 {
            let old_root = self.root;
            self.root = self.internals[old_root as usize].children[0];
            self.free_internal_node(old_root);
            self.height -= 1;
        }
        true
    }

    fn rebalance_leaf_child(&mut self, parent_idx: u32, slot: usize) {
        let child_idx = self.internals[parent_idx as usize].children[slot];
        let child_len = self.leaves[child_idx as usize].len as usize;
        let plen = self.internals[parent_idx as usize].len as usize;

        if child_len >= MIN_LEN {
            let (mk, tt) = {
                let c = &self.leaves[child_idx as usize];
                (c.max_key(), c.total())
            };
            let parent = &mut self.internals[parent_idx as usize];
            parent.max_keys[slot] = mk;
            parent.totals[slot] = tt;
            return;
        }

        // Try borrowing from left sibling.
        if slot > 0 {
            let left_idx = self.internals[parent_idx as usize].children[slot - 1];
            let left_len = self.leaves[left_idx as usize].len as usize;
            if left_len > MIN_LEN {
                let (bk, bc, left_max, left_total) = {
                    let left = &mut self.leaves[left_idx as usize];
                    let k = left.keys[left_len - 1];
                    let c = left.counts[left_len - 1];
                    left.len -= 1;
                    (k, c, left.max_key(), left.total())
                };
                let (child_max, child_total) = {
                    let child = &mut self.leaves[child_idx as usize];
                    for i in (0..child_len).rev() {
                        child.keys[i + 1] = child.keys[i];
                        child.counts[i + 1] = child.counts[i];
                    }
                    child.keys[0] = bk;
                    child.counts[0] = bc;
                    child.len += 1;
                    (child.max_key(), child.total())
                };
                let parent = &mut self.internals[parent_idx as usize];
                parent.max_keys[slot - 1] = left_max;
                parent.totals[slot - 1] = left_total;
                parent.max_keys[slot] = child_max;
                parent.totals[slot] = child_total;
                return;
            }
        }

        // Try borrowing from right sibling.
        if slot + 1 < plen {
            let right_idx = self.internals[parent_idx as usize].children[slot + 1];
            let right_len = self.leaves[right_idx as usize].len as usize;
            if right_len > MIN_LEN {
                let (bk, bc, right_max, right_total) = {
                    let right = &mut self.leaves[right_idx as usize];
                    let k = right.keys[0];
                    let c = right.counts[0];
                    for i in 1..right_len {
                        right.keys[i - 1] = right.keys[i];
                        right.counts[i - 1] = right.counts[i];
                    }
                    right.len -= 1;
                    (k, c, right.max_key(), right.total())
                };
                let (child_max, child_total) = {
                    let child = &mut self.leaves[child_idx as usize];
                    child.keys[child_len] = bk;
                    child.counts[child_len] = bc;
                    child.len += 1;
                    (child.max_key(), child.total())
                };
                let parent = &mut self.internals[parent_idx as usize];
                parent.max_keys[slot] = child_max;
                parent.totals[slot] = child_total;
                parent.max_keys[slot + 1] = right_max;
                parent.totals[slot + 1] = right_total;
                return;
            }
        }

        // Merge with an adjacent sibling.
        let (keep_slot, drop_slot) = if slot > 0 {
            (slot - 1, slot)
        } else {
            (slot, slot + 1)
        };
        let keep_idx = self.internals[parent_idx as usize].children[keep_slot];
        let drop_idx = self.internals[parent_idx as usize].children[drop_slot];
        let dropped = self.leaves[drop_idx as usize];
        let dlen = dropped.len as usize;
        let (merged_max, merged_total) = {
            let keep = &mut self.leaves[keep_idx as usize];
            let klen = keep.len as usize;
            keep.keys[klen..klen + dlen].copy_from_slice(&dropped.keys[..dlen]);
            keep.counts[klen..klen + dlen].copy_from_slice(&dropped.counts[..dlen]);
            keep.len = (klen + dlen) as u16;
            (keep.max_key(), keep.total())
        };
        self.free_leaf_node(drop_idx);
        let parent = &mut self.internals[parent_idx as usize];
        parent.max_keys[keep_slot] = merged_max;
        parent.totals[keep_slot] = merged_total;
        for i in drop_slot + 1..plen {
            parent.children[i - 1] = parent.children[i];
            parent.max_keys[i - 1] = parent.max_keys[i];
            parent.totals[i - 1] = parent.totals[i];
        }
        parent.len -= 1;
    }

    fn rebalance_internal_child(&mut self, parent_idx: u32, slot: usize) {
        let child_idx = self.internals[parent_idx as usize].children[slot];
        let child_len = self.internals[child_idx as usize].len as usize;
        let plen = self.internals[parent_idx as usize].len as usize;

        if child_len >= MIN_LEN {
            let (mk, tt) = {
                let c = &self.internals[child_idx as usize];
                (c.max_key(), c.total())
            };
            let parent = &mut self.internals[parent_idx as usize];
            parent.max_keys[slot] = mk;
            parent.totals[slot] = tt;
            return;
        }

        // Try borrowing from left sibling.
        if slot > 0 {
            let left_idx = self.internals[parent_idx as usize].children[slot - 1];
            let left_len = self.internals[left_idx as usize].len as usize;
            if left_len > MIN_LEN {
                let (bch, bmk, btt, left_max, left_total) = {
                    let left = &mut self.internals[left_idx as usize];
                    let ch = left.children[left_len - 1];
                    let mk = left.max_keys[left_len - 1];
                    let tt = left.totals[left_len - 1];
                    left.len -= 1;
                    (ch, mk, tt, left.max_key(), left.total())
                };
                let (child_max, child_total) = {
                    let child = &mut self.internals[child_idx as usize];
                    for i in (0..child_len).rev() {
                        child.children[i + 1] = child.children[i];
                        child.max_keys[i + 1] = child.max_keys[i];
                        child.totals[i + 1] = child.totals[i];
                    }
                    child.children[0] = bch;
                    child.max_keys[0] = bmk;
                    child.totals[0] = btt;
                    child.len += 1;
                    (child.max_key(), child.total())
                };
                let parent = &mut self.internals[parent_idx as usize];
                parent.max_keys[slot - 1] = left_max;
                parent.totals[slot - 1] = left_total;
                parent.max_keys[slot] = child_max;
                parent.totals[slot] = child_total;
                return;
            }
        }

        // Try borrowing from right sibling.
        if slot + 1 < plen {
            let right_idx = self.internals[parent_idx as usize].children[slot + 1];
            let right_len = self.internals[right_idx as usize].len as usize;
            if right_len > MIN_LEN {
                let (bch, bmk, btt, right_max, right_total) = {
                    let right = &mut self.internals[right_idx as usize];
                    let ch = right.children[0];
                    let mk = right.max_keys[0];
                    let tt = right.totals[0];
                    for i in 1..right_len {
                        right.children[i - 1] = right.children[i];
                        right.max_keys[i - 1] = right.max_keys[i];
                        right.totals[i - 1] = right.totals[i];
                    }
                    right.len -= 1;
                    (ch, mk, tt, right.max_key(), right.total())
                };
                let (child_max, child_total) = {
                    let child = &mut self.internals[child_idx as usize];
                    child.children[child_len] = bch;
                    child.max_keys[child_len] = bmk;
                    child.totals[child_len] = btt;
                    child.len += 1;
                    (child.max_key(), child.total())
                };
                let parent = &mut self.internals[parent_idx as usize];
                parent.max_keys[slot] = child_max;
                parent.totals[slot] = child_total;
                parent.max_keys[slot + 1] = right_max;
                parent.totals[slot + 1] = right_total;
                return;
            }
        }

        // Merge with an adjacent sibling.
        let (keep_slot, drop_slot) = if slot > 0 {
            (slot - 1, slot)
        } else {
            (slot, slot + 1)
        };
        let keep_idx = self.internals[parent_idx as usize].children[keep_slot];
        let drop_idx = self.internals[parent_idx as usize].children[drop_slot];
        let dropped = self.internals[drop_idx as usize];
        let dlen = dropped.len as usize;
        let (merged_max, merged_total) = {
            let keep = &mut self.internals[keep_idx as usize];
            let klen = keep.len as usize;
            keep.children[klen..klen + dlen].copy_from_slice(&dropped.children[..dlen]);
            keep.max_keys[klen..klen + dlen].copy_from_slice(&dropped.max_keys[..dlen]);
            keep.totals[klen..klen + dlen].copy_from_slice(&dropped.totals[..dlen]);
            keep.len = (klen + dlen) as u16;
            (keep.max_key(), keep.total())
        };
        self.free_internal_node(drop_idx);
        let parent = &mut self.internals[parent_idx as usize];
        parent.max_keys[keep_slot] = merged_max;
        parent.totals[keep_slot] = merged_total;
        for i in drop_slot + 1..plen {
            parent.children[i - 1] = parent.children[i];
            parent.max_keys[i - 1] = parent.max_keys[i];
            parent.totals[i - 1] = parent.totals[i];
        }
        parent.len -= 1;
    }

    #[inline(always)]
    fn alloc_leaf_infallible(&mut self) -> u32 {
        if self.free_leaf != NONE {
            let idx = self.free_leaf;
            self.free_leaf = self.leaves[idx as usize].keys[0] as u32;
            self.leaves[idx as usize] = Leaf::EMPTY;
            return idx;
        }
        let idx = self.leaves.len() as u32;
        debug_assert!(self.leaves.len() < self.leaves.capacity());
        let _ = self.leaves.push(Leaf::EMPTY);
        idx
    }

    #[inline(always)]
    fn alloc_internal_infallible(&mut self) -> u32 {
        if self.free_internal != NONE {
            let idx = self.free_internal;
            self.free_internal = self.internals[idx as usize].children[0];
            self.internals[idx as usize] = Internal::EMPTY;
            return idx;
        }
        let idx = self.internals.len() as u32;
        debug_assert!(self.internals.len() < self.internals.capacity());
        let _ = self.internals.push(Internal::EMPTY);
        idx
    }

    #[inline(always)]
    fn free_leaf_node(&mut self, idx: u32) {
        self.leaves[idx as usize].len = 0;
        self.leaves[idx as usize].keys[0] = self.free_leaf as u64;
        self.free_leaf = idx;
    }

    #[inline(always)]
    fn free_internal_node(&mut self, idx: u32) {
        self.internals[idx as usize].len = 0;
        self.internals[idx as usize].children[0] = self.free_internal;
        self.free_internal = idx;
    }

    fn count_free_internals(&self, needed: usize) -> usize {
        let mut count = 0;
        let mut cur = self.free_internal;
        while cur != NONE && count < needed {
            count += 1;
            cur = self.internals[cur as usize].children[0];
        }
        count
    }

    #[cfg(test)]
    fn assert_invariants(&self) {
        if self.root == NONE {
            assert_eq!(self.total, 0);
            assert_eq!(self.distinct, 0);
            assert_eq!(self.height, 0);
            return;
        }
        let (tot, dist, _, _) = self.check_subtree(self.root, self.height, true);
        assert_eq!(tot, self.total);
        assert_eq!(dist, self.distinct);
    }

    #[cfg(test)]
    fn check_subtree(&self, node: u32, level: u8, is_root: bool) -> (u64, usize, u64, u64) {
        if level == 0 {
            let leaf = &self.leaves[node as usize];
            let len = leaf.len as usize;
            assert!(len >= if is_root { 1 } else { MIN_LEN });
            assert!(len <= MAX_LEN);
            let mut sum = 0u64;
            for i in 0..len {
                assert!(leaf.counts[i] >= 1);
                if i > 0 {
                    assert!(leaf.keys[i - 1] < leaf.keys[i]);
                }
                sum += leaf.counts[i];
            }
            (sum, len, leaf.keys[0], leaf.keys[len - 1])
        } else {
            let internal = &self.internals[node as usize];
            let len = internal.len as usize;
            assert!(len >= if is_root { 2 } else { MIN_LEN });
            assert!(len <= MAX_LEN);
            let mut sum = 0u64;
            let mut dist = 0usize;
            let mut first_min = 0u64;
            let mut prev_max = 0u64;
            for i in 0..len {
                let (ct, cd, cmin, cmax) =
                    self.check_subtree(internal.children[i], level - 1, false);
                assert_eq!(ct, internal.totals[i]);
                assert_eq!(cmax, internal.max_keys[i]);
                if i == 0 {
                    first_min = cmin;
                } else {
                    assert!(prev_max < cmin);
                }
                prev_max = cmax;
                sum += ct;
                dist += cd;
            }
            (sum, dist, first_min, prev_max)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::collections::BTreeMap;

    #[test]
    fn os_btree_matches_reference_across_inserts_removes_and_queries() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut tree = OsBTree::new(&alloc);
        let mut ref_map: BTreeMap<u64, u64> = BTreeMap::new();
        let mut rng = StdRng::seed_from_u64(0x5EED_1234);
        let mut ref_total = 0u64;

        // Exercise ascending, descending, duplicates, and random interleaved inserts/removes
        // through multiple tree heights (up to height 3).
        let mut window: Vec<u64> = Vec::new();
        for step in 0..4_000usize {
            let key = match step % 5 {
                0 => step as u64,
                1 => (4_000 - step) as u64,
                2 => rng.random_range(0..25),
                3 => rng.random_range(0..500),
                _ => rng.random::<u64>(),
            };
            tree.insert(key).unwrap();
            *ref_map.entry(key).or_insert(0) += 1;
            ref_total += 1;
            window.push(key);

            if window.len() > 350 && step % 3 != 0 {
                let idx = rng.random_range(0..window.len());
                let old = window.swap_remove(idx);
                assert!(tree.remove(old));
                let cnt = ref_map.get_mut(&old).unwrap();
                *cnt -= 1;
                if *cnt == 0 {
                    ref_map.remove(&old);
                }
                ref_total -= 1;
            }

            if step % 97 == 0 {
                tree.assert_invariants();
                assert_eq!(tree.total(), ref_total);
                assert_eq!(tree.distinct(), ref_map.len());
                assert_eq!(tree.min_key(), ref_map.keys().next().copied());
                assert_eq!(tree.max_key(), ref_map.keys().next_back().copied());

                let mut flat = Vec::with_capacity(ref_total as usize);
                for (&k, &c) in &ref_map {
                    for _ in 0..c {
                        flat.push(k);
                    }
                }
                for probe in [
                    0,
                    1,
                    flat.len() / 3,
                    flat.len() / 2,
                    flat.len().saturating_sub(1),
                ] {
                    if probe < flat.len() {
                        assert_eq!(tree.kth(probe as u64), Some(flat[probe]));
                    }
                }
                assert_eq!(tree.kth(ref_total), None);

                for extra in [
                    0u64,
                    u64::MAX,
                    flat[flat.len() / 2],
                    flat[flat.len() / 2].saturating_add(1),
                ] {
                    let less = tree.count_less_than(extra);
                    let expected_less = flat.iter().filter(|&&v| v < extra).count() as u64;
                    assert_eq!(less, expected_less);
                    let mut with_extra = flat.clone();
                    with_extra.push(extra);
                    with_extra.sort_unstable();
                    for rank in [0, less as usize, with_extra.len() / 2, with_extra.len() - 1] {
                        assert_eq!(
                            tree.kth_with_extra(rank as u64, Some(extra), less),
                            Some(with_extra[rank])
                        );
                    }
                }
            }
        }

        // Drain completely and verify empty state + free list reuse.
        for key in window {
            assert!(tree.remove(key));
        }
        assert!(!tree.remove(42));
        tree.assert_invariants();
        assert!(tree.is_empty());
        assert_eq!(tree.min_key(), None);
        assert_eq!(tree.max_key(), None);

        // Re-populate after full drain to exercise recycled free-list nodes.
        let bytes_before = tree.allocated_bytes();
        for i in 0..300u64 {
            tree.insert(i * 7).unwrap();
        }
        tree.assert_invariants();
        assert_eq!(tree.total(), 300);
        assert_eq!(tree.allocated_bytes(), bytes_before);

        drop(tree);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn os_btree_oom_preserves_invariants_and_leaks_nothing() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(16 * 1024);
        let alloc = tas.allocator();
        let mut tree = OsBTree::new(&alloc);
        let mut inserted = 0u64;
        for i in 0..10_000u64 {
            match tree.insert(i) {
                Ok(()) => inserted += 1,
                Err(err) => {
                    assert!(err.is_out_of_memory(), "unexpected error: {err:?}");
                    break;
                }
            }
        }
        assert!(inserted > 0 && inserted < 10_000);
        tree.assert_invariants();
        assert_eq!(tree.total(), inserted);
        assert_eq!(tree.kth(inserted / 2), Some(inserted / 2));
        drop(tree);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn os_btree_height_three_stress_and_zero_alloc_fast_inserts() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let mut tree = OsBTree::new(&alloc);
        let mut ref_map: BTreeMap<u64, u64> = BTreeMap::new();
        let mut rng = StdRng::seed_from_u64(0xB7EE_3333);

        // Insert 6,500 distinct keys (> 16^3 = 4,096) to guarantee height >= 3.
        for i in 0..6_500u64 {
            let key = i.wrapping_mul(2_654_435_761) & 0xFFFF_FFFF;
            tree.insert(key).unwrap();
            *ref_map.entry(key).or_insert(0) += 1;
            if i % 3 == 0 {
                tree.insert(key).unwrap();
                *ref_map.entry(key).or_insert(0) += 1;
            }
        }
        assert!(
            tree.height >= 3,
            "expected OsBTree height >= 3 for 6,500 distinct keys, got {}",
            tree.height
        );
        tree.assert_invariants();
        assert_eq!(tree.distinct(), ref_map.len());
        assert_eq!(tree.total(), ref_map.values().sum::<u64>());

        // Freeze tracker limit to 0 free headroom: duplicate increments and non-splitting leaf
        // inserts must succeed with ZERO allocations (no spurious OOM).
        let used = tas.tracker_used();
        tas.set_tracker_limit(used);
        let sample_keys: Vec<u64> = ref_map.keys().step_by(50).copied().collect();
        for &k in &sample_keys {
            tree.insert(k).unwrap();
            *ref_map.entry(k).or_insert(0) += 1;
        }
        assert_eq!(tas.tracker_used(), used);
        // Remove one distinct key so its leaf has room (< MAX_LEN), then insert a neighbor key
        // with 0 free headroom -- must also succeed without allocating.
        let (&single_key, _) = ref_map.iter().find(|(_, &c)| c == 1).unwrap();
        assert!(tree.remove(single_key));
        ref_map.remove(&single_key);
        tree.insert(single_key).unwrap();
        ref_map.insert(single_key, 1);
        assert_eq!(tas.tracker_used(), used);
        tree.assert_invariants();

        // Lift limit and perform 3,000 interleaved deletes + 1,500 inserts across height >= 3.
        tas.set_tracker_limit(64 << 20);
        let all_keys: Vec<u64> = ref_map.keys().copied().collect();
        for &k in all_keys.iter().take(3_000) {
            while tree.remove(k) {}
            ref_map.remove(&k);
        }
        tree.assert_invariants();
        for _ in 0..1_500 {
            let k = rng.random_range(0..10_000_000u64);
            tree.insert(k).unwrap();
            *ref_map.entry(k).or_insert(0) += 1;
        }
        tree.assert_invariants();
        assert_eq!(tree.min_key(), ref_map.keys().next().copied());
        assert_eq!(tree.max_key(), ref_map.keys().next_back().copied());
        let flat: Vec<u64> = ref_map
            .iter()
            .flat_map(|(&k, &c)| std::iter::repeat_n(k, c as usize))
            .collect();
        for rank in [0, 1, flat.len() / 3, flat.len() / 2, flat.len() - 1] {
            assert_eq!(tree.kth(rank as u64), Some(flat[rank]));
        }
        drop(tree);
        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(tas.tracker_used(), 0);
    }

    #[test]
    fn os_btree_simd_node_search_matches_oracle_across_all_tiers_and_boundaries() {
        use crate::kernel::simd::Isa;

        struct ProbeLowerBound<'a> {
            keys: &'a [u64; MAX_LEN],
            len: usize,
            key: u64,
        }
        impl SimdTask for ProbeLowerBound<'_> {
            type Output = usize;
            #[inline(always)]
            fn run<S: Simd>(self, _simd: S) -> usize {
                lower_bound_16_simd(self.keys, self.len, self.key)
            }
        }

        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            // 1. Exhaustive 16-wide lower_bound across all lengths 0..=16, stale trailing slots
            //    (both 0 and u64::MAX), and extreme u64 endpoints.
            for &stale in &[0u64, u64::MAX, 42] {
                for len in 0..=MAX_LEN {
                    let mut keys = [stale; MAX_LEN];
                    for (i, slot) in keys[..len].iter_mut().enumerate() {
                        *slot = match i {
                            0 if len >= 2 => 0,
                            _ if i + 1 == len && len >= 3 => u64::MAX,
                            _ => (i as u64 + 1) * 100,
                        };
                    }
                    keys[..len].sort_unstable();
                    let mut probes =
                        vec![0u64, 1, 99, 100, 101, 800, 1_500, u64::MAX - 1, u64::MAX];
                    probes.extend_from_slice(&keys[..len]);
                    for &q in &probes {
                        let expected = keys[..len].partition_point(|&k| k < q);
                        let actual = dispatch(tier, ProbeLowerBound { keys: &keys, len, key: q });
                        assert_eq!(
                            actual,
                            expected,
                            "tier={} len={len} stale={stale} q={q}",
                            tier.isa().name()
                        );
                    }
                }
            }

            // 2. Full OsBTree insert/remove/count_less_than/kth parity with BTreeMap on each tier.
            let tas = TestAllocatorState::new();
            {
                let alloc = tas.allocator();
                let mut tree = OsBTree::with_tier(&alloc, tier);
                let mut ref_map: BTreeMap<u64, u64> = BTreeMap::new();
                let mut rng = StdRng::seed_from_u64(0x51AD_B7EE);
                let extremes = [0u64, 1, 2, u64::MAX - 1, u64::MAX];
                for &k in &extremes {
                    tree.insert(k).unwrap();
                    *ref_map.entry(k).or_insert(0) += 1;
                }
                for _ in 0..1_200 {
                    let k = if rng.random_ratio(1, 10) {
                        extremes[rng.random_range(0..extremes.len())]
                    } else {
                        rng.random_range(0..600u64) * 3
                    };
                    if rng.random_ratio(3, 5) {
                        tree.insert(k).unwrap();
                        *ref_map.entry(k).or_insert(0) += 1;
                    } else {
                        let removed = tree.remove(k);
                        let exp_removed = match ref_map.get_mut(&k) {
                            Some(c) => {
                                *c -= 1;
                                if *c == 0 {
                                    ref_map.remove(&k);
                                }
                                true
                            }
                            None => false,
                        };
                        assert_eq!(removed, exp_removed);
                    }
                }
                tree.assert_invariants();
                for &q in &[0u64, 1, 2, 3, 150, 900, 1_800, u64::MAX - 1, u64::MAX] {
                    let exp: u64 = ref_map.range(..q).map(|(_, &c)| c).sum();
                    assert_eq!(
                        tree.count_less_than(q),
                        exp,
                        "count_less_than mismatch tier={} q={q}",
                        tier.isa().name()
                    );
                }
            }
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }
}
