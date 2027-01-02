/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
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

//! Compile-time Common Subexpression Elimination (CSE / pure-DAG hash-consing).
//!
//! Identifies repeated pure, deterministic subexpressions across roots, within a
//! root, and across filter conjuncts, assigning each deduplicated group a compact
//! runtime slot without rewriting instruction indexes.
//!
//! # Soundness invariants
//!
//! 1. **Purity**: volatile (`Scope::Row`), random (`Op::Ordered`), stateful
//!    (`SYSTEM_CLOCK`, `TIMESTAMP_SEQUENCE`, `LIST`, `PROBE`), and symbol-interning
//!    (`Preparer::is_interning`) instructions are never merged, nor is any
//!    instruction that reads them (except `Op::Ref` referring to the same `Op::Let`
//!    binding, whose value is evaluated once for its body).
//! 2. **Dominance and control flow**: non-filter programs use lexical
//!    dominator-scoped value numbering in exact evaluation order
//!    ([`Op::operands`]). Subexpressions inside conditional branches (`CASE` arms,
//!    `CHOOSE` arms, `COALESCE` fallbacks, `AND`/`OR` right operands, `Guarded`
//!    guarded operands, `Staged` later stages) or `Site` interiors never escape
//!    their branch scope. At runtime, [`crate::kernel::expr::eval`] additionally
//!    verifies selection-generation containment so a stamped value is reused only
//!    when its producer's selection covers the consumer's selection.
//! 3. **Error semantics**: runtime stamps are only read and written when the
//!    batch carries no input column errors and the current root has recorded no
//!    cell failures, so failing rows always fall back to exact per-root
//!    evaluation with identical failing row, error kind, message and SQL position.
//! 4. **Arenas and layouts**: `VARCHAR` consumers writing directly to an output
//!    arena only alias producers sharing that exact output arena; scratch
//!    consumers may alias any compatible producer. Wide decimal compactability
//!    is intersected across all members of each CSE slot and re-checked dynamically
//!    against multi-piece non-compactable root vectors.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Texts;
use crate::kernel::expr::program::{flags, volatility, Instr, Program, BUILD_IMPURE};
use crate::kernel::expr::registry::{Op, Operands, Role, Scope};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::MAX_WIDTH;
use crate::kernel::expr::view::View;
use crate::kernel::hash::{finish_columns, fold_word, hash_var, COLUMNS_SEED};
use alloc_checked::claim::Claim;

/// Sentinel indicating an instruction does not participate in any CSE slot.
pub const NO_SLOT: u16 = u16::MAX;

/// Sentinel indicating no instruction / no active producer.
const NO_INSTR: u16 = u16::MAX;

/// Sentinel indicating an empty hash-table bucket.
const EMPTY_BUCKET: u32 = u32::MAX;

/// High bit of a packed value-number word marking an impure instruction.
const IMPURE_BIT: u32 = 1 << 31;

/// Programs up to this many instructions run value numbering on the stack with
/// zero heap allocations, exiting immediately when no eligible subexpression repeats.
const STACK_INSTRS: usize = 64;
const STACK_TABLE: usize = STACK_INSTRS * 2;

#[inline(always)]
fn is_pure_val(packed: u32) -> bool {
    packed & IMPURE_BIT == 0
}

#[inline(always)]
fn val_id_of(packed: u32) -> u32 {
    packed & !IMPURE_BIT
}

/// Flags that change the runtime semantics of an instruction.
///
/// Deliberately excludes root-only hints (`flags::COMPACT`), derived filter
/// tags (`IS_NULL_CHECK`, `IS_NOT_NULL_CHECK`), and volatility/constness flags
/// (handled separately by purity analysis).
const SEMANTIC_FLAGS: u16 = flags::NEGATED | flags::LOOKED_UP;

/// Compile-time CSE plan stored on [`Program`].
///
/// Empty (zero heap allocations) when a program has no deduplicated pure
/// subexpressions.
pub struct Cse {
    /// Per-instruction CSE slot index (`0..producers.len()`), or [`NO_SLOT`].
    /// Empty when [`Cse::is_empty`] is true.
    slot_of: AcVec<u16>,
    /// Primary producer instruction for each slot (the first-evaluated member in
    /// evaluation order).
    producers: AcVec<u16>,
    /// Whether each slot spans multiple filter conjuncts whose evaluation order
    /// may vary adaptively at runtime.
    is_cross_conjunct: AcVec<bool>,
    /// Number of duplicate occurrences eligible to reuse a slot value
    /// (`total_members - slot_count`).
    #[cfg(test)]
    eliminated: usize,
}

impl Cse {
    pub fn empty(allocator: QdbAllocator) -> Self {
        Self {
            slot_of: AcVec::new_in(allocator.clone()),
            producers: AcVec::new_in(allocator.clone()),
            is_cross_conjunct: AcVec::new_in(allocator),
            #[cfg(test)]
            eliminated: 0,
        }
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.producers.is_empty()
    }

    #[inline(always)]
    pub fn slot_count(&self) -> usize {
        self.producers.len()
    }

    #[cfg(test)]
    #[inline(always)]
    pub fn eliminated_count(&self) -> usize {
        self.eliminated
    }

    #[inline(always)]
    pub fn slot_of(&self, instr: u16) -> Option<u16> {
        self.slot_of
            .get(instr as usize)
            .copied()
            .filter(|&slot| slot != NO_SLOT)
    }

    #[inline(always)]
    pub fn producer(&self, slot: u16) -> u16 {
        self.producers[slot as usize]
    }

    #[inline(always)]
    pub fn is_cross_conjunct(&self, slot: u16) -> bool {
        self.is_cross_conjunct[slot as usize]
    }

    /// Whether instruction `instr` (known to belong to `slot`) may write the
    /// runtime CSE entry for `slot`.
    #[inline(always)]
    pub fn can_populate(&self, instr: u16, slot: u16) -> bool {
        self.is_cross_conjunct[slot as usize] || self.producers[slot as usize] == instr
    }
}

/// Analyzes `program` and builds its compile-time [`Cse`] plan.
pub fn analyze(
    program: &Program,
    builder_flags: &[u8],
    allocator: &QdbAllocator,
) -> KernelResult<Cse> {
    let instrs = program.instrs();
    let count = instrs.len();
    if count < 2 || program.roots().is_empty() {
        return Ok(Cse::empty(allocator.clone()));
    }

    // Zero-allocation pre-check: CSE needs at least two eligible non-leaf instructions.
    let mut eligible_candidates = 0usize;
    for instr in instrs {
        if is_eligible(instr, true) {
            eligible_candidates += 1;
            if eligible_candidates >= 2 {
                break;
            }
        }
    }
    if eligible_candidates < 2 {
        return Ok(Cse::empty(allocator.clone()));
    }

    if count <= STACK_INSTRS {
        let mut val_ids = [0u32; STACK_INSTRS];
        let mut table = [EMPTY_BUCKET; STACK_TABLE];
        if !value_number_into(program, builder_flags, &mut val_ids[..count], &mut table)? {
            return Ok(Cse::empty(allocator.clone()));
        }
        return build_slots(program, &val_ids[..count], allocator);
    }

    let mut val_ids = AcVec::with_capacity_in(count, allocator.clone())?;
    val_ids.resize(count, 0u32)?;
    let table_len = (count.saturating_mul(2)).next_power_of_two().max(16);
    let mut table = AcVec::with_capacity_in(table_len, allocator.clone())?;
    table.resize(table_len, EMPTY_BUCKET)?;
    let has_dup = value_number_into(program, builder_flags, &mut val_ids, &mut table)?;
    drop(table);
    if !has_dup {
        return Ok(Cse::empty(allocator.clone()));
    }

    build_slots(program, &val_ids, allocator)
}

fn build_slots(program: &Program, val_ids: &[u32], allocator: &QdbAllocator) -> KernelResult<Cse> {
    let count = program.instrs().len();
    let mut slot_of = AcVec::with_capacity_in(count, allocator.clone())?;
    slot_of.resize(count, NO_SLOT)?;
    let mut producers = AcVec::new_in(allocator.clone());
    let mut is_cross_conjunct = AcVec::new_in(allocator.clone());
    let mut total_members = 0usize;

    if !program.conjuncts().is_empty() {
        assign_filter_slots(
            program,
            val_ids,
            allocator,
            &mut slot_of,
            &mut producers,
            &mut is_cross_conjunct,
            &mut total_members,
        )?;
    } else {
        assign_scoped_slots(
            program,
            program.roots().iter().copied(),
            false,
            val_ids,
            allocator,
            &mut slot_of,
            &mut producers,
            &mut is_cross_conjunct,
            &mut total_members,
        )?;
    }

    if producers.is_empty() {
        return Ok(Cse::empty(allocator.clone()));
    }

    #[cfg(test)]
    let eliminated = total_members.saturating_sub(producers.len());
    #[cfg(not(test))]
    let _ = total_members;
    Ok(Cse {
        slot_of,
        producers,
        is_cross_conjunct,
        #[cfg(test)]
        eliminated,
    })
}

/// Computes per-instruction purity (packed in [`IMPURE_BIT`]) and canonical value
/// numbers (`0..instrs.len()`). Returns whether any eligible instruction matched an
/// earlier canonical instruction.
fn value_number_into(
    program: &Program,
    builder_flags: &[u8],
    val_ids: &mut [u32],
    table: &mut [u32],
) -> KernelResult<bool> {
    let instrs = program.instrs();
    let mask = table.len() - 1;
    let mut has_eligible_dup = false;

    for (at, instr) in instrs.iter().enumerate() {
        let args = program.args(instr);
        if matches!(instr.op, Op::Ref) {
            // A REF aliases its LET binding's already-computed value. Even when the
            // LET value itself is impure (e.g. a single `rnd_int()`), every REF to
            // that same LET reads the same binding, while two distinct LETs have
            // distinct unique value numbers.
            let target = args.first().copied().map(|a| a as usize);
            let target_val = target
                .and_then(|t| val_ids.get(t).copied())
                .map_or(at as u32, val_id_of);
            val_ids[at] = target_val;
            continue;
        }

        let op_impure = builder_flags
            .get(at)
            .is_some_and(|&f| f & BUILD_IMPURE != 0)
            || matches!(instr.op, Op::Ordered(_) | Op::Forward | Op::Through(_))
            || matches!(instr.op, Op::Prepared(p) if p.is_interning)
            || volatility(instr.flags) == Scope::Row
            || args
                .iter()
                .any(|&arg| !val_ids.get(arg as usize).copied().is_some_and(is_pure_val));

        if op_impure {
            val_ids[at] = (at as u32) | IMPURE_BIT;
            continue;
        }

        val_ids[at] = at as u32;

        let hash = hash_instr(program, instr, val_ids)?;
        let mut bucket = (hash as usize) & mask;
        loop {
            let entry = table[bucket];
            if entry == EMPTY_BUCKET {
                table[bucket] = at as u32;
                break;
            }
            let rep = entry as usize;
            if eq_instr(program, &instrs[rep], instr, val_ids)? {
                val_ids[at] = entry;
                if is_eligible(instr, true) {
                    has_eligible_dup = true;
                }
                break;
            }
            bucket = (bucket + 1) & mask;
        }
    }

    Ok(has_eligible_dup)
}

/// Frame for explicit-stack lexical dominator-scoped DFS.
#[derive(Clone)]
struct ScopedFrame {
    instr: u16,
    operands: Operands,
    undo_mark: Option<usize>,
}

impl Claim for ScopedFrame {}

/// Runs lexical dominator-scoped CSE over `roots` (in evaluation order).
///
/// When `isolate_roots` is `false` (multi-root non-filter programs), earlier roots
/// dominate later roots. When `isolate_roots` is `true` (filter conjuncts), each
/// root runs in an isolated scope whose bindings unwind before the next root so all
/// conjuncts reuse one set of scratch buffers in `O(N)` total time.
///
/// Any instruction whose `slot_of` is already assigned (from cross-conjunct
/// filter analysis) is left untouched, and its subtree is scoped so subexpressions
/// inside a potentially-skipped cross-conjunct node never escape into outer siblings.
#[allow(clippy::too_many_arguments)]
fn assign_scoped_slots(
    program: &Program,
    roots: impl IntoIterator<Item = u16>,
    isolate_roots: bool,
    val_ids: &[u32],
    allocator: &QdbAllocator,
    slot_of: &mut [u16],
    producers: &mut AcVec<u16>,
    is_cross_conjunct: &mut AcVec<bool>,
    total_members: &mut usize,
) -> KernelResult<()> {
    let count = program.instrs().len();
    let mut active = AcVec::with_capacity_in(count, allocator.clone())?;
    active.resize(count, NO_INSTR)?;
    let mut undo: AcVec<(u16, u16)> = AcVec::new_in(allocator.clone());
    let mut stack: AcVec<ScopedFrame> = AcVec::new_in(allocator.clone());
    let mut consumers: AcVec<(u16, u16)> = AcVec::new_in(allocator.clone());
    let mut branch_depth = 0usize;

    let enter = |at: u16,
                 is_cond: bool,
                 active: &[u16],
                 undo_len: usize,
                 slot_of: &[u16],
                 consumers: &mut AcVec<(u16, u16)>,
                 stack: &mut AcVec<ScopedFrame>,
                 branch_depth: &mut usize|
     -> KernelResult<()> {
        let instr = program.instr(at as usize)?;
        if instr.is_held {
            return Ok(());
        }
        let has_slot = slot_of[at as usize] != NO_SLOT;
        let packed = val_ids[at as usize];
        if !has_slot && is_eligible(instr, is_pure_val(packed)) {
            let val = val_id_of(packed) as usize;
            let producer = active[val];
            if producer != NO_INSTR && producer != at && is_alias_compatible(program, producer, at)?
            {
                consumers.push((at, producer))?;
                // Stop descending into a consumer's subtree so subexpressions that
                // only appear inside an already-eliminated subtree do not pin registers.
                return Ok(());
            }
        }
        // Scope conditional branches and already-assigned cross-conjunct nodes: a
        // cross-conjunct node may hit CSE at runtime and skip evaluating its children,
        // so its children must never escape to become producers for outer siblings.
        let is_scoped = is_cond || has_slot;
        let undo_mark = is_scoped.then_some(undo_len);
        if is_scoped {
            *branch_depth += 1;
        }
        let args = program.args(instr);
        stack.push(ScopedFrame {
            instr: at,
            operands: instr.op.operands(args.len()),
            undo_mark,
        })?;
        Ok(())
    };

    for root in roots {
        enter(
            root,
            isolate_roots,
            &active,
            undo.len(),
            slot_of,
            &mut consumers,
            &mut stack,
            &mut branch_depth,
        )?;
        while let Some(frame) = stack.last_mut() {
            if let Some(arg_index) = frame.operands.next() {
                let parent = frame.instr;
                let parent_instr = program.instr(parent as usize)?;
                let arg = program.args(parent_instr)[arg_index];
                let child_is_cond = parent_instr.site.is_some()
                    || is_conditional_arg(program, parent_instr, arg_index);
                let undo_len = undo.len();
                enter(
                    arg,
                    child_is_cond,
                    &active,
                    undo_len,
                    slot_of,
                    &mut consumers,
                    &mut stack,
                    &mut branch_depth,
                )?;
            } else {
                let popped = stack.as_slice()[stack.len() - 1].clone();
                stack.truncate(stack.len() - 1);
                if let Some(mark) = popped.undo_mark {
                    while undo.len() > mark {
                        let (val, prev) = undo.as_slice()[undo.len() - 1];
                        undo.truncate(undo.len() - 1);
                        active[val as usize] = prev;
                    }
                    branch_depth -= 1;
                } else {
                    let at = popped.instr;
                    let instr = program.instr(at as usize)?;
                    let packed = val_ids[at as usize];
                    if slot_of[at as usize] == NO_SLOT && is_eligible(instr, is_pure_val(packed)) {
                        let val = val_id_of(packed) as usize;
                        if active[val] == NO_INSTR {
                            if branch_depth > 0 {
                                undo.push((val as u16, NO_INSTR))?;
                            }
                            active[val] = at;
                        }
                    }
                }
            }
        }
        debug_assert_eq!(branch_depth, 0);
        debug_assert!(undo.is_empty());
    }

    // Materialize slots for every producer that gained at least one consumer.
    for &(at, producer) in consumers.as_slice() {
        let slot = if slot_of[producer as usize] == NO_SLOT {
            let new_slot = producers.len() as u16;
            producers.push(producer)?;
            is_cross_conjunct.push(false)?;
            slot_of[producer as usize] = new_slot;
            *total_members += 1;
            new_slot
        } else {
            slot_of[producer as usize]
        };
        if slot_of[at as usize] == NO_SLOT {
            slot_of[at as usize] = slot;
            *total_members += 1;
        }
    }

    Ok(())
}

/// Assigns cross-conjunct and intra-conjunct CSE slots for filter programs.
#[allow(clippy::too_many_arguments)]
fn assign_filter_slots(
    program: &Program,
    val_ids: &[u32],
    allocator: &QdbAllocator,
    slot_of: &mut [u16],
    producers: &mut AcVec<u16>,
    is_cross_conjunct: &mut AcVec<bool>,
    total_members: &mut usize,
) -> KernelResult<()> {
    let count = program.instrs().len();
    let conjuncts = program.conjuncts();

    // Pass 1: count how many distinct conjuncts contain each eligible value number
    // on their unconditional top-level spine.
    let mut conjunct_count = AcVec::with_capacity_in(count, allocator.clone())?;
    conjunct_count.resize(count, 0u16)?;
    let mut last_conjunct = AcVec::with_capacity_in(count, allocator.clone())?;
    last_conjunct.resize(count, 0u32)?;
    let mut spine_stack: AcVec<(u16, bool)> = AcVec::new_in(allocator.clone());
    let mut has_multi = false;

    for (cid, conjunct) in conjuncts.iter().enumerate() {
        let tag = (cid + 1) as u32;
        spine_stack.clear();
        spine_stack.push((conjunct.instr, false))?;
        while let Some(&(at, _)) = spine_stack.as_slice().last() {
            spine_stack.truncate(spine_stack.len() - 1);
            let instr = program.instr(at as usize)?;
            if instr.is_held {
                continue;
            }
            let packed = val_ids[at as usize];
            if is_eligible(instr, is_pure_val(packed)) {
                let val = val_id_of(packed) as usize;
                if last_conjunct[val] != tag {
                    last_conjunct[val] = tag;
                    conjunct_count[val] = conjunct_count[val].saturating_add(1);
                    if conjunct_count[val] >= 2 {
                        has_multi = true;
                    }
                }
            }
            if instr.site.is_some() {
                continue;
            }
            let args = program.args(instr);
            for arg_index in instr.op.operands(args.len()) {
                if !is_conditional_arg(program, instr, arg_index) {
                    spine_stack.push((args[arg_index], false))?;
                }
            }
        }
    }

    if has_multi {
        // Pass 2: keep only cross-conjunct value numbers that appear at least once
        // outside any larger cross-conjunct value number (prunes subexpressions
        // completely shadowed by a parent cross-conjunct CSE hit).
        let mut cross_needed = AcVec::with_capacity_in(count, allocator.clone())?;
        cross_needed.resize(count, false)?;

        for conjunct in conjuncts {
            spine_stack.clear();
            spine_stack.push((conjunct.instr, false))?;
            while let Some(&(at, inside_cross)) = spine_stack.as_slice().last() {
                spine_stack.truncate(spine_stack.len() - 1);
                let instr = program.instr(at as usize)?;
                if instr.is_held {
                    continue;
                }
                let mut child_inside = inside_cross;
                let packed = val_ids[at as usize];
                if is_eligible(instr, is_pure_val(packed)) {
                    let val = val_id_of(packed) as usize;
                    if conjunct_count[val] >= 2 {
                        if !inside_cross {
                            cross_needed[val] = true;
                        }
                        child_inside = true;
                    }
                }
                if instr.site.is_some() {
                    continue;
                }
                let args = program.args(instr);
                for arg_index in instr.op.operands(args.len()) {
                    if !is_conditional_arg(program, instr, arg_index) {
                        spine_stack.push((args[arg_index], child_inside))?;
                    }
                }
            }
        }

        // Pass 3: materialize cross-conjunct slots for every `cross_needed` value number.
        let mut cross_slot = AcVec::with_capacity_in(count, allocator.clone())?;
        cross_slot.resize(count, NO_SLOT)?;
        for conjunct in conjuncts {
            spine_stack.clear();
            spine_stack.push((conjunct.instr, false))?;
            while let Some(&(at, _)) = spine_stack.as_slice().last() {
                spine_stack.truncate(spine_stack.len() - 1);
                let instr = program.instr(at as usize)?;
                if instr.is_held {
                    continue;
                }
                let packed = val_ids[at as usize];
                if is_eligible(instr, is_pure_val(packed)) {
                    let val = val_id_of(packed) as usize;
                    if cross_needed[val] {
                        let slot = if cross_slot[val] == NO_SLOT {
                            let new_slot = producers.len() as u16;
                            producers.push(at)?;
                            is_cross_conjunct.push(true)?;
                            cross_slot[val] = new_slot;
                            new_slot
                        } else {
                            cross_slot[val]
                        };
                        if slot_of[at as usize] == NO_SLOT {
                            slot_of[at as usize] = slot;
                            *total_members += 1;
                        }
                    }
                }
                if instr.site.is_some() {
                    continue;
                }
                let args = program.args(instr);
                for arg_index in instr.op.operands(args.len()) {
                    if !is_conditional_arg(program, instr, arg_index) {
                        spine_stack.push((args[arg_index], false))?;
                    }
                }
            }
        }
    }

    drop(conjunct_count);
    drop(last_conjunct);
    drop(spine_stack);

    // Pass 4: run intra-conjunct dominator-scoped CSE across all conjuncts in a
    // single linear pass, unwinding scope state between conjuncts.
    assign_scoped_slots(
        program,
        conjuncts.iter().map(|c| c.instr),
        true,
        val_ids,
        allocator,
        slot_of,
        producers,
        is_cross_conjunct,
        total_members,
    )?;

    Ok(())
}

/// Whether an instruction is worth assigning a runtime CSE slot.
///
/// Excludes leaves (`Column`, `Constant`, `Bind`), lists, held values (already
/// evaluated once per execution), `Op::Ref`/`Op::Let` zero-cost aliases, and
/// impure / non-value instructions.
#[inline]
fn is_eligible(instr: &Instr, is_pure: bool) -> bool {
    if !is_pure || instr.is_held || instr.op.is_list() {
        return false;
    }
    if !instr.ty.vector_width().is_some_and(|w| w > 0) {
        return false;
    }
    !matches!(
        instr.op,
        Op::Column { .. }
            | Op::Constant { .. }
            | Op::Bind { .. }
            | Op::Ref
            | Op::Let
            | Op::Ordered(_)
            | Op::Forward
            | Op::Through(_)
    )
}

/// Whether `consumer` may safely alias `producer`'s vector regarding both `VARCHAR`
/// arenas and `Role::AnyStorage` wide-decimal storage widths.
///
/// - For `VARCHAR`, direct writers to a specific output arena (`arena >= Texts::OUTPUTS`)
///   must only alias producers writing to that same output arena so each `OutputBuffer`
///   retains an independent arena for `Values::share_column` and `Lifetime::Values`.
/// - For `Role::AnyStorage` wide decimals (`DECIMAL128` vs `DECIMAL256`, which happens
///   when a root's storage is widened in-place by `Builder::read_as` while an interior
///   copy stays narrowed to `DECIMAL128`), aliasing succeeds whenever both are compactable
///   and the producer emits compact 64-bit values (`eval.rs` dynamically falls back to
///   evaluating `consumer` if the producer emits wide values of a different byte width).
#[inline]
fn is_alias_compatible(program: &Program, producer: u16, consumer: u16) -> KernelResult<bool> {
    let src = program.instr(producer as usize)?;
    let dst = program.instr(consumer as usize)?;
    if src.ty != dst.ty && !(src.is_compactable && dst.is_compactable) {
        return Ok(false);
    }
    if dst.ty != SqlType::VARCHAR || dst.arena == Texts::SCRATCH {
        return Ok(true);
    }
    Ok(src.arena == dst.arena)
}

/// Canonical type key for hashing/equality: `Role::AnyStorage` wide decimals
/// (`DECIMAL128 | DECIMAL256`) that are compactable normalize to their scale so a
/// root widened to `DECIMAL256` by `Builder::read_as` still matches an interior
/// `DECIMAL128` occurrence of the exact same computation (e.g. TPC-H Q01).
#[inline]
fn canonical_ty_key(instr: &Instr) -> u64 {
    let is_any_storage_wide = instr.is_compactable
        && matches!(instr.ty.tag(), tag::DECIMAL128 | tag::DECIMAL256)
        && matches!(
            instr.op,
            Op::Kernel(k) | Op::Guarded { kernel: k, .. } if k.role == Role::AnyStorage
        );
    if is_any_storage_wide {
        (1u64 << 63) | (instr.ty.decimal_scale() as u64)
    } else {
        instr.ty.code() as u32 as u64
    }
}

/// Whether operand `arg_index` of `instr` may evaluate on a narrowed selection rather
/// than the full selection of `instr` (assuming no batch input column errors, since CSE
/// is disabled when `batch.has_input_errors()`).
#[inline]
fn is_conditional_arg(program: &Program, instr: &Instr, arg_index: usize) -> bool {
    match instr.op {
        Op::And | Op::Or | Op::Case { .. } | Op::Choose { .. } | Op::Coalesce => arg_index > 0,
        Op::Guarded { first, .. } => {
            // `eval.rs` only narrows a `Guarded` op's other operands when at least one of
            // them can fail; otherwise all operands evaluate unconditionally on `frame.sel`.
            arg_index != first as usize
                && program.args(instr).iter().enumerate().any(|(i, &arg)| {
                    i != first as usize
                        && program
                            .instrs()
                            .get(arg as usize)
                            .is_none_or(|a| a.can_fail)
                })
        }
        Op::Staged { staging, .. } => {
            // Stage 0 operands evaluate on the node's own selection; later stages
            // evaluate on a narrowed selection.
            !(0..)
                .map_while(|at| (staging.operand)(0, at))
                .any(|idx| idx == arg_index)
        }
        _ => false,
    }
}

fn constant_view(program: &Program, at: u32) -> KernelResult<View> {
    let words = program.constant(at)?;
    let mut raw = [0u8; MAX_WIDTH];
    for (chunk, &word) in raw.as_chunks_mut().0.iter_mut().zip(words) {
        *chunk = word.to_le_bytes();
    }
    Ok(View::of_value_bytes(&raw))
}

#[inline]
fn hash_role(role: Role) -> u64 {
    match role {
        Role::Any => 0,
        Role::AnyStorage => 1,
        Role::Negation => 2,
        Role::Decoding => 3,
        Role::DirectEq { width, is_negated } => {
            4 | ((width as u64) << 8) | ((is_negated as u64) << 16)
        }
    }
}

#[inline]
fn hash_kernel(mut h: u64, kernel: crate::kernel::expr::registry::Kernel) -> u64 {
    h = fold_word(h, kernel.run as usize as u64);
    let bits = (kernel.can_fail as u64)
        | ((kernel.takes_compact as u64) << 1)
        | (hash_role(kernel.role) << 4);
    fold_word(h, bits)
}

#[inline]
fn eq_kernel(
    a: crate::kernel::expr::registry::Kernel,
    b: crate::kernel::expr::registry::Kernel,
) -> bool {
    std::ptr::fn_addr_eq(a.run, b.run)
        && a.can_fail == b.can_fail
        && a.role == b.role
        && a.takes_compact == b.takes_compact
}

fn hash_instr(program: &Program, instr: &Instr, val_ids: &[u32]) -> KernelResult<u64> {
    let mut h = COLUMNS_SEED;
    h = fold_word(h, canonical_ty_key(instr));
    h = fold_word(h, instr.declared.code() as u32 as u64);
    h = fold_word(h, (instr.flags & SEMANTIC_FLAGS) as u64);

    match instr.op {
        Op::Column { index } => {
            h = fold_word(h, 1);
            h = fold_word(h, index as u64);
        }
        Op::Constant { at } => {
            h = fold_word(h, 2);
            if instr.ty.is_variable() {
                let view = constant_view(program, at)?;
                let head = View::words(&[view])[0][0];
                h = fold_word(h, head);
                if !view.is_null() {
                    // SAFETY: constant views point into `program.pool()`, valid for `program`.
                    let bytes = unsafe { view.bytes(instr.ty) };
                    h = fold_word(h, hash_var(bytes));
                }
            } else {
                let words = program.constant(at)?;
                for &word in words {
                    h = fold_word(h, word);
                }
            }
        }
        Op::ConstantList { offset, length, count } => {
            h = fold_word(h, 3);
            h = fold_word(h, count as u64);
            let start = offset as usize;
            let end = start.saturating_add(length as usize);
            let bytes = program.pool().get(start..end).unwrap_or_default();
            h = fold_word(h, hash_var(bytes));
        }
        Op::Bind { slot } => {
            h = fold_word(h, 4);
            h = fold_word(h, slot as u64);
        }
        Op::BindList { slot } => {
            h = fold_word(h, 5);
            h = fold_word(h, slot as u64);
        }
        Op::Kernel(kernel) => {
            h = fold_word(h, 6);
            h = hash_kernel(h, kernel);
        }
        Op::Reversed(kernel) => {
            h = fold_word(h, 7);
            h = hash_kernel(h, kernel);
        }
        Op::Guarded { kernel, first, guard } => {
            h = fold_word(h, 8);
            h = hash_kernel(h, kernel);
            h = fold_word(h, first as u64);
            h = fold_word(h, guard as usize as u64);
        }
        Op::Staged { kernel, staging } => {
            h = fold_word(h, 9);
            h = hash_kernel(h, kernel);
            h = fold_word(h, staging.operand as usize as u64);
            h = fold_word(h, staging.keep as usize as u64);
        }
        Op::Prepared(p) => {
            h = fold_word(h, 10);
            h = fold_word(h, p.prepare as usize as u64);
            h = fold_word(h, p.setup.bits());
            let meta = (p.can_fail as u64)
                | ((p.may_cut as u64) << 1)
                | ((p.is_interning as u64) << 2)
                | ((p.is_varchar_null as u64) << 3)
                | (p.column.map_or(0xFFu64, |c| c as u64) << 8);
            h = fold_word(h, meta);
        }
        Op::And => h = fold_word(h, 11),
        Op::Or => h = fold_word(h, 12),
        Op::Case { has_else } => h = fold_word(h, 13 | ((has_else as u64) << 8)),
        Op::Choose { has_else } => h = fold_word(h, 14 | ((has_else as u64) << 8)),
        Op::Coalesce => h = fold_word(h, 15),
        Op::Let => h = fold_word(h, 16),
        Op::Ordered(_) | Op::Ref | Op::Forward | Op::Through(_) => h = fold_word(h, 17),
    }

    let imms = program.imms(instr);
    h = fold_word(h, imms.len() as u64);
    for &imm in imms {
        h = fold_word(h, imm as u64);
    }

    let args = program.args(instr);
    h = fold_word(h, args.len() as u64);
    for &arg in args {
        h = fold_word(h, val_id_of(val_ids[arg as usize]) as u64);
    }

    Ok(finish_columns(h))
}

fn eq_instr(program: &Program, a: &Instr, b: &Instr, val_ids: &[u32]) -> KernelResult<bool> {
    if canonical_ty_key(a) != canonical_ty_key(b)
        || a.declared != b.declared
        || (a.flags & SEMANTIC_FLAGS) != (b.flags & SEMANTIC_FLAGS)
    {
        return Ok(false);
    }

    let args_a = program.args(a);
    let args_b = program.args(b);
    if args_a.len() != args_b.len() {
        return Ok(false);
    }
    for (&arg_a, &arg_b) in args_a.iter().zip(args_b.iter()) {
        if val_id_of(val_ids[arg_a as usize]) != val_id_of(val_ids[arg_b as usize]) {
            return Ok(false);
        }
    }

    if program.imms(a) != program.imms(b) {
        return Ok(false);
    }

    let same_op = match (a.op, b.op) {
        (Op::Column { index: i1 }, Op::Column { index: i2 }) => i1 == i2,
        (Op::Constant { at: c1 }, Op::Constant { at: c2 }) => {
            if a.ty.is_variable() {
                let v1 = constant_view(program, c1)?;
                let v2 = constant_view(program, c2)?;
                let h1 = View::words(&[v1])[0][0];
                let h2 = View::words(&[v2])[0][0];
                if h1 != h2 {
                    false
                } else if v1.is_null() {
                    true
                } else {
                    // SAFETY: constant views point into `program.pool()`, valid for `program`.
                    unsafe { v1.bytes(a.ty) == v2.bytes(b.ty) }
                }
            } else {
                program.constant(c1)? == program.constant(c2)?
            }
        }
        (
            Op::ConstantList { offset: o1, length: l1, count: n1 },
            Op::ConstantList { offset: o2, length: l2, count: n2 },
        ) => {
            if n1 != n2 || l1 != l2 {
                false
            } else {
                let s1 = program
                    .pool()
                    .get(o1 as usize..o1 as usize + l1 as usize)
                    .unwrap_or_default();
                let s2 = program
                    .pool()
                    .get(o2 as usize..o2 as usize + l2 as usize)
                    .unwrap_or_default();
                s1 == s2
            }
        }
        (Op::Bind { slot: s1 }, Op::Bind { slot: s2 }) => s1 == s2,
        (Op::BindList { slot: s1 }, Op::BindList { slot: s2 }) => s1 == s2,
        (Op::Kernel(k1), Op::Kernel(k2)) | (Op::Reversed(k1), Op::Reversed(k2)) => {
            eq_kernel(k1, k2)
        }
        (
            Op::Guarded { kernel: k1, first: f1, guard: g1 },
            Op::Guarded { kernel: k2, first: f2, guard: g2 },
        ) => eq_kernel(k1, k2) && f1 == f2 && std::ptr::fn_addr_eq(g1, g2),
        (Op::Staged { kernel: k1, staging: s1 }, Op::Staged { kernel: k2, staging: s2 }) => {
            eq_kernel(k1, k2)
                && std::ptr::fn_addr_eq(s1.operand, s2.operand)
                && std::ptr::fn_addr_eq(s1.keep, s2.keep)
        }
        (Op::Prepared(p1), Op::Prepared(p2)) => {
            std::ptr::fn_addr_eq(p1.prepare, p2.prepare)
                && p1.setup == p2.setup
                && p1.column == p2.column
                && p1.can_fail == p2.can_fail
                && p1.may_cut == p2.may_cut
                && p1.is_interning == p2.is_interning
                && p1.is_varchar_null == p2.is_varchar_null
        }
        (Op::And, Op::And)
        | (Op::Or, Op::Or)
        | (Op::Coalesce, Op::Coalesce)
        | (Op::Let, Op::Let) => true,
        (Op::Case { has_else: e1 }, Op::Case { has_else: e2 })
        | (Op::Choose { has_else: e1 }, Op::Choose { has_else: e2 }) => e1 == e2,
        _ => false,
    };

    Ok(same_op)
}
