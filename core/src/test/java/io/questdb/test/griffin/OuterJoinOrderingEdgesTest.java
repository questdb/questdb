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

package io.questdb.test.griffin;

import io.questdb.griffin.OuterJoinOrderingEdges;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import org.junit.Assert;
import org.junit.Test;

/**
 * The expected edges follow from the definitions: a join that pins its whole prefix has every model before it
 * as a parent, a join with unpinned models every other model before it, and a recorded non-equi join is a parent
 * of every later consumer, pending until the consumer edges are in force.
 */
public class OuterJoinOrderingEdgesTest {

    @Test
    public void testBitsetParentHelpersMatchCursorAcrossRandomGraphs() {
        final Rnd rnd = new Rnd(0xD11_CAFE_BABEL, 0x5EED_1234_5678L);
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        final IntHashSet unpinned = new IntHashSet();
        final IntHashSet refAncestors = new IntHashSet();
        final LongList visitedWords = new LongList();
        final LongList expandWords = new LongList();
        final LongList partialMasks = new LongList();
        final ObjList<IntList> explicitParents = new ObjList<>();
        final IntList seedParents = new IntList();

        // Cover word boundaries (1..210) including 63/64/65/127/128/129 and multi-block (>128) partial pins.
        final int[] sizes = {2, 8, 63, 64, 65, 128, 129, 195, 210};
        for (int s = 0; s < sizes.length; s++) {
            final int modelCount = sizes[s];
            final int wordCount = (modelCount + 63) >>> 6;
            for (int trial = 0; trial < 8; trial++) {
                edges.of(modelCount);
                explicitParents.clear();
                for (int i = 0; i < modelCount; i++) {
                    explicitParents.add(new IntList());
                }

                // Populate a rich mix of whole-prefix pins, multi-block partial pins, nulling boundaries,
                // in-force/pending consumers, master-nulling joins, and implied-key LEFT joins.
                final boolean heavyPartial = (trial & 1) == 0;
                for (int i = 1; i < modelCount; i++) {
                    final int roll = rnd.nextInt(100);
                    if (heavyPartial && roll < 75) {
                        unpinned.clear();
                        // Leave 1..min(i, 6) random prefix models unpinned.
                        final int unpinCount = 1 + rnd.nextInt(Math.min(i, 6));
                        for (int u = 0; u < unpinCount; u++) {
                            unpinned.add(rnd.nextInt(i));
                        }
                        if (unpinned.size() < i) {
                            edges.pinPrefix(i, unpinned);
                        }
                    } else if (!heavyPartial && roll < 15) {
                        edges.pinWholePrefix(i);
                    } else if (!heavyPartial && roll < 45) {
                        unpinned.clear();
                        final int unpinCount = 1 + rnd.nextInt(Math.min(i, 4));
                        for (int u = 0; u < unpinCount; u++) {
                            unpinned.add(rnd.nextInt(i));
                        }
                        if (unpinned.size() < i) {
                            edges.pinPrefix(i, unpinned);
                        }
                    }
                    if (rnd.nextInt(10) == 0) {
                        edges.addNullingJoinBoundary(i);
                    }
                    if (rnd.nextInt(10) == 0) {
                        edges.addNullingJoinConsumer(i);
                    }
                    if (rnd.nextInt(10) == 0) {
                        edges.addInForceNullingConsumer(i);
                    }
                    if (rnd.nextInt(10) == 0) {
                        edges.addMasterNullingJoin(i);
                    }
                    if (rnd.nextInt(10) == 0) {
                        edges.addImpliedKeyLeftJoin(i);
                    }
                    // Add forward and occasional backward-index explicit edges (modeling pinned LEFT -> later INNER/CROSS).
                    final int expCount = rnd.nextInt(3);
                    for (int e = 0; e < expCount; e++) {
                        int p = rnd.nextInt(modelCount);
                        if (p != i) {
                            explicitParents.getQuick(i).add(p);
                        }
                    }
                }
                if ((trial & 2) != 0) {
                    edges.putConsumerEdgesInForce();
                }

                // Verify hasDependents(p) against exact edge check across the entire level.
                for (int p = 0; p < modelCount; p++) {
                    boolean expectedDep = false;
                    for (int c = p + 1; c < modelCount; c++) {
                        if (edges.isEdge(p, c, false)) {
                            expectedDep = true;
                            break;
                        }
                    }
                    Assert.assertEquals("hasDependents(" + p + ") size=" + modelCount + " trial=" + trial, expectedDep, edges.hasDependents(p));
                }

                // Run differential BFS comparison from several random (childIndex, seedParents) queries.
                for (int q = 0; q < 6; q++) {
                    final int childIndex = 1 + rnd.nextInt(modelCount - 1);
                    seedParents.clear();
                    final int seedCount = rnd.nextInt(4);
                    for (int sp = 0; sp < seedCount; sp++) {
                        seedParents.add(rnd.nextInt(childIndex));
                    }

                    // Reference BFS via ofParents(node, false) / nextParent()
                    refAncestors.clear();
                    for (int sp = 0; sp < seedParents.size(); sp++) {
                        refAncestors.add(seedParents.getQuick(sp));
                    }
                    for (int a = -1; a < refAncestors.size(); a++) {
                        final int node = a == -1 ? childIndex : refAncestors.get(a);
                        final IntList ep = explicitParents.getQuick(node);
                        for (int k = 0, ks = ep.size(); k < ks; k++) {
                            refAncestors.add(ep.getQuick(k));
                        }
                        edges.ofParents(node, false);
                        for (int p = edges.nextParent(); p != -1; p = edges.nextParent()) {
                            refAncestors.add(p);
                        }
                    }

                    // 2-phase descending bitset BFS using the new OuterJoinOrderingEdges helpers
                    visitedWords.setPos(wordCount);
                    visitedWords.fill(0, wordCount, 0L);
                    expandWords.setPos(wordCount);
                    expandWords.fill(0, wordCount, 0L);
                    final int partialBlockCount = edges.getPartialBlockCount();
                    if (partialBlockCount > 0) {
                        partialMasks.setPos(partialBlockCount);
                        partialMasks.fill(0, partialBlockCount, 0L);
                    }
                    final int childWord = childIndex >>> 6;
                    visitedWords.setQuick(childWord, 1L << childIndex);
                    expandWords.setQuick(childWord, 1L << childIndex);
                    int w = childWord;
                    for (int sp = 0; sp < seedParents.size(); sp++) {
                        final int p = seedParents.getQuick(sp);
                        final int pw = p >>> 6;
                        final long pm = 1L << p;
                        visitedWords.setQuick(pw, visitedWords.getQuick(pw) | pm);
                        expandWords.setQuick(pw, expandWords.getQuick(pw) | pm);
                        if (pw > w) {
                            w = pw;
                        }
                    }

                    int maxWholePrefix = 0;
                    int maxInForceConsumer = 0;
                    int maxImpliedKeyLeft = 0;
                    int dirtyPartialBlockMax = -1;
                    while (true) {
                        while (w >= 0) {
                            final long word = expandWords.getQuick(w);
                            if (word == 0) {
                                w--;
                                continue;
                            }
                            final int bit = 63 - Long.numberOfLeadingZeros(word);
                            expandWords.setQuick(w, word & ~(1L << bit));
                            final int node = (w << 6) + bit;

                            final IntList ep = explicitParents.getQuick(node);
                            for (int k = 0, ks = ep.size(); k < ks; k++) {
                                final int p = ep.getQuick(k);
                                final int pw = p >>> 6;
                                final long pm = 1L << p;
                                final long prev = visitedWords.getQuick(pw);
                                if ((prev & pm) == 0) {
                                    visitedWords.setQuick(pw, prev | pm);
                                    expandWords.setQuick(pw, expandWords.getQuick(pw) | pm);
                                    if (pw > w) {
                                        w = pw;
                                    }
                                }
                            }

                            if (edges.hasEdges() && node > maxWholePrefix) {
                                if (edges.isWholePrefixPinned(node)) {
                                    OuterJoinOrderingEdges.setBitsInRange(maxWholePrefix, node, visitedWords, expandWords);
                                    maxWholePrefix = node;
                                } else {
                                    if (partialBlockCount > 0) {
                                        final int ord = edges.getPartialOrdinal(node);
                                        if (ord != -1) {
                                            final int blk = ord >>> 6;
                                            partialMasks.setQuick(blk, partialMasks.getQuick(blk) | (1L << ord));
                                            if (blk > dirtyPartialBlockMax) {
                                                dirtyPartialBlockMax = blk;
                                            }
                                        }
                                    }
                                    if (node > maxInForceConsumer
                                            && edges.orInForceConsumerParents(node, Math.max(maxInForceConsumer, maxWholePrefix), visitedWords, expandWords)) {
                                        maxInForceConsumer = node;
                                    }
                                    if (node > maxImpliedKeyLeft
                                            && edges.orImpliedKeyLeftParents(node, Math.max(maxImpliedKeyLeft, maxWholePrefix), visitedWords, expandWords)) {
                                        maxImpliedKeyLeft = node;
                                    }
                                }
                            }
                        }
                        int updatedWord = -1;
                        while (dirtyPartialBlockMax >= 0) {
                            final long mask = partialMasks.getQuick(dirtyPartialBlockMax);
                            if (mask == 0) {
                                dirtyPartialBlockMax--;
                                continue;
                            }
                            partialMasks.setQuick(dirtyPartialBlockMax, 0L);
                            updatedWord = edges.orPartialBlockParents(dirtyPartialBlockMax, mask, maxWholePrefix, visitedWords, expandWords);
                            dirtyPartialBlockMax--;
                            if (updatedWord != -1) {
                                break;
                            }
                        }
                        if (updatedWord == -1) {
                            break;
                        }
                        w = updatedWord;
                    }

                    for (int u = 0; u < modelCount; u++) {
                        if (u == childIndex) {
                            continue;
                        }
                        final boolean inBitset = (visitedWords.getQuick(u >>> 6) & (1L << u)) != 0;
                        Assert.assertEquals(
                                "ancestor mismatch node=" + u + " child=" + childIndex + " size=" + modelCount + " trial=" + trial,
                                refAncestors.contains(u),
                                inBitset
                        );
                    }
                }
            }
        }
    }

    @Test
    public void testClearTrimsPartialArenaPastThreshold() {
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        final int initialCapacity = edges.getPartialPinWordCapacity();
        // 3,998 joins that leave model 1 unpinned: the block of ordinals 64w..64w+63 holds a word per model below
        // its last join, 64w + 65, and the last block, of 30 joins, a word per model below 3,999
        edges.of(4_000);
        pinPrefixesExceptModel1(edges, 2, 3_999);
        Assert.assertEquals(32 * 62 * 61 + 65 * 62 + 3_999, edges.getPartialPinWordCount());
        Assert.assertEquals(129_053, edges.getPartialPinWordCount());
        Assert.assertTrue(edges.getPartialPinWordCapacity() > 65_536);
        edges.clear();
        Assert.assertEquals(initialCapacity, edges.getPartialPinWordCapacity());
        Assert.assertEquals(0, edges.getPartialPinWordCount());
        Assert.assertEquals(0, edges.getPinCount());

        // 2,048 such joins fill 32 blocks, 33,824 words, which the doubling of a LongList that grows a word at a
        // time, or a block at a time, holds in exactly 65,536: clear() keeps that capacity
        edges.of(2_100);
        pinPrefixesExceptModel1(edges, 2, 2_049);
        Assert.assertEquals(32 * 32 * 31 + 65 * 32, edges.getPartialPinWordCount());
        Assert.assertEquals(65_536, edges.getPartialPinWordCapacity());
        edges.clear();
        Assert.assertEquals(65_536, edges.getPartialPinWordCapacity());
        Assert.assertFalse(edges.isEdge(0, 2, true));
    }

    @Test
    public void testConsumerEdgeThatIsAlsoPinCountsOnce() {
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        edges.of(8);
        edges.pinWholePrefix(4);
        Assert.assertTrue(edges.pinPrefix(5, set(1)));
        edges.addNullingJoinConsumer(4);
        edges.addNullingJoinConsumer(5);
        edges.addNullingJoinBoundary(1);
        edges.addNullingJoinBoundary(2);
        edges.putConsumerEdgesInForce();
        // the consumer edges 1 -> 4 and 2 -> 4 are pins of 4 as well, and 2 -> 5 a pin of 5
        Assert.assertEquals(4, edges.getParentCount(4));
        Assert.assertEquals("[0, 1, 2, 3]", parents(edges, 4, false));
        // 5 leaves 1 unpinned, which the consumer edge makes a parent
        Assert.assertEquals(5, edges.getParentCount(5));
        Assert.assertEquals("[0, 2, 3, 4, 1]", parents(edges, 5, false));
        Assert.assertEquals("[4, 5]", dependents(edges, 1));
        Assert.assertEquals("[4, 5]", dependents(edges, 2));
        Assert.assertEquals("[4, 5]", dependents(edges, 0));
        Assert.assertEquals(4 + 4 + 1, sumParentCounts(edges, 8));
        Assert.assertEquals(countEdges(edges, 8), sumParentCounts(edges, 8));
    }

    @Test
    public void testConsumerEdgesPendingUntilInForce() {
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        edges.of(8);
        edges.addNullingJoinConsumer(1);
        edges.addNullingJoinConsumer(3);
        edges.addNullingJoinConsumer(5);
        edges.addNullingJoinConsumer(6);
        Assert.assertTrue(edges.hasNullingJoinConsumerAfter(5));
        Assert.assertFalse(edges.hasNullingJoinConsumerAfter(6));
        edges.addNullingJoinBoundary(2);
        edges.addNullingJoinBoundary(4);

        Assert.assertFalse(edges.isEdge(2, 3, false));
        Assert.assertTrue(edges.isEdge(2, 3, true));
        Assert.assertFalse(edges.isEdge(4, 3, true));
        // consumer 1 comes before the first boundary
        Assert.assertFalse(edges.hasParents(1, true));
        Assert.assertFalse(edges.hasParents(5, false));
        Assert.assertTrue(edges.hasParents(5, true));
        Assert.assertEquals("[]", parents(edges, 6, false));
        Assert.assertEquals("[2, 4]", parents(edges, 6, true));
        Assert.assertEquals(0, edges.getParentCount(6));
        Assert.assertFalse(edges.hasDependents(2));
        Assert.assertEquals("[]", dependents(edges, 2));
        Assert.assertEquals(0, sumParentCounts(edges, 8));

        edges.putConsumerEdgesInForce();
        Assert.assertTrue(edges.isEdge(2, 3, false));
        Assert.assertFalse(edges.isEdge(3, 5, false));
        Assert.assertEquals(2, edges.getParentCount(6));
        Assert.assertEquals(1, edges.getParentCount(3));
        Assert.assertEquals(0, edges.getParentCount(1));
        Assert.assertEquals("[2, 4]", parents(edges, 6, false));
        Assert.assertEquals("[3, 5, 6]", dependents(edges, 2));
        Assert.assertEquals("[5, 6]", dependents(edges, 4));
        Assert.assertTrue(edges.hasDependents(4));
        Assert.assertFalse(edges.hasDependents(3));
        Assert.assertFalse(edges.hasDependents(6));
        // the children with a parent in force
        for (int c = 0; c < 8; c++) {
            Assert.assertEquals("child " + c, c == 3 || c == 5 || c == 6, edges.hasParents(c, false));
        }
        Assert.assertEquals(1 + 2 + 2, sumParentCounts(edges, 8));
        Assert.assertEquals(countEdges(edges, 8), sumParentCounts(edges, 8));
        // a boundary after the last consumer is a parent of none
        edges.addNullingJoinBoundary(7);
        Assert.assertFalse(edges.hasDependents(7));
        Assert.assertEquals("[]", dependents(edges, 7));
        Assert.assertEquals(1 + 2 + 2, sumParentCounts(edges, 8));
    }

    @Test
    public void testEmptyLevelReadsNothing() {
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        final int capacity = edges.getBufferCapacity();
        edges.of(1_000);
        edges.putConsumerEdgesInForce();
        for (int i = 0; i < 1_000; i++) {
            Assert.assertFalse(edges.hasParents(i, true));
            Assert.assertFalse(edges.hasDependents(i));
            Assert.assertFalse(edges.isWholePrefixPinned(i));
            Assert.assertFalse(edges.hasNullingJoinConsumerAfter(i));
            Assert.assertEquals(0, edges.getParentCount(i));
            edges.ofParents(i, true);
            Assert.assertEquals(-1, edges.nextParent());
            edges.ofDependents(i);
            Assert.assertEquals(-1, edges.nextDependent());
        }
        Assert.assertFalse(edges.isEdge(0, 999, true));
        Assert.assertEquals(0, sumParentCounts(edges, 1_000));
        Assert.assertEquals(0, edges.getPinCount());
        Assert.assertEquals(capacity, edges.getBufferCapacity());
    }

    @Test
    public void testImpliedKeyLeftEdgesAreInForceImmediately() {
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        edges.of(140);
        // master-nulling joins after every implied-key LEFT join create no edges
        edges.addImpliedKeyLeftJoin(2);
        edges.addMasterNullingJoin(5);
        Assert.assertFalse(edges.hasParents(2, true));
        Assert.assertFalse(edges.hasDependents(5));
        Assert.assertEquals(0, sumParentCounts(edges, 140));

        // reset and test across 64-bit word boundaries, in both insertion orders
        edges.of(140);
        edges.addMasterNullingJoin(1);
        edges.addMasterNullingJoin(63);
        edges.addMasterNullingJoin(64);
        edges.addImpliedKeyLeftJoin(2);
        edges.addImpliedKeyLeftJoin(64);
        edges.addImpliedKeyLeftJoin(130);
        // in force immediately, before putConsumerEdgesInForce()
        Assert.assertTrue(edges.isEdge(1, 2, false));
        Assert.assertFalse(edges.isEdge(63, 2, true));
        Assert.assertFalse(edges.isEdge(64, 64, true));
        Assert.assertTrue(edges.isEdge(63, 64, false));
        Assert.assertTrue(edges.isEdge(64, 130, false));
        Assert.assertEquals("[1]", parents(edges, 2, false));
        Assert.assertEquals("[1, 63]", parents(edges, 64, false));
        Assert.assertEquals("[1, 63, 64]", parents(edges, 130, false));
        Assert.assertEquals("[2, 64, 130]", dependents(edges, 1));
        Assert.assertEquals("[64, 130]", dependents(edges, 63));
        Assert.assertEquals("[130]", dependents(edges, 64));
        Assert.assertFalse(edges.hasDependents(130));
        Assert.assertEquals(1 + 2 + 3, sumParentCounts(edges, 140));
        Assert.assertEquals(countEdges(edges, 140), sumParentCounts(edges, 140));

        // of() resets implied-key LEFT state cleanly
        edges.of(10);
        Assert.assertFalse(edges.isEdge(1, 2, true));
        Assert.assertFalse(edges.hasParents(2, true));
        Assert.assertFalse(edges.hasDependents(1));
        Assert.assertEquals(0, sumParentCounts(edges, 10));
    }

    @Test
    public void testImpliedKeyLeftEdgesDeduplicateAgainstPinsAndConsumers() {
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        edges.of(10);
        edges.pinWholePrefix(4);
        Assert.assertTrue(edges.pinPrefix(5, set(1, 3)));
        edges.addNullingJoinConsumer(4);
        edges.addNullingJoinConsumer(5);
        edges.addNullingJoinConsumer(6);
        edges.addNullingJoinBoundary(1);
        edges.addNullingJoinBoundary(2);
        edges.addMasterNullingJoin(1);
        edges.addMasterNullingJoin(3);
        edges.addImpliedKeyLeftJoin(4);
        edges.addImpliedKeyLeftJoin(5);
        edges.addImpliedKeyLeftJoin(6);

        // Before putConsumerEdgesInForce(): pins + implied-key LEFT edges are in force; consumer edges are pending.
        // child 4: whole-prefix pin covers {0, 1, 2, 3}.
        Assert.assertEquals(4, edges.getParentCount(4));
        Assert.assertEquals("[0, 1, 2, 3]", parents(edges, 4, false));
        Assert.assertEquals("[0, 1, 2, 3]", parents(edges, 4, true));
        // child 5: partial pin {0, 2, 4} + implied-key LEFT {1, 3}; with pending included, consumer {1} is deduped.
        Assert.assertEquals(5, edges.getParentCount(5));
        Assert.assertEquals("[0, 2, 4, 1, 3]", parents(edges, 5, false));
        Assert.assertEquals("[0, 2, 4, 1, 3]", parents(edges, 5, true));
        // child 6: implied-key LEFT {1, 3} in force; pending adds consumer {2} while deduping {1}.
        Assert.assertEquals(2, edges.getParentCount(6));
        Assert.assertEquals("[1, 3]", parents(edges, 6, false));
        Assert.assertEquals("[1, 2, 3]", parents(edges, 6, true));
        Assert.assertEquals("[4, 5, 6]", dependents(edges, 1));
        Assert.assertEquals("[4, 5, 6]", dependents(edges, 3));
        Assert.assertEquals(4 + 5 + 2, sumParentCounts(edges, 10));
        Assert.assertEquals(countEdges(edges, 10), sumParentCounts(edges, 10));

        // After putConsumerEdgesInForce(): consumer edge 2 -> 6 joins in; 1 -> {4, 5, 6} stays counted once.
        edges.putConsumerEdgesInForce();
        Assert.assertEquals(4, edges.getParentCount(4));
        Assert.assertEquals(5, edges.getParentCount(5));
        Assert.assertEquals(3, edges.getParentCount(6));
        Assert.assertEquals("[1, 2, 3]", parents(edges, 6, false));
        Assert.assertEquals("[4, 5, 6]", dependents(edges, 1));
        Assert.assertEquals("[4, 5, 6]", dependents(edges, 2));
        Assert.assertEquals("[4, 5, 6]", dependents(edges, 3));
        Assert.assertEquals(4 + 5 + 3, sumParentCounts(edges, 10));
        Assert.assertEquals(countEdges(edges, 10), sumParentCounts(edges, 10));
    }

    @Test
    public void testInForceNullingConsumerEdgesAndDeduplication() {
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        edges.of(140);
        edges.pinWholePrefix(4);
        Assert.assertTrue(edges.pinPrefix(5, set(1, 3)));
        edges.addNullingJoinConsumer(6);
        edges.addNullingJoinConsumer(7);
        edges.addNullingJoinBoundary(1);
        edges.addNullingJoinBoundary(2);
        edges.addMasterNullingJoin(1);
        edges.addMasterNullingJoin(3);
        edges.addImpliedKeyLeftJoin(5);
        edges.addImpliedKeyLeftJoin(6);
        // 4 (whole pin), 5 (partial pin + implied-key LEFT), 6 (pending consumer + implied-key LEFT),
        // 8 (in-force consumer only, not in pending consumers beforehand), and 130 across word boundary.
        edges.addInForceNullingConsumer(4);
        edges.addInForceNullingConsumer(5);
        edges.addInForceNullingConsumer(6);
        edges.addInForceNullingConsumer(8);
        edges.addInForceNullingConsumer(130);
        // pending consumer 7 stays hidden from in-force readers until putConsumerEdgesInForce()
        Assert.assertFalse(edges.isEdge(1, 7, false));
        Assert.assertTrue(edges.isEdge(1, 7, true));
        Assert.assertFalse(edges.hasParents(7, false));
        Assert.assertTrue(edges.hasParents(7, true));
        Assert.assertEquals(0, edges.getParentCount(7));
        Assert.assertEquals("[]", parents(edges, 7, false));
        Assert.assertEquals("[1, 2]", parents(edges, 7, true));

        // in-force consumers are visible immediately and deduplicate against pins and implied-key LEFT
        Assert.assertTrue(edges.isEdge(1, 8, false));
        Assert.assertTrue(edges.isEdge(2, 8, false));
        Assert.assertTrue(edges.isEdge(2, 130, false));
        Assert.assertFalse(edges.isEdge(2, 1, false));
        Assert.assertTrue(edges.hasParents(8, false));
        Assert.assertTrue(edges.hasDependents(1));
        Assert.assertTrue(edges.hasDependents(2));
        Assert.assertEquals(4, edges.getParentCount(4));
        Assert.assertEquals(5, edges.getParentCount(5));
        // child 6 has in-force boundaries {1, 2} + implied-key LEFT {1, 3} -> {1, 2, 3} counted once
        Assert.assertEquals(3, edges.getParentCount(6));
        Assert.assertEquals("[1, 2, 3]", parents(edges, 6, false));
        Assert.assertEquals("[1, 2]", parents(edges, 8, false));
        Assert.assertEquals("[1, 2]", parents(edges, 130, false));
        Assert.assertEquals("[4, 5, 6, 8, 130]", dependents(edges, 1));
        Assert.assertEquals("[4, 5, 6, 8, 130]", dependents(edges, 2));
        Assert.assertEquals("[4, 5, 6]", dependents(edges, 3));
        Assert.assertEquals(4 + 5 + 3 + 2 + 2, sumParentCounts(edges, 140));
        Assert.assertEquals(countEdges(edges, 140), sumParentCounts(edges, 140));

        // After putConsumerEdgesInForce(): pending consumer 7 joins in; in-force consumers are not double-counted.
        edges.putConsumerEdgesInForce();
        Assert.assertEquals(2, edges.getParentCount(7));
        Assert.assertEquals("[1, 2]", parents(edges, 7, false));
        Assert.assertEquals("[4, 5, 6, 7, 8, 130]", dependents(edges, 1));
        Assert.assertEquals("[4, 5, 6, 7, 8, 130]", dependents(edges, 2));
        Assert.assertEquals(4 + 5 + 3 + 2 + 2 + 2, sumParentCounts(edges, 140));
        Assert.assertEquals(countEdges(edges, 140), sumParentCounts(edges, 140));

        // Range and cursor helpers across 64-bit word boundaries.
        edges.addNullingJoinBoundary(64);
        edges.addNullingJoinBoundary(129);
        Assert.assertFalse(edges.hasNullingBoundaryInRange(5, 5));
        Assert.assertFalse(edges.hasNullingBoundaryInRange(10, 5));
        Assert.assertFalse(edges.hasNullingBoundaryInRange(3, 64));
        Assert.assertTrue(edges.hasNullingBoundaryInRange(3, 65));
        Assert.assertTrue(edges.hasNullingBoundaryInRange(64, 65));
        Assert.assertFalse(edges.hasNullingBoundaryInRange(65, 129));
        Assert.assertTrue(edges.hasNullingBoundaryInRange(65, 130));
        Assert.assertEquals(1, edges.nextNullingBoundary(0));
        Assert.assertEquals(2, edges.nextNullingBoundary(2));
        Assert.assertEquals(64, edges.nextNullingBoundary(3));
        Assert.assertEquals(129, edges.nextNullingBoundary(65));
        Assert.assertEquals(-1, edges.nextNullingBoundary(130));

        // of() resets in-force consumer state cleanly.
        edges.of(10);
        Assert.assertFalse(edges.isEdge(1, 8, true));
        Assert.assertFalse(edges.hasParents(8, true));
        Assert.assertFalse(edges.hasDependents(1));
        Assert.assertFalse(edges.hasNullingBoundaryInRange(0, 10));
        Assert.assertEquals(-1, edges.nextNullingBoundary(0));
        Assert.assertEquals(0, sumParentCounts(edges, 10));
    }

    @Test
    public void testOfStartsEmptyLevel() {
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        edges.of(200);
        edges.pinWholePrefix(3);
        edges.pinWholePrefix(150);
        pinPrefixesExceptModel1(edges, 4, 140);
        edges.addNullingJoinConsumer(160);
        edges.addNullingJoinBoundary(150);
        edges.putConsumerEdgesInForce();
        Assert.assertTrue(edges.isEdge(150, 160, false));

        edges.of(10);
        Assert.assertEquals(0, edges.getPinCount());
        Assert.assertEquals(0, edges.getPartialPinWordCount());
        Assert.assertEquals(0, sumParentCounts(edges, 10));
        for (int i = 0; i < 10; i++) {
            Assert.assertFalse(edges.hasParents(i, true));
            Assert.assertFalse(edges.hasDependents(i));
            Assert.assertEquals("[]", parents(edges, i, true));
            Assert.assertEquals("[]", dependents(edges, i));
        }
        Assert.assertFalse(edges.isEdge(0, 3, true));
        Assert.assertFalse(edges.hasNullingJoinConsumerAfter(0));

        // the words of the earlier level hold set bits: a new block starts from zero
        Assert.assertTrue(edges.pinPrefix(6, set(2)));
        Assert.assertTrue(edges.pinPrefix(8, set(0, 7)));
        Assert.assertEquals("[0, 1, 3, 4, 5]", parents(edges, 6, false));
        Assert.assertEquals("[1, 2, 3, 4, 5, 6]", parents(edges, 8, false));
        Assert.assertEquals("[6]", dependents(edges, 0));
        Assert.assertEquals("[8]", dependents(edges, 6));
        Assert.assertEquals("[]", dependents(edges, 7));
        Assert.assertEquals(5 + 6, edges.getPinCount());
        Assert.assertEquals(8, edges.getPartialPinWordCount());
        Assert.assertEquals(5 + 6, countEdges(edges, 10));
    }

    @Test
    public void testParentCountSumMatchesEdgesInForce() {
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        edges.of(10);
        edges.pinWholePrefix(4);
        Assert.assertTrue(edges.pinPrefix(5, set(1, 3)));
        edges.addNullingJoinConsumer(0);
        edges.addNullingJoinConsumer(2);
        edges.addNullingJoinConsumer(4);
        edges.addNullingJoinConsumer(5);
        edges.addNullingJoinConsumer(6);
        edges.addNullingJoinBoundary(1);
        edges.addNullingJoinBoundary(3);
        // the pins only, while the consumer edges are pending
        Assert.assertEquals(4 + 3, sumParentCounts(edges, 10));
        Assert.assertEquals(4 + 3, edges.getPinCount());
        edges.putConsumerEdgesInForce();
        // none into 0 (before first boundary); 1 -> 2; none into 4, which pins 1 and 3;
        // 1 -> 5 and 3 -> 5, which 5 leaves unpinned; 1 -> 6 and 3 -> 6
        Assert.assertEquals(4 + 3 + 1 + 2 + 2, sumParentCounts(edges, 10));
        Assert.assertEquals(countEdges(edges, 10), sumParentCounts(edges, 10));
        Assert.assertEquals(4 + 3, edges.getPinCount());
    }

    @Test
    public void testPartialPinsAcrossBlocks() {
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        edges.of(200);
        // ordinals 0 to 129: blocks 0 and 1 full, block 2 of two joins
        pinPrefixesExceptModel1(edges, 2, 131);
        for (int b = 2; b <= 131; b++) {
            for (int p = 0; p < 200; p++) {
                Assert.assertEquals("edge " + p + " -> " + b, p < b && p != 1, edges.isEdge(p, b, false));
            }
            Assert.assertEquals(b - 1, edges.getParentCount(b));
        }
        final StringBuilder expected = new StringBuilder("[");
        for (int b = 2; b <= 131; b++) {
            expected.append(b > 2 ? ", " : "").append(b);
        }
        Assert.assertEquals(expected.append(']').toString(), dependents(edges, 0));
        Assert.assertEquals("[]", dependents(edges, 1));
        Assert.assertFalse(edges.hasDependents(1));
        Assert.assertEquals("[131]", dependents(edges, 130));
        Assert.assertFalse(edges.hasDependents(131));
        expected.setLength(0);
        expected.append("[0");
        for (int p = 2; p < 131; p++) {
            expected.append(", ").append(p);
        }
        Assert.assertEquals(expected.append(']').toString(), parents(edges, 131, false));
        // a word per model below the last join of each block: 65, 129 and 131
        Assert.assertEquals(65 + 129 + 131, edges.getPartialPinWordCount());
        // every join from 2 to 131 pins the models before it except model 1
        Assert.assertEquals(130 * 131 / 2, edges.getPinCount());
        Assert.assertEquals(edges.getPinCount(), countEdges(edges, 200));
    }

    @Test
    public void testPartialPrefixPins() {
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        edges.of(8);
        Assert.assertTrue(edges.pinPrefix(5, set(1, 3)));
        Assert.assertEquals("[0, 2, 4]", parents(edges, 5, false));
        Assert.assertEquals(3, edges.getParentCount(5));
        Assert.assertFalse(edges.isEdge(1, 5, false));
        Assert.assertTrue(edges.isEdge(2, 5, false));
        Assert.assertFalse(edges.isEdge(5, 5, false));
        Assert.assertFalse(edges.isWholePrefixPinned(5));
        Assert.assertEquals("[]", dependents(edges, 1));
        Assert.assertEquals("[5]", dependents(edges, 2));
        Assert.assertTrue(edges.hasDependents(4));
        Assert.assertFalse(edges.hasDependents(5));

        // every model before 6 unpinned: no pin
        Assert.assertFalse(edges.pinPrefix(6, set(0, 1, 2, 3, 4, 5)));
        Assert.assertFalse(edges.hasParents(6, true));
        Assert.assertEquals(0, edges.getParentCount(6));
        Assert.assertEquals("[]", parents(edges, 6, true));
        Assert.assertEquals(3, edges.getPinCount());
        Assert.assertEquals(5, edges.getPartialPinWordCount());

        // nothing unpinned: the whole prefix
        Assert.assertTrue(edges.pinPrefix(7, set()));
        Assert.assertTrue(edges.isWholePrefixPinned(7));
        Assert.assertEquals(3 + 7, edges.getPinCount());
        // the joins that pin the whole prefix come first
        Assert.assertEquals("[7, 5]", dependents(edges, 2));
        Assert.assertEquals("[7]", dependents(edges, 1));
        Assert.assertEquals(3 + 7, countEdges(edges, 8));
    }

    @Test
    public void testRepeatedLevelReusesBuffers() {
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        recordLevel(edges);
        final int capacity = edges.getBufferCapacity();
        final int pinWordCapacity = edges.getPartialPinWordCapacity();
        edges.clear();
        recordLevel(edges);
        Assert.assertEquals(capacity, edges.getBufferCapacity());
        Assert.assertEquals(pinWordCapacity, edges.getPartialPinWordCapacity());
    }

    @Test
    public void testSetBitsAndRangeMaskBoundaries() {
        final LongList visited = new LongList();
        final LongList expand = new LongList();
        visited.seed(3, 0L);
        expand.seed(3, 0L);

        // Empty and inverted ranges are no-ops.
        OuterJoinOrderingEdges.setBitsInRange(0, 0, visited, expand);
        OuterJoinOrderingEdges.setBitsInRange(64, 64, visited, expand);
        OuterJoinOrderingEdges.setBitsInRange(65, 64, visited, expand);
        Assert.assertEquals(0L, visited.getQuick(0));
        Assert.assertEquals(0L, visited.getQuick(1));
        Assert.assertEquals(0L, visited.getQuick(2));

        // Exact 64-bit word boundary [0, 64)
        OuterJoinOrderingEdges.setBitsInRange(0, 64, visited, expand);
        Assert.assertEquals(-1L, visited.getQuick(0));
        Assert.assertEquals(0L, visited.getQuick(1));
        Assert.assertEquals(-1L, expand.getQuick(0));

        // Already-visited bits must not be re-added to expand.
        expand.fill(0, 3, 0L);
        OuterJoinOrderingEdges.setBitsInRange(63, 65, visited, expand);
        Assert.assertEquals(0L, expand.getQuick(0));
        Assert.assertEquals(1L, expand.getQuick(1));
        Assert.assertEquals(1L, visited.getQuick(1));

        // Cross-word range [65, 130)
        expand.fill(0, 3, 0L);
        OuterJoinOrderingEdges.setBitsInRange(65, 130, visited, expand);
        Assert.assertEquals(-1L, visited.getQuick(1));
        Assert.assertEquals(~1L, expand.getQuick(1));
        Assert.assertEquals(3L, visited.getQuick(2));
        Assert.assertEquals(3L, expand.getQuick(2));
    }

    @Test
    public void testWholePrefixPins() {
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        edges.of(10);
        edges.pinWholePrefix(4);
        for (int p = 0; p < 10; p++) {
            Assert.assertEquals("edge " + p + " -> 4", p < 4, edges.isEdge(p, 4, false));
        }
        Assert.assertFalse(edges.isEdge(0, 3, true));
        Assert.assertTrue(edges.isWholePrefixPinned(4));
        Assert.assertFalse(edges.isWholePrefixPinned(3));
        Assert.assertEquals(4, edges.getParentCount(4));
        Assert.assertEquals("[0, 1, 2, 3]", parents(edges, 4, false));
        Assert.assertTrue(edges.hasDependents(3));
        Assert.assertFalse(edges.hasDependents(4));
        Assert.assertEquals("[4]", dependents(edges, 2));
        Assert.assertEquals(4, edges.getPinCount());
        // constrainRightAndFullJoinsAfterPrefix and recordNullingJoinPrefix both pin a non-equi join
        edges.pinWholePrefix(4);
        Assert.assertEquals(4, edges.getPinCount());
        Assert.assertEquals("[4]", dependents(edges, 2));
        Assert.assertEquals(4, countEdges(edges, 10));
        Assert.assertEquals(0, edges.getPartialPinWordCount());
    }

    @Test
    public void testWholePrefixPinsAcrossWords() {
        final OuterJoinOrderingEdges edges = new OuterJoinOrderingEdges();
        edges.of(130);
        edges.pinWholePrefix(63);
        edges.pinWholePrefix(64);
        edges.pinWholePrefix(65);
        edges.pinWholePrefix(127);
        edges.pinWholePrefix(128);
        Assert.assertEquals("[63, 64, 65, 127, 128]", dependents(edges, 62));
        Assert.assertEquals("[65, 127, 128]", dependents(edges, 64));
        Assert.assertEquals("[128]", dependents(edges, 127));
        Assert.assertFalse(edges.hasDependents(128));
        Assert.assertTrue(edges.hasDependents(127));
        Assert.assertEquals(128, edges.getParentCount(128));
        Assert.assertFalse(edges.hasParents(129, true));
        Assert.assertEquals(63 + 64 + 65 + 127 + 128, edges.getPinCount());
        Assert.assertEquals(edges.getPinCount(), countEdges(edges, 130));
    }

    // the edges in force, pair by pair
    private static long countEdges(OuterJoinOrderingEdges edges, int modelCount) {
        long count = 0;
        for (int c = 0; c < modelCount; c++) {
            for (int p = 0; p < modelCount; p++) {
                if (edges.isEdge(p, c, false)) {
                    count++;
                }
            }
        }
        return count;
    }

    private static String dependents(OuterJoinOrderingEdges edges, int parentIndex) {
        final StringBuilder sb = new StringBuilder("[");
        edges.ofDependents(parentIndex);
        for (int c = edges.nextDependent(); c != -1; c = edges.nextDependent()) {
            sb.append(sb.length() > 1 ? ", " : "").append(c);
        }
        // the cursor stays at its end
        Assert.assertEquals(-1, edges.nextDependent());
        return sb.append(']').toString();
    }

    private static String parents(OuterJoinOrderingEdges edges, int childIndex, boolean isPendingIncluded) {
        final StringBuilder sb = new StringBuilder("[");
        edges.ofParents(childIndex, isPendingIncluded);
        for (int p = edges.nextParent(); p != -1; p = edges.nextParent()) {
            sb.append(sb.length() > 1 ? ", " : "").append(p);
        }
        Assert.assertEquals(-1, edges.nextParent());
        return sb.append(']').toString();
    }

    private static void pinPrefixesExceptModel1(OuterJoinOrderingEdges edges, int fromBoundary, int toBoundary) {
        final IntHashSet unpinned = set(1);
        for (int b = fromBoundary; b <= toBoundary; b++) {
            Assert.assertTrue(edges.pinPrefix(b, unpinned));
        }
    }

    private static void recordLevel(OuterJoinOrderingEdges edges) {
        edges.of(300);
        edges.pinWholePrefix(10);
        pinPrefixesExceptModel1(edges, 11, 200);
        edges.addNullingJoinConsumer(250);
        edges.addNullingJoinBoundary(220);
        edges.addInForceNullingConsumer(255);
        edges.pinWholePrefix(220);
        edges.addMasterNullingJoin(10);
        edges.addMasterNullingJoin(220);
        edges.addImpliedKeyLeftJoin(260);
        edges.putConsumerEdgesInForce();
        Assert.assertEquals(10 + (199 * 200 / 2 - 9 * 10 / 2) + 220 + 1 + 1 + 2, sumParentCounts(edges, 300));
    }

    private static IntHashSet set(int... values) {
        final IntHashSet set = new IntHashSet();
        for (int v : values) {
            set.add(v);
        }
        return set;
    }

    // sums getParentCount across the level and checks that hasParents agrees with a positive count,
    // the invariant doReorderTables relies on when counting outer join edges
    private static long sumParentCounts(OuterJoinOrderingEdges edges, int modelCount) {
        long sum = 0;
        for (int c = 0; c < modelCount; c++) {
            final int count = edges.getParentCount(c);
            Assert.assertEquals("child " + c, count > 0, edges.hasParents(c, false));
            sum += count;
        }
        return sum;
    }
}
