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

package io.questdb.legacy.griffin;

import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Mutable;
import org.jetbrains.annotations.TestOnly;

/**
 * The ordering edges that RIGHT, FULL OUTER and SPLICE joins add to the join level that SqlOptimiser orders,
 * each stored once. A RIGHT or FULL join takes its whole logical prefix as its master, so every model before
 * it is an ordering parent of the join, a pin, except the models that a forward reference leaves unpinned. A
 * non-equi RIGHT or FULL join also runs before every later join that consumes its rows, a consumer edge. Every
 * master-nulling join (RIGHT, FULL or SPLICE) also runs before every later promoted implied-key LEFT join.
 * One edge per pair in the join contexts and dependencies made a chain of such joins keep a quadratic
 * number of ints in the pooled sets and lists of each compiler. The store keeps instead:
 * <ul>
 *     <li>a bit per join whose whole prefix it pins;</li>
 *     <li>for a join that leaves some prefix models unpinned, a bit per prefix model, parent-major in blocks
 *     of 64 such joins: the word of a parent in a block holds a bit for each join of the block that the
 *     parent runs before, so the dependents of a model take one word per block to read;</li>
 *     <li>the consumer edges as a rule: every recorded non-equi join, see
 *     {@link #addNullingJoinBoundary(int)}, is a parent of every later consumer, see
 *     {@link #addNullingJoinConsumer(int)} and {@link #addInForceNullingConsumer(int)};</li>
 *     <li>the implied-key LEFT join edges as a rule: every recorded master-nulling join, see
 *     {@link #addMasterNullingJoin(int)}, is an in-force parent of every later implied-key LEFT join, see
 *     {@link #addImpliedKeyLeftJoin(int)}.</li>
 * </ul>
 * Pending consumer edges added via {@link #addNullingJoinConsumer(int)} stay pending until
 * {@link #putConsumerEdgesInForce()}: SqlOptimiser applies them at its first ordering pass, as it applies the
 * edges it records without applying them, and before that only the readers that ask for pending edges see
 * them. Pins, in-force consumer edges added via {@link #addInForceNullingConsumer(int)}, and implied-key LEFT
 * join edges are in force as soon as they are recorded. Every reader yields each edge once, so an edge covered
 * by more than one rule counts once.
 * The parent and dependent cursors are fields, used one at a time. The store belongs to one SqlOptimiser,
 * which belongs to one compiler, which serves one thread at a time.
 */
public final class OuterJoinOrderingEdges implements Mutable {
    private static final int DEPENDENTS_CONSUMER = 2;
    private static final int DEPENDENTS_DONE = 4;
    private static final int DEPENDENTS_IMPLIED_KEY_LEFT = 3;
    private static final int DEPENDENTS_PARTIAL = 1;
    private static final int DEPENDENTS_WHOLE_PREFIX = 0;
    private static final int PARENTS_CONSUMER = 1;
    private static final int PARENTS_DONE = 3;
    private static final int PARENTS_IMPLIED_KEY_LEFT = 2;
    private static final int PARENTS_PINS = 0;
    // clear() gives the partial pin words back past this capacity, which no ordinary statement reaches: a
    // level of 2,048 joins that each leave a prefix model unpinned fills half of it
    private static final int PARTIAL_PIN_WORDS_TRIM_CAPACITY = 1 << 16;
    // bit c: the model at c consumes the rows of an earlier non-equi RIGHT/FULL join
    private final LongList consumerWords = new LongList();
    // bit c: the promoted implied-key LEFT join at c must execute after every earlier master-nulling join
    private final LongList impliedKeyLeftWords = new LongList();
    // bit c: subset of consumerWords whose edges from earlier nullingBoundaryWords are in force immediately
    private final LongList inForceConsumerWords = new LongList();
    // bit r: the master-nulling join (RIGHT/FULL/SPLICE) at r must execute before every later implied-key LEFT join
    private final LongList masterNullingWords = new LongList();
    // bit r: the non-equi RIGHT/FULL join at r is a parent of every later consumer
    private final LongList nullingBoundaryWords = new LongList();
    // by block of 64 partial joins: the position of the first word of the block in partialPinWords
    private final IntList partialBlockStarts = new IntList();
    // by ordinal, in ascending order: the model index of the join that leaves some prefix models unpinned
    private final IntList partialBoundaries = new IntList();
    // by model index, sized on the first partial join of a level: the ordinal of the model's partial join, or -1
    private final IntList partialOrdinals = new IntList();
    // by ordinal: the number of prefix models that the join pins
    private final IntList partialPinCounts = new IntList();
    // Blocks of words, see partialBlockStarts: a block holds a word per parent model below the last join of the
    // block, and bit (ordinal & 63) of the word of parent p is set when the join of the ordinal pins p.
    private final LongList partialPinWords = new LongList();
    // bit b: the join at b pins every model before it
    private final LongList wholePrefixWords = new LongList();
    private long dependentBits;
    private int dependentBlock;
    private int dependentNext;
    private int dependentParent;
    private int dependentPhase;
    // the lowest model index of masterNullingWords, or modelCount when it holds none
    private int firstMasterNulling;
    // the lowest model index of nullingBoundaryWords, or modelCount when it holds none
    private int firstNullingBoundary;
    // true once the level records an edge: the readers of a level without them return at once
    private boolean hasEdges;
    private boolean hasParentConsumerPhase;
    private boolean hasParentImpliedKeyLeftPhase;
    private boolean isConsumerEdgeInForce;
    private boolean isParentWholePrefix;
    // the highest model index of consumerWords, or -1 when it holds none
    private int lastConsumer;
    // the highest model index of impliedKeyLeftWords, or -1 when it holds none
    private int lastImpliedKeyLeft;
    // the highest model index of inForceConsumerWords, or -1 when it holds none
    private int lastInForceConsumer;
    // the highest model index of wholePrefixWords, or -1 when it holds none
    private int lastWholePrefix;
    private int modelCount;
    private int parentChild;
    private int parentNext;
    private int parentOrdinal;
    private int parentPhase;
    private long pinCount;
    private int wordCount;

    public OuterJoinOrderingEdges() {
        of(0);
    }

    /**
     * Sets every bit in [fromInclusive, toExclusive) in visitedWords and marks newly added bits in toExpandWords.
     */
    public static void setBitsInRange(int fromInclusive, int toExclusive, LongList visitedWords, LongList toExpandWords) {
        if (fromInclusive >= toExclusive) {
            return;
        }
        final int startWord = fromInclusive >>> 6;
        final int endWord = (toExclusive - 1) >>> 6;
        for (int w = startWord; w <= endWord; w++) {
            long mask = -1L;
            if (w == startWord) {
                mask &= (-1L << fromInclusive);
            }
            if (w == endWord && (toExclusive & 63) != 0) {
                mask &= (1L << toExclusive) - 1;
            }
            final long prev = visitedWords.getQuick(w);
            final long added = mask & ~prev;
            if (added != 0) {
                visitedWords.setQuick(w, prev | added);
                toExpandWords.setQuick(w, toExpandWords.getQuick(w) | added);
            }
        }
    }

    public void addImpliedKeyLeftJoin(int childIndex) {
        setBit(impliedKeyLeftWords, childIndex);
        lastImpliedKeyLeft = Math.max(lastImpliedKeyLeft, childIndex);
        if (firstMasterNulling < lastImpliedKeyLeft) {
            hasEdges = true;
        }
    }

    public void addInForceNullingConsumer(int consumerIndex) {
        setBit(consumerWords, consumerIndex);
        setBit(inForceConsumerWords, consumerIndex);
        lastConsumer = Math.max(lastConsumer, consumerIndex);
        lastInForceConsumer = Math.max(lastInForceConsumer, consumerIndex);
        if (firstNullingBoundary < consumerIndex) {
            hasEdges = true;
        }
    }

    public void addMasterNullingJoin(int boundaryIndex) {
        setBit(masterNullingWords, boundaryIndex);
        firstMasterNulling = Math.min(firstMasterNulling, boundaryIndex);
        if (firstMasterNulling < lastImpliedKeyLeft) {
            hasEdges = true;
        }
    }

    public void addNullingJoinBoundary(int boundaryIndex) {
        setBit(nullingBoundaryWords, boundaryIndex);
        firstNullingBoundary = Math.min(firstNullingBoundary, boundaryIndex);
        hasEdges = true;
    }

    public void addNullingJoinConsumer(int consumerIndex) {
        setBit(consumerWords, consumerIndex);
        lastConsumer = Math.max(lastConsumer, consumerIndex);
    }

    @Override
    public void clear() {
        of(0);
        if (partialPinWords.capacity() > PARTIAL_PIN_WORDS_TRIM_CAPACITY) {
            partialPinWords.restoreInitialCapacity();
        }
    }

    @TestOnly
    public int getBufferCapacity() {
        return consumerWords.capacity() + impliedKeyLeftWords.capacity() + inForceConsumerWords.capacity()
                + masterNullingWords.capacity() + nullingBoundaryWords.capacity() + partialBlockStarts.capacity()
                + partialBoundaries.capacity() + partialPinCounts.capacity() + partialPinWords.capacity()
                + partialOrdinals.capacity() + wholePrefixWords.capacity();
    }

    /**
     * Returns the number of parents in force of the model at childIndex.
     */
    public int getParentCount(int childIndex) {
        if (!hasEdges) {
            return 0;
        }
        if (isWholePrefixPinned(childIndex)) {
            return childIndex;
        }
        final int ordinal = getPartialOrdinal(childIndex);
        int count = ordinal != -1 ? partialPinCounts.getQuick(ordinal) : 0;
        final boolean hasConsumer = firstNullingBoundary < childIndex
                && isBitSet(isConsumerEdgeInForce ? consumerWords : inForceConsumerWords, childIndex);
        if (hasConsumer) {
            count += getConsumerParentCount(childIndex, ordinal);
        }
        if (firstMasterNulling < childIndex && isBitSet(impliedKeyLeftWords, childIndex)) {
            count += getImpliedKeyLeftParentCount(childIndex, ordinal, hasConsumer);
        }
        return count;
    }

    public int getPartialBlockCount() {
        return partialBlockStarts.size();
    }

    public int getPartialOrdinal(int boundaryIndex) {
        return partialOrdinals.size() > 0 ? partialOrdinals.getQuick(boundaryIndex) : -1;
    }

    @TestOnly
    public int getPartialPinWordCapacity() {
        return partialPinWords.capacity();
    }

    @TestOnly
    public int getPartialPinWordCount() {
        return partialPinWords.size();
    }

    @TestOnly
    public long getPinCount() {
        return pinCount;
    }

    /**
     * Returns true when the model at parentIndex has a dependent in force.
     */
    public boolean hasDependents(int parentIndex) {
        if (!hasEdges) {
            return false;
        }
        if (lastWholePrefix > parentIndex) {
            return true;
        }
        for (int block = 0, n = partialBlockStarts.size(); block < n; block++) {
            if (parentIndex < getPartialBlockLength(block) && partialPinWords.getQuick(partialBlockStarts.getQuick(block) + parentIndex) != 0) {
                return true;
            }
        }
        final int activeLastConsumer = isConsumerEdgeInForce ? lastConsumer : lastInForceConsumer;
        if (activeLastConsumer > parentIndex && isBitSet(nullingBoundaryWords, parentIndex)) {
            return true;
        }
        return lastImpliedKeyLeft > parentIndex && isBitSet(masterNullingWords, parentIndex);
    }

    public boolean hasEdges() {
        return hasEdges;
    }

    public boolean hasNullingBoundaryInRange(int fromInclusive, int toExclusive) {
        if (fromInclusive >= toExclusive || firstNullingBoundary >= toExclusive) {
            return false;
        }
        final int next = nextSetBit(nullingBoundaryWords, fromInclusive);
        return next != -1 && next < toExclusive;
    }

    public boolean hasNullingJoinConsumerAfter(int boundaryIndex) {
        return lastConsumer > boundaryIndex;
    }

    /**
     * Returns true when the model at childIndex has a parent in force or, with isPendingIncluded, a pending one.
     */
    public boolean hasParents(int childIndex, boolean isPendingIncluded) {
        final LongList activeConsumers = (isConsumerEdgeInForce || isPendingIncluded) ? consumerWords : inForceConsumerWords;
        return hasEdges && (isWholePrefixPinned(childIndex)
                || getPartialOrdinal(childIndex) != -1
                || (firstNullingBoundary < childIndex && isBitSet(activeConsumers, childIndex))
                || (firstMasterNulling < childIndex && isBitSet(impliedKeyLeftWords, childIndex)));
    }

    /**
     * Returns true when the store holds the edge from parentIndex to childIndex in force or, with
     * isPendingIncluded, pending.
     */
    public boolean isEdge(int parentIndex, int childIndex, boolean isPendingIncluded) {
        if (!hasEdges || parentIndex >= childIndex) {
            return false;
        }
        if (isWholePrefixPinned(childIndex)) {
            return true;
        }
        final int ordinal = getPartialOrdinal(childIndex);
        final LongList activeConsumers = (isConsumerEdgeInForce || isPendingIncluded) ? consumerWords : inForceConsumerWords;
        return (ordinal != -1 && isPartialPin(parentIndex, ordinal))
                || (isBitSet(activeConsumers, childIndex) && isBitSet(nullingBoundaryWords, parentIndex))
                || (firstMasterNulling <= parentIndex && lastImpliedKeyLeft >= childIndex
                && isBitSet(impliedKeyLeftWords, childIndex) && isBitSet(masterNullingWords, parentIndex));
    }

    public boolean isWholePrefixPinned(int boundaryIndex) {
        return isBitSet(wholePrefixWords, boundaryIndex);
    }

    /**
     * Returns the next dependent in force of the model that {@link #ofDependents(int)} names, or -1 after the
     * last one. The dependents of the pins come first, the joins that pin the whole prefix in ascending order,
     * then the others, followed by the consumers and implied-key LEFT joins not already yielded by an earlier
     * phase.
     */
    public int nextDependent() {
        if (dependentPhase == DEPENDENTS_WHOLE_PREFIX) {
            final int boundaryIndex = nextSetBit(wholePrefixWords, dependentNext);
            if (boundaryIndex != -1) {
                dependentNext = boundaryIndex + 1;
                return boundaryIndex;
            }
            dependentPhase = DEPENDENTS_PARTIAL;
        }
        if (dependentPhase == DEPENDENTS_PARTIAL) {
            while (dependentBits == 0 && ++dependentBlock < partialBlockStarts.size()) {
                if (dependentParent < getPartialBlockLength(dependentBlock)) {
                    dependentBits = partialPinWords.getQuick(partialBlockStarts.getQuick(dependentBlock) + dependentParent);
                }
            }
            if (dependentBits != 0) {
                final int ordinal = (dependentBlock << 6) + Long.numberOfTrailingZeros(dependentBits);
                dependentBits &= dependentBits - 1;
                return partialBoundaries.getQuick(ordinal);
            }
            final int activeLastConsumer = isConsumerEdgeInForce ? lastConsumer : lastInForceConsumer;
            if (activeLastConsumer > dependentParent && isBitSet(nullingBoundaryWords, dependentParent)) {
                dependentPhase = DEPENDENTS_CONSUMER;
            } else if (lastImpliedKeyLeft > dependentParent && isBitSet(masterNullingWords, dependentParent)) {
                dependentPhase = DEPENDENTS_IMPLIED_KEY_LEFT;
            } else {
                dependentPhase = DEPENDENTS_DONE;
            }
            dependentNext = dependentParent + 1;
        }
        if (dependentPhase == DEPENDENTS_CONSUMER) {
            final LongList activeConsumers = isConsumerEdgeInForce ? consumerWords : inForceConsumerWords;
            for (int c = nextSetBit(activeConsumers, dependentNext); c != -1; c = nextSetBit(activeConsumers, c + 1)) {
                if (!isPin(dependentParent, c)) {
                    dependentNext = c + 1;
                    return c;
                }
            }
            if (lastImpliedKeyLeft > dependentParent && isBitSet(masterNullingWords, dependentParent)) {
                dependentPhase = DEPENDENTS_IMPLIED_KEY_LEFT;
                dependentNext = dependentParent + 1;
            } else {
                dependentPhase = DEPENDENTS_DONE;
            }
        }
        if (dependentPhase == DEPENDENTS_IMPLIED_KEY_LEFT) {
            final int activeLastConsumer = isConsumerEdgeInForce ? lastConsumer : lastInForceConsumer;
            final LongList activeConsumers = isConsumerEdgeInForce ? consumerWords : inForceConsumerWords;
            final boolean hasConsumerFromParent = activeLastConsumer > dependentParent && isBitSet(nullingBoundaryWords, dependentParent);
            for (int c = nextSetBit(impliedKeyLeftWords, dependentNext); c != -1; c = nextSetBit(impliedKeyLeftWords, c + 1)) {
                if (!isPin(dependentParent, c) && (!hasConsumerFromParent || !isBitSet(activeConsumers, c))) {
                    dependentNext = c + 1;
                    return c;
                }
            }
            dependentPhase = DEPENDENTS_DONE;
        }
        return -1;
    }

    public int nextNullingBoundary(int fromInclusive) {
        return nextSetBit(nullingBoundaryWords, fromInclusive);
    }

    /**
     * Returns the next parent of the model that {@link #ofParents(int, boolean)} names, or -1 after the last
     * one: the pins in ascending order, then the consumer edges, then the master-nulling parents of an
     * implied-key LEFT join, each yielded once.
     */
    public int nextParent() {
        if (parentPhase == PARENTS_DONE) {
            return -1;
        }
        if (parentPhase == PARENTS_PINS) {
            if (isParentWholePrefix) {
                if (parentNext < parentChild) {
                    return parentNext++;
                }
                parentPhase = PARENTS_DONE;
                return -1;
            }
            if (parentOrdinal != -1) {
                while (parentNext < parentChild) {
                    final int parentIndex = parentNext++;
                    if (isPartialPin(parentIndex, parentOrdinal)) {
                        return parentIndex;
                    }
                }
            }
            if (hasParentConsumerPhase) {
                parentPhase = PARENTS_CONSUMER;
                parentNext = 0;
            } else if (hasParentImpliedKeyLeftPhase) {
                parentPhase = PARENTS_IMPLIED_KEY_LEFT;
                parentNext = 0;
            } else {
                parentPhase = PARENTS_DONE;
                return -1;
            }
        }
        if (parentPhase == PARENTS_CONSUMER) {
            for (int r = nextSetBit(nullingBoundaryWords, parentNext); r != -1 && r < parentChild; r = nextSetBit(nullingBoundaryWords, r + 1)) {
                if (parentOrdinal == -1 || !isPartialPin(r, parentOrdinal)) {
                    parentNext = r + 1;
                    return r;
                }
            }
            if (hasParentImpliedKeyLeftPhase) {
                parentPhase = PARENTS_IMPLIED_KEY_LEFT;
                parentNext = 0;
            } else {
                parentPhase = PARENTS_DONE;
                return -1;
            }
        }
        if (parentPhase == PARENTS_IMPLIED_KEY_LEFT) {
            for (int r = nextSetBit(masterNullingWords, parentNext); r != -1 && r < parentChild; r = nextSetBit(masterNullingWords, r + 1)) {
                if ((parentOrdinal == -1 || !isPartialPin(r, parentOrdinal))
                        && (!hasParentConsumerPhase || !isBitSet(nullingBoundaryWords, r))) {
                    parentNext = r + 1;
                    return r;
                }
            }
            parentPhase = PARENTS_DONE;
        }
        return -1;
    }

    /**
     * Starts the edges of a join level of modelCount models. A level that records no edge writes to no buffer.
     */
    public void of(int modelCount) {
        this.modelCount = modelCount;
        wordCount = (modelCount + 63) >>> 6;
        consumerWords.clear();
        impliedKeyLeftWords.clear();
        inForceConsumerWords.clear();
        masterNullingWords.clear();
        nullingBoundaryWords.clear();
        partialBlockStarts.clear();
        partialBoundaries.clear();
        partialPinCounts.clear();
        partialPinWords.clear();
        partialOrdinals.clear();
        wholePrefixWords.clear();
        firstMasterNulling = modelCount;
        firstNullingBoundary = modelCount;
        hasEdges = false;
        isConsumerEdgeInForce = false;
        lastConsumer = -1;
        lastImpliedKeyLeft = -1;
        lastInForceConsumer = -1;
        lastWholePrefix = -1;
        pinCount = 0;
    }

    /**
     * Starts reading the dependents in force of the model at parentIndex, see {@link #nextDependent()}.
     */
    public void ofDependents(int parentIndex) {
        dependentParent = parentIndex;
        dependentNext = parentIndex + 1;
        dependentPhase = hasEdges ? DEPENDENTS_WHOLE_PREFIX : DEPENDENTS_DONE;
        dependentBlock = -1;
        dependentBits = 0;
    }

    /**
     * Starts reading the parents in force of the model at childIndex or, with isPendingIncluded, its pending
     * parents too, see {@link #nextParent()}.
     */
    public void ofParents(int childIndex, boolean isPendingIncluded) {
        parentPhase = hasEdges ? PARENTS_PINS : PARENTS_DONE;
        if (hasEdges) {
            parentChild = childIndex;
            parentNext = 0;
            isParentWholePrefix = isWholePrefixPinned(childIndex);
            parentOrdinal = getPartialOrdinal(childIndex);
            // the whole prefix holds every consumer and implied-key-left edge into the model
            final LongList activeConsumers = (isConsumerEdgeInForce || isPendingIncluded) ? consumerWords : inForceConsumerWords;
            hasParentConsumerPhase = !isParentWholePrefix
                    && firstNullingBoundary < childIndex && isBitSet(activeConsumers, childIndex);
            hasParentImpliedKeyLeftPhase = !isParentWholePrefix
                    && firstMasterNulling < childIndex && isBitSet(impliedKeyLeftWords, childIndex);
        }
    }

    /**
     * When childIndex is an implied-key LEFT join, sets every master-nulling parent bit in
     * [fromInclusive, childIndex) in visitedWords and marks newly added bits in toExpandWords.
     * Returns true when childIndex is an implied-key LEFT join.
     */
    public boolean orImpliedKeyLeftParents(
            int childIndex,
            int fromInclusive,
            LongList visitedWords,
            LongList toExpandWords
    ) {
        if (!isBitSet(impliedKeyLeftWords, childIndex)) {
            return false;
        }
        if (firstMasterNulling < childIndex) {
            orWordsInRange(
                    masterNullingWords,
                    Math.max(fromInclusive, firstMasterNulling),
                    childIndex,
                    visitedWords,
                    toExpandWords
            );
        }
        return true;
    }

    /**
     * When childIndex is an active consumer of non-equi RIGHT/FULL joins, sets every nulling
     * boundary parent bit in [fromInclusive, childIndex) in visitedWords and marks newly added
     * bits in toExpandWords. Returns true when childIndex is an active consumer.
     */
    public boolean orInForceConsumerParents(
            int childIndex,
            int fromInclusive,
            LongList visitedWords,
            LongList toExpandWords
    ) {
        final LongList activeConsumers = isConsumerEdgeInForce ? consumerWords : inForceConsumerWords;
        if (!isBitSet(activeConsumers, childIndex)) {
            return false;
        }
        if (firstNullingBoundary < childIndex) {
            orWordsInRange(
                    nullingBoundaryWords,
                    Math.max(fromInclusive, firstNullingBoundary),
                    childIndex,
                    visitedWords,
                    toExpandWords
            );
        }
        return true;
    }

    /**
     * Sets every unvisited parent bit p in [fromInclusive, blockLength) that is pinned by any
     * partial-pin boundary in block whose ordinal bit is set in blockMask. Newly visited bits
     * are also marked in toExpandWords. Returns the highest word index updated in toExpandWords,
     * or -1 when no new parent was added.
     */
    public int orPartialBlockParents(
            int block,
            long blockMask,
            int fromInclusive,
            LongList visitedWords,
            LongList toExpandWords
    ) {
        final int limit = getPartialBlockLength(block);
        if (fromInclusive >= limit || blockMask == 0) {
            return -1;
        }
        final int blockStart = partialBlockStarts.getQuick(block);
        final int startWord = fromInclusive >>> 6;
        final int endWord = (limit - 1) >>> 6;
        int highestUpdatedWord = -1;
        for (int w = startWord; w <= endWord; w++) {
            long unvisited = ~visitedWords.getQuick(w);
            if (w == startWord) {
                unvisited &= (-1L << fromInclusive);
            }
            if (w == endWord && (limit & 63) != 0) {
                unvisited &= (1L << limit) - 1;
            }
            if (unvisited == 0) {
                continue;
            }
            long newlyVisited = 0;
            final int baseParent = blockStart + (w << 6);
            while (unvisited != 0) {
                final int bitIdx = Long.numberOfTrailingZeros(unvisited);
                unvisited &= unvisited - 1;
                if ((partialPinWords.getQuick(baseParent + bitIdx) & blockMask) != 0) {
                    newlyVisited |= (1L << bitIdx);
                }
            }
            if (newlyVisited != 0) {
                visitedWords.setQuick(w, visitedWords.getQuick(w) | newlyVisited);
                toExpandWords.setQuick(w, toExpandWords.getQuick(w) | newlyVisited);
                highestUpdatedWord = w;
            }
        }
        return highestUpdatedWord;
    }

    /**
     * Pins the models before the join at boundaryIndex except the ones in unpinned, which holds only models
     * before the join. Returns false when unpinned holds every model before the join, which leaves the join
     * without pins. Joins that leave some models unpinned come in ascending order of their index.
     */
    public boolean pinPrefix(int boundaryIndex, IntHashSet unpinned) {
        final int unpinnedCount = unpinned.size();
        if (unpinnedCount == 0) {
            pinWholePrefix(boundaryIndex);
            return true;
        }
        if (unpinnedCount == boundaryIndex) {
            return false;
        }
        assert unpinnedCount < boundaryIndex && !isWholePrefixPinned(boundaryIndex);
        if (partialOrdinals.size() == 0) {
            partialOrdinals.setAll(modelCount, -1);
        }
        final int ordinal = partialBoundaries.size();
        assert ordinal == 0 || partialBoundaries.getLast() < boundaryIndex;
        partialOrdinals.setQuick(boundaryIndex, ordinal);
        partialBoundaries.add(boundaryIndex);
        partialPinCounts.add(boundaryIndex - unpinnedCount);
        // The block of the ordinal is the last block, which holds a word per model below the last join of the
        // block so far, a join before this one: the block grows by the words of the models from that join on.
        final int blockStart;
        final int blockEnd = partialPinWords.size();
        if ((ordinal & 63) == 0) {
            blockStart = blockEnd;
            partialBlockStarts.add(blockStart);
        } else {
            blockStart = partialBlockStarts.getQuick(ordinal >>> 6);
        }
        assert blockStart + boundaryIndex > blockEnd;
        partialPinWords.setPos(blockStart + boundaryIndex);
        partialPinWords.fill(blockEnd, blockStart + boundaryIndex, 0);
        hasEdges = true;
        final long bit = 1L << ordinal;
        for (int parentIndex = 0; parentIndex < boundaryIndex; parentIndex++) {
            if (unpinned.excludes(parentIndex)) {
                final int wordIndex = blockStart + parentIndex;
                partialPinWords.setQuick(wordIndex, partialPinWords.getQuick(wordIndex) | bit);
            }
        }
        pinCount += boundaryIndex - unpinnedCount;
        return true;
    }

    /**
     * Pins every model before the join at boundaryIndex. Pinning a join again changes nothing.
     */
    public void pinWholePrefix(int boundaryIndex) {
        assert boundaryIndex > 0 && getPartialOrdinal(boundaryIndex) == -1;
        if (!isWholePrefixPinned(boundaryIndex)) {
            setBit(wholePrefixWords, boundaryIndex);
            lastWholePrefix = Math.max(lastWholePrefix, boundaryIndex);
            pinCount += boundaryIndex;
            hasEdges = true;
        }
    }

    public void putConsumerEdgesInForce() {
        isConsumerEdgeInForce = true;
    }

    // the number of set bits below index
    private static int countBitsBelow(LongList words, int index) {
        if (words.size() == 0) {
            return 0;
        }
        int count = 0;
        final int lastWord = index >>> 6;
        for (int w = 0; w < lastWord; w++) {
            count += Long.bitCount(words.getQuick(w));
        }
        if ((index & 63) != 0) {
            count += Long.bitCount(words.getQuick(lastWord) & ((1L << index) - 1));
        }
        return count;
    }

    private static boolean isBitSet(LongList words, int index) {
        return words.size() > 0 && (words.getQuick(index >>> 6) & (1L << index)) != 0;
    }

    // the lowest set bit at or after from, or -1
    private static int nextSetBit(LongList words, int from) {
        int w = from >>> 6;
        final int n = words.size();
        if (w >= n) {
            return -1;
        }
        long word = words.getQuick(w) & (-1L << from);
        while (word == 0) {
            if (++w == n) {
                return -1;
            }
            word = words.getQuick(w);
        }
        return (w << 6) + Long.numberOfTrailingZeros(word);
    }

    private static void orWordsInRange(
            LongList src,
            int fromInclusive,
            int toExclusive,
            LongList visitedWords,
            LongList toExpandWords
    ) {
        if (fromInclusive >= toExclusive || src.size() == 0) {
            return;
        }
        final int startWord = fromInclusive >>> 6;
        final int lastWord = (toExclusive - 1) >>> 6;
        final int endWord = Math.min(lastWord, src.size() - 1);
        for (int w = startWord; w <= endWord; w++) {
            long mask = src.getQuick(w);
            if (mask == 0) {
                continue;
            }
            if (w == startWord) {
                mask &= (-1L << fromInclusive);
            }
            if (w == lastWord && (toExclusive & 63) != 0) {
                mask &= (1L << toExclusive) - 1;
            }
            final long prev = visitedWords.getQuick(w);
            final long added = mask & ~prev;
            if (added != 0) {
                visitedWords.setQuick(w, prev | added);
                toExpandWords.setQuick(w, toExpandWords.getQuick(w) | added);
            }
        }
    }

    // the number of consumer edges in force into the consumer at childIndex that are not pins
    private int getConsumerParentCount(int childIndex, int ordinal) {
        if (ordinal == -1) {
            return countBitsBelow(nullingBoundaryWords, childIndex);
        }
        int count = 0;
        for (int r = nextSetBit(nullingBoundaryWords, 0); r != -1 && r < childIndex; r = nextSetBit(nullingBoundaryWords, r + 1)) {
            if (!isPartialPin(r, ordinal)) {
                count++;
            }
        }
        return count;
    }

    // the number of master-nulling parents of the implied-key LEFT join at childIndex not already counted
    private int getImpliedKeyLeftParentCount(int childIndex, int ordinal, boolean hasConsumer) {
        if (ordinal == -1 && !hasConsumer) {
            return countBitsBelow(masterNullingWords, childIndex);
        }
        int count = 0;
        for (int r = nextSetBit(masterNullingWords, 0); r != -1 && r < childIndex; r = nextSetBit(masterNullingWords, r + 1)) {
            if ((ordinal == -1 || !isPartialPin(r, ordinal)) && (!hasConsumer || !isBitSet(nullingBoundaryWords, r))) {
                count++;
            }
        }
        return count;
    }

    private int getPartialBlockLength(int block) {
        final int end = block + 1 < partialBlockStarts.size() ? partialBlockStarts.getQuick(block + 1) : partialPinWords.size();
        return end - partialBlockStarts.getQuick(block);
    }

    // parentIndex is before the join of the ordinal
    private boolean isPartialPin(int parentIndex, int ordinal) {
        return (partialPinWords.getQuick(partialBlockStarts.getQuick(ordinal >>> 6) + parentIndex) & (1L << ordinal)) != 0;
    }

    // parentIndex is before childIndex
    private boolean isPin(int parentIndex, int childIndex) {
        if (isWholePrefixPinned(childIndex)) {
            return true;
        }
        final int ordinal = getPartialOrdinal(childIndex);
        return ordinal != -1 && isPartialPin(parentIndex, ordinal);
    }

    private void setBit(LongList words, int index) {
        if (words.size() == 0) {
            words.seed(wordCount, 0);
        }
        final int w = index >>> 6;
        words.setQuick(w, words.getQuick(w) | (1L << index));
    }
}
