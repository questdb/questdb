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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.std.DirectIntIntHashMap;
import io.questdb.std.DirectIntIntPagedMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Translates probe-side SYMBOL join keys into the build table's symbol key domain, so that the
 * frozen build stores the build's own keys and the probe loop compares plain INT keys. The
 * translation is lazy by default: a probe key resolves the first time a worker meets it, and a
 * probe key the frame never reads costs nothing. A probe that reads many distinct keys against a
 * small build dictionary would then look up far more texts than the build holds, so in that case
 * the translation opens filled from the build side instead: each build key looks its text up in
 * the probe dictionary once, the direction in which the serial join's SymbolTranslatingRecord
 * translates; see
 * {@link #of(StaticSymbolTable, StaticSymbolTable, boolean, long, boolean, BuildKeyCursor, int, MemoryTracker, SqlExecutionCircuitBreaker)}.
 * <p>
 * Every worker shares one translation, because an entry is a function of the two dictionaries
 * and the frozen build alone. The parallel hash join fills it from the keys that its build holds
 * into a hash map, the build map, which holds the build key of each probe key whose text a build
 * row holds, so it grows with the build's keys, not the probe dictionary. Otherwise the
 * translation is a cache, a dense, tracked native array indexed by probe symbol key and sized by
 * the probe dictionary: filled from the build for the fused GROUP BY, or opened unresolved for
 * either operator, in which case two
 * workers that fill the same entry write the same value, so the race is benign and no
 * synchronization is needed. The build map and a cache filled from the build hold no unresolved
 * entry, so the workers only read them. The owner opens either through {@link #of} before it
 * publishes the first probe task, so the publication that hands a worker its task also makes
 * their contents visible to it. Any failure in {@link #of} releases them; {@link #close}
 * releases them and leaves the instance reusable.
 * <p>
 * Opening the shared translation costs work and memory, whatever the probe reads, so it opens only
 * for a probe that reads enough rows: for the parallel hash join, at least one row per four keys
 * of the build when it would fill the build map, and one row per probe key when it would open the
 * cache unresolved; for the fused GROUP BY, at least one row per 256 probe keys; see
 * {@link #of(StaticSymbolTable, StaticSymbolTable, boolean, long, boolean, BuildKeyCursor, int, MemoryTracker, SqlExecutionCircuitBreaker)}.
 * For a probe of fewer rows, the translator allocates nothing, and each {@link View} translates
 * through a lazy cache of its own instead, as the ordinary join's SymbolTranslatingRecord does:
 * it opens on the view's first miss, keeps each probe key it resolves, and stops allocating once
 * it holds {@code cairo.sql.join.symbol.translation.cache.capacity} entries. A view's cache is
 * the view's slot's alone, which one thread uses at a time, and charges the translator's tracker.
 * A caller that opened the translation for the first rows of a probe, which may read on, widens it
 * to the rows it then reads, see {@link #widen(long, SqlExecutionCircuitBreaker)}, which opens the
 * shared translation once those rows reach it.
 * <p>
 * The dictionaries are not shared. Each worker translates through its own {@link View}, which
 * holds that worker's pair of symbol tables and reads the shared translation, or its own cache.
 */
public final class SymbolKeyTranslator implements QuietCloseable {
    // The build map starts as small as the window join's map of symbol keys, at the same load
    // factor, and doubles as the fill puts entries in it.
    private static final int BUILD_MAP_INITIAL_CAPACITY = 16;
    // The build map keys each entry by the probe key plus one, so that its empty key is 0, which a
    // probe key of the map, nonnegative and below Integer.MAX_VALUE, never yields.
    private static final int BUILD_MAP_KEY_SHIFT = 1;
    private static final double BUILD_MAP_LOAD_FACTOR = 0.5;
    // Clearing checks the breaker once per MiB, as the build's buffers do.
    private static final long FILL_CHUNK_SIZE = 1024 * 1024;
    // Filling from the build checks the breaker once per 1,024 build keys.
    private static final int FILL_FROM_BUILD_CHECK_MASK = 1024 - 1;
    // Caps the serial work that filling the fused GROUP BY's cache from the build adds when a
    // selective probe reads few keys. A lookup in an eligible probe dictionary of a million texts
    // took 0.1 to 0.5 us, so under the default settings, 32,768 build keys against such a
    // dictionary added 5 to 15 ms to a selective query, 12 ms at the median. The parallel hash
    // join's build map has no such cap: it opens only for a probe whose rows would cost the views'
    // caches about as much as the fill, see JOIN_BUILD_MAP_MAX_BUILD_KEYS_PER_PROBE_ROW.
    private static final int FILL_FROM_BUILD_MAX_KEY_COUNT = 32_768;
    // Fills from the build only when the probe dictionary holds at most two texts per unit of
    // its declared capacity, as auto-scaling keeps every column after a commit: by default it
    // raises the capacity of a column that holds more than 0.8 texts per unit to more than half
    // the column's text count. A table's symbol map hashes its texts into capacity / 2 buckets,
    // so a lookup then scans four texts or fewer on average. With auto-scaling disabled, a column
    // can grow far past its capacity, and a lookup scans every text of a long bucket: a million
    // texts at capacity 256 took about 120 us a lookup.
    private static final int FILL_FROM_BUILD_MAX_PROBE_LOAD = 2;
    // Fills from the build only when that takes at most an eighth of the lookups that resolving
    // every probe key would. A smaller probe dictionary resolves its keys through a cache that it
    // sizes, which costs little.
    private static final int FILL_FROM_BUILD_MIN_PROBE_RATIO = 8;
    // The parallel hash join's build map fills in the build dictionary's key order when the build holds at
    // least one key per this many texts of its dictionary, and in the order that the build yields its keys
    // otherwise. Over real symbol maps of 500,000 build texts, a lookup took 71 to 128 ns in the dictionary's
    // order and 463 to 514 ns in a hash table's order while the build held a key per one to four texts, and
    // the order made no consistent difference from a key per 16 texts on. The dictionary's order takes a
    // bitmap of its keys, a bit per text, at most two bytes per build key.
    private static final int FILL_IN_KEY_ORDER_MAX_TEXTS_PER_BUILD_KEY = 16;
    // The parallel hash join's build map opens only for a probe that reads at least one row per this
    // many build keys. The fill looks each build text up in the probe dictionary on the owner, as the
    // serial plan's build does, which took about 50 ns a text in a dictionary of 10M texts, while the
    // views' caches cost about 200 ns per distinct probe key that rows read out of the dictionary's
    // order, and less in its order. Over 50,000 build keys and rows of distinct keys out of the
    // dictionary's order, the views took less time than the fill up to about 12,500 rows, and more
    // from 25,000, on two workers, on 23, and on two workers that share one CPU alike. Measured with
    // ParallelHashJoinBenchmark's SYMBOL_10M_SHUFFLED_PREFIX_D50K.
    private static final int JOIN_BUILD_MAP_MAX_BUILD_KEYS_PER_PROBE_ROW = 4;
    // The parallel hash join's shared cache, opened unresolved, makes the views' lookups itself, so it
    // spares the views only their repeats of a key across slots, and costs no less than their caches
    // until the probe reads about one row per two probe keys, under either allocator; it opens for at
    // least one row per probe key. Measured with ParallelHashJoinBenchmark's SYMBOL_10M_PREFIX_D50K
    // before the build map existed, when that shape's 50,000 build keys opened the cache unresolved.
    private static final int JOIN_UNRESOLVED_CACHE_MAX_KEYS_PER_PROBE_ROW = 1;
    // The fused GROUP BY's shared cache opens only for a probe that reads at least one row per this
    // many probe keys. Before the bound, it opened for every probe, so below it the views only spare
    // the cache's clear, and at it the views' lookups would cost about what the clear does on warm
    // pages.
    private static final int SHARED_CACHE_MAX_KEYS_PER_PROBE_ROW = 256;
    // Translated keys are nonnegative, VALUE_IS_NULL or VALUE_NOT_FOUND, never -1.
    private static final int UNRESOLVED = -1;
    // Closed, and holding no memory, until the parallel hash join opens it; a probe key it lacks
    // reads VALUE_NOT_FOUND.
    private final DirectIntIntHashMap buildMap = new DirectIntIntHashMap(
            BUILD_MAP_INITIAL_CAPACITY,
            BUILD_MAP_LOAD_FACTOR,
            0,
            SymbolTable.VALUE_NOT_FOUND,
            MemoryTag.NATIVE_JOIN_MAP,
            false
    );
    // Scratch deduplication set for sparse composite-key builds whose cursor can repeat a SYMBOL
    // key; closed right after fillBuildMapInCursorOrder() and in close().
    private final DirectIntIntHashMap seenBuildKeys = new DirectIntIntHashMap(
            BUILD_MAP_INITIAL_CAPACITY,
            BUILD_MAP_LOAD_FACTOR,
            0,
            0,
            MemoryTag.NATIVE_JOIN_MAP,
            false
    );
    // The parallel hash join's keys of the frozen build, which a translation that left the views to
    // their own caches keeps with its dictionaries for widen(); null otherwise.
    @Nullable
    private BuildKeyCursor buildKeyCursor;
    // The dictionaries of a translation that left the views to their own caches, which widen() opens
    // the shared translation over; null otherwise.
    @Nullable
    private StaticSymbolTable buildKeyTable;
    private long cacheAddress;
    // The probe keys that the shared translation covers: those of the probe dictionary when it opened.
    private int cacheKeyCount;
    private long cacheSize;
    // True when the open translation is the build map, which the parallel hash join filled.
    private boolean isBuildMapped;
    private boolean isFilledFromBuild;
    // How the translation that left the views to their own caches was opened, which widen() opens
    // the shared translation by; false otherwise.
    private boolean isParallelHashJoin;
    private boolean isProbeDictionaryEligible;
    // True when the probe reads too few rows for the shared translation, so each view caches on its own.
    private boolean isSlotCached;
    @Nullable
    private MemoryTracker memoryTracker;
    @Nullable
    private StaticSymbolTable probeKeyTable;
    // The entries past which a view's own cache stops allocating.
    private int slotCacheCapacity;

    /**
     * Returns true when the translation may fill from the build through this probe dictionary,
     * which is the probe input's shared symbol table for the key column, not a view of it. Only a
     * table's own symbol map qualifies, and only while it holds at most two texts per unit of
     * its declared capacity:
     * <ul>
     *     <li>The fill writes a build key at the probe key that keyOf() returns for its text, so
     *     the dictionary must hold each text under one key. A symbol map does: its writer appends
     *     a text only after looking it up. A live view served from memory overlays its table's
     *     map with the texts it interned since, and that overlay can hold a text under two keys,
     *     so a probe row may carry the key the fill never writes.</li>
     *     <li>The fill makes a lookup per build key on the owner before the first probe task, so
     *     a lookup must cost what the lazy path's lookups cost. A symbol map's keyOf() scans one
     *     hash bucket, and the bucket grows with the texts per unit of capacity. Auto-scaling
     *     keeps a column within the limit, so it binds only where auto-scaling is disabled or
     *     has not yet run.</li>
     * </ul>
     * Any other dictionary, null included, translates lazily, as before the fill existed.
     */
    public static boolean isEligibleProbeDictionary(@Nullable SymbolTable probeDictionary) {
        return probeDictionary instanceof SymbolMapReaderImpl symbolMap
                && symbolMap.getSymbolCount() <= (long) symbolMap.getSymbolCapacity() * FILL_FROM_BUILD_MAX_PROBE_LOAD;
    }

    @Override
    public void close() {
        if (cacheAddress != 0) {
            cacheAddress = Unsafe.free(cacheAddress, cacheSize, MemoryTag.NATIVE_JOIN_MAP, memoryTracker);
        }
        buildMap.close();
        seenBuildKeys.close();
        cacheSize = 0;
        cacheKeyCount = 0;
        isBuildMapped = false;
        isFilledFromBuild = false;
        isSlotCached = false;
        slotCacheCapacity = 0;
        memoryTracker = null;
        probeKeyTable = null;
        buildKeyTable = null;
        buildKeyCursor = null;
        isProbeDictionaryEligible = false;
        isParallelHashJoin = false;
    }

    /**
     * Bytes that the open shared translation holds, which its tracker counts: the cache's four per
     * probe key, or the build map's eight per slot of its hash table; none when the views
     * translate through caches of their own.
     */
    public long getSizeInBytes() {
        return cacheSize + (buildMap.isOpen() ? 8L * buildMap.capacity() : 0);
    }

    /**
     * True when the open translation is the build map, which the parallel hash join fills from the
     * keys of its frozen build; false for a cache, and once it is closed.
     */
    @TestOnly
    public boolean isBuildMapped() {
        return isBuildMapped;
    }

    /**
     * True when the open translation was filled from the build dictionary, into the build map or
     * the cache; false when the cache opened unresolved, and once it is closed.
     */
    @TestOnly
    public boolean isFilledFromBuild() {
        return isFilledFromBuild;
    }

    /**
     * True when the open translator left the probe to the views' own caches and opened no shared
     * translation; false once it is closed.
     */
    @TestOnly
    public boolean isSlotCached() {
        return isSlotCached;
    }

    /**
     * Allocates an unresolved cache for the probe dictionary's current key count. A probe key
     * beyond that count, which a concurrent writer may have added, resolves uncached.
     */
    public void of(int probeKeyCount, @Nullable MemoryTracker memoryTracker, SqlExecutionCircuitBreaker circuitBreaker) {
        close();
        this.memoryTracker = memoryTracker;
        try {
            if (probeKeyCount > 0) {
                final long size = (long) probeKeyCount * Integer.BYTES;
                cacheAddress = Unsafe.malloc(size, MemoryTag.NATIVE_JOIN_MAP, memoryTracker);
                cacheSize = size;
                cacheKeyCount = probeKeyCount;
                for (long offset = 0; offset < size; offset += FILL_CHUNK_SIZE) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    Vect.memset(cacheAddress + offset, Math.min(size - offset, FILL_CHUNK_SIZE), 0xFF);
                }
            }
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * Opens the translation for a probe of {@code probeRowCount} rows over the probe dictionary's
     * current key count, which the owner's probe table reports.
     * <p>
     * The translation fills from the build when the caller found the probe dictionary eligible,
     * see {@link #isEligibleProbeDictionary(SymbolTable)}, and the probe dictionary holds at least
     * eight times as many keys as the build fills from: each of those build keys looks its text up
     * in the probe dictionary and records itself under the probe key it finds. An eligible probe
     * dictionary holds each text once, and keyOf() and valueOf() match texts exactly, so each
     * probe key then translates to the build key that resolving it lazily would have returned,
     * and VALUE_NOT_FOUND when no build text is its text. The parallel hash join fills the build
     * map from the keys that its frozen build holds, which the cursor yields, at most as many as
     * the build dictionary's, whatever their count: a probe key whose text no build row holds reads
     * VALUE_NOT_FOUND, under which the build holds no row either. The fused GROUP BY fills its cache
     * from every key of a build dictionary of at most 32,768 keys, after it set every entry to
     * VALUE_NOT_FOUND. Otherwise the cache opens unresolved, as
     * {@link #of(int, MemoryTracker, SqlExecutionCircuitBreaker)} opens it.
     * <p>
     * It opens only for a probe that reads enough rows. For the parallel hash join that is at
     * least one row per four keys that it fills from when it would fill the build map, as filling
     * it costs about what the views' lookups of that many rows of distinct keys cost, and the serial plan
     * pays the fill too, and one row per probe key when it would open the cache unresolved. For
     * the fused GROUP BY, which opened its cache for any probe before the views' caches existed,
     * it is one row per 256 probe keys. A probe of fewer rows leaves the translation to the views'
     * own caches, each of which stops allocating at {@code slotCacheCapacity} entries: the
     * translator then allocates nothing, looks no text up and checks no breaker.
     *
     * @param probeRowCount      the most probe rows whose keys the execution may translate first, or
     *                           {@code Long.MAX_VALUE} when the caller cannot tell
     * @param isParallelHashJoin true for the parallel hash join, whose serial plan translates each
     *                           build key once, false for the fused GROUP BY, which opened the shared
     *                           cache for any probe before the views' caches existed
     * @param buildKeyCursor     the keys of the parallel hash join's frozen build, which the
     *                           translator keeps for {@link #widen(long, SqlExecutionCircuitBreaker)};
     *                           null for the fused GROUP BY
     * @param slotCacheCapacity  the entries past which a view's own cache stops allocating
     */
    public void of(
            StaticSymbolTable probeKeyTable,
            StaticSymbolTable buildKeyTable,
            boolean isProbeDictionaryEligible,
            long probeRowCount,
            boolean isParallelHashJoin,
            @Nullable BuildKeyCursor buildKeyCursor,
            int slotCacheCapacity,
            @Nullable MemoryTracker memoryTracker,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        of(
                probeKeyTable,
                buildKeyTable,
                isProbeDictionaryEligible,
                probeRowCount,
                1,
                isParallelHashJoin,
                buildKeyCursor,
                slotCacheCapacity,
                memoryTracker,
                circuitBreaker
        );
    }

    /**
     * Opens the translation as {@link #of(StaticSymbolTable, StaticSymbolTable, boolean, long, boolean, BuildKeyCursor, int, MemoryTracker, SqlExecutionCircuitBreaker)}
     * does, scaling the parallel hash join's serial build-map fill threshold by
     * {@code buildMapParallelism} ({@code min(workers, probeFrames)}): slot-cached lookups run in
     * parallel across those frames, so the serial owner-thread fill pays off only once probe rows
     * reach {@code ceil(fillKeyCount * buildMapParallelism / 4)}.
     */
    public void of(
            StaticSymbolTable probeKeyTable,
            StaticSymbolTable buildKeyTable,
            boolean isProbeDictionaryEligible,
            long probeRowCount,
            int buildMapParallelism,
            boolean isParallelHashJoin,
            @Nullable BuildKeyCursor buildKeyCursor,
            int slotCacheCapacity,
            @Nullable MemoryTracker memoryTracker,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        assert isParallelHashJoin == (buildKeyCursor != null);
        final int probeKeyCount = probeKeyTable.getSymbolCount();
        final int buildKeyCount = buildKeyTable.getSymbolCount();
        // The build map takes the texts of the keys that the build holds, at most those of its
        // dictionary; the fused GROUP BY's cache takes every text of the dictionary.
        final int fillKeyCount = buildKeyCursor != null
                ? (int) Math.min(buildKeyCursor.getKeyCount(), buildKeyCount)
                : buildKeyCount;
        final boolean isFilled = isProbeDictionaryEligible && isFillableFromBuild(probeKeyCount, fillKeyCount, isParallelHashJoin);
        final boolean isInProbeReach;
        if (!isParallelHashJoin) {
            isInProbeReach = isSharedCacheInProbeReach(probeKeyCount, probeRowCount, SHARED_CACHE_MAX_KEYS_PER_PROBE_ROW);
        } else if (isFilled) {
            isInProbeReach = isBuildMapInProbeReach(fillKeyCount, probeRowCount, buildMapParallelism);
        } else {
            isInProbeReach = isSharedCacheInProbeReach(probeKeyCount, probeRowCount, JOIN_UNRESOLVED_CACHE_MAX_KEYS_PER_PROBE_ROW);
        }
        if (!isInProbeReach) {
            close();
            this.memoryTracker = memoryTracker;
            this.slotCacheCapacity = slotCacheCapacity;
            this.probeKeyTable = probeKeyTable;
            this.buildKeyTable = buildKeyTable;
            this.buildKeyCursor = buildKeyCursor;
            this.isProbeDictionaryEligible = isProbeDictionaryEligible;
            this.isParallelHashJoin = isParallelHashJoin;
            isSlotCached = true;
            return;
        }
        if (!isFilled) {
            of(probeKeyCount, memoryTracker, circuitBreaker);
            return;
        }
        close();
        this.memoryTracker = memoryTracker;
        try {
            if (isParallelHashJoin) {
                fillBuildMap(probeKeyTable, buildKeyTable, probeKeyCount, buildKeyCount, buildKeyCursor, circuitBreaker);
            } else {
                fillCache(probeKeyTable, buildKeyTable, probeKeyCount, buildKeyCount, circuitBreaker);
            }
            isFilledFromBuild = true;
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * Reopens a translation that left the views to their own caches for a probe of more rows,
     * {@code probeRowCount}, over the same dictionaries, by the rule of
     * {@link #of(StaticSymbolTable, StaticSymbolTable, boolean, long, boolean, BuildKeyCursor, int, MemoryTracker, SqlExecutionCircuitBreaker)}:
     * the shared translation opens, the build map, or the cache, filled from the build or
     * unresolved, once the rows reach it, and the translation stays as it is otherwise. Returns
     * true when the shared translation opened, after which the caller points every view at it, see
     * {@link View#rebind(SymbolKeyTranslator)}, and false when the translation is already shared,
     * or still leaves the views to their own caches. The caller widens only while no view
     * translates. On failure the translator closes, as {@code of()} does, and the views keep
     * translating through their own caches.
     */
    public boolean widen(long probeRowCount, SqlExecutionCircuitBreaker circuitBreaker) {
        return widen(probeRowCount, 1, circuitBreaker);
    }

    /**
     * Widens a slot-cached translation to {@code probeRowCount} rows across up to
     * {@code buildMapParallelism} concurrent probe frames.
     */
    public boolean widen(long probeRowCount, int buildMapParallelism, SqlExecutionCircuitBreaker circuitBreaker) {
        if (!isSlotCached) {
            return false;
        }
        assert probeKeyTable != null && buildKeyTable != null;
        // of() closes the translator first, which clears what it reopens from.
        of(
                probeKeyTable,
                buildKeyTable,
                isProbeDictionaryEligible,
                probeRowCount,
                buildMapParallelism,
                isParallelHashJoin,
                buildKeyCursor,
                slotCacheCapacity,
                memoryTracker,
                circuitBreaker
        );
        return !isSlotCached;
    }

    // The parallel hash join's build map has no cap on the keys it fills from, as it opens only for a
    // probe of one row per four of them; the fused GROUP BY's cache, which opens for a probe of one
    // row per 256 probe keys, fills only from 32,768 build keys or fewer.
    private static boolean isFillableFromBuild(int probeKeyCount, int buildKeyCount, boolean isParallelHashJoin) {
        return (isParallelHashJoin || buildKeyCount <= FILL_FROM_BUILD_MAX_KEY_COUNT)
                && (long) buildKeyCount * FILL_FROM_BUILD_MIN_PROBE_RATIO <= probeKeyCount;
    }

    // True when the probe reads at least ceil(keyCount * parallelism / JOIN_BUILD_MAP_MAX_BUILD_KEYS_PER_PROBE_ROW)
    // rows: slot-cached lookups run in parallel across min(workers, probeFrames) while build-map
    // fill runs serially on the owner.
    private static boolean isBuildMapInProbeReach(int keyCount, long probeRowCount, int parallelism) {
        final long scaled = (long) keyCount * Math.max(1, parallelism);
        return probeRowCount >= (scaled + JOIN_BUILD_MAP_MAX_BUILD_KEYS_PER_PROBE_ROW - 1) / JOIN_BUILD_MAP_MAX_BUILD_KEYS_PER_PROBE_ROW;
    }

    // True when the probe reads at least ceil(keyCount / maxKeysPerProbeRow) rows, which a dictionary
    // without keys always does. The key count is an int, so the long sum cannot overflow.
    private static boolean isSharedCacheInProbeReach(int keyCount, long probeRowCount, int maxKeysPerProbeRow) {
        return probeRowCount >= ((long) keyCount + maxKeysPerProbeRow - 1) / maxKeysPerProbeRow;
    }

    // Fills the build map from the keys that the build holds: each looks its text up in the probe
    // dictionary and records itself under the probe key it finds, below probeKeyCount. The map grows
    // with the build's texts that the probe dictionary holds. A probe key that it lacks reads
    // VALUE_NOT_FOUND, under which the build holds no row, as it holds none under the build key of a
    // text that no build row holds; one past probeKeyCount, which a concurrent writer added, resolves
    // through the dictionaries. A build of as many keys as its dictionary has texts holds every text,
    // as an unfiltered build of a table that holds the texts of its rows alone does, so the fill walks
    // the dictionary, in its order, and reads no key of the build.
    private void fillBuildMap(
            StaticSymbolTable probeKeyTable,
            StaticSymbolTable buildKeyTable,
            int probeKeyCount,
            int buildKeyCount,
            BuildKeyCursor buildKeyCursor,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        buildMap.setMemoryTracker(memoryTracker);
        buildMap.reopen();
        cacheKeyCount = probeKeyCount;
        isBuildMapped = true;
        if (buildKeyCount == 0) {
            return;
        }
        final long buildCursorKeyCount = buildKeyCursor.getKeyCount();
        if (buildKeyCursor.isDistinct() && buildCursorKeyCount >= buildKeyCount) {
            for (int buildKey = 0; buildKey < buildKeyCount; buildKey++) {
                if ((buildKey & FILL_FROM_BUILD_CHECK_MASK) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                putBuildKey(probeKeyTable, buildKeyTable, probeKeyCount, buildKey);
            }
        } else if (buildCursorKeyCount * FILL_IN_KEY_ORDER_MAX_TEXTS_PER_BUILD_KEY >= buildKeyCount) {
            fillBuildMapInKeyOrder(probeKeyTable, buildKeyTable, probeKeyCount, buildKeyCount, buildKeyCursor, circuitBreaker);
        } else {
            fillBuildMapInCursorOrder(probeKeyTable, buildKeyTable, probeKeyCount, buildKeyCount, buildKeyCursor, circuitBreaker);
        }
    }

    // Fills the build map from a build of fewer keys than one per FILL_IN_KEY_ORDER_MAX_TEXTS_PER_BUILD_KEY
    // texts of its dictionary: each distinct key that the cursor yields looks its text up, in the
    // cursor's order. A composite-key cursor can repeat a SYMBOL key, so a scratch set deduplicates it.
    private void fillBuildMapInCursorOrder(
            StaticSymbolTable probeKeyTable,
            StaticSymbolTable buildKeyTable,
            int probeKeyCount,
            int buildKeyCount,
            BuildKeyCursor buildKeyCursor,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        final boolean deduplicate = !buildKeyCursor.isDistinct();
        if (deduplicate) {
            seenBuildKeys.setMemoryTracker(memoryTracker);
            seenBuildKeys.reopen();
        }
        try {
            int lookupCount = 0;
            buildKeyCursor.toTop(circuitBreaker);
            while (buildKeyCursor.hasNext()) {
                final int buildKey = buildKeyCursor.next();
                // NULL's key, VALUE_IS_NULL, has no text, and the dictionary holds no text past its keys.
                if (buildKey < 0 || buildKey >= buildKeyCount) {
                    continue;
                }
                if (deduplicate) {
                    final int shifted = buildKey + BUILD_MAP_KEY_SHIFT;
                    final long seenIndex = seenBuildKeys.keyIndex(shifted);
                    if (seenIndex < 0) {
                        continue;
                    }
                    seenBuildKeys.putAt(seenIndex, shifted, 1);
                }
                if ((lookupCount++ & FILL_FROM_BUILD_CHECK_MASK) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                putBuildKey(probeKeyTable, buildKeyTable, probeKeyCount, buildKey);
            }
        } finally {
            if (deduplicate) {
                seenBuildKeys.close();
            }
        }
    }

    // Fills the build map from a build of at least one key per FILL_IN_KEY_ORDER_MAX_TEXTS_PER_BUILD_KEY
    // texts of its dictionary, in the dictionary's order: the keys that the cursor yields set their bits
    // in a bitmap of the dictionary's keys, cleared a MiB at a time, which also drops their repeats, and
    // each set bit looks its key's text up, in key order.
    private void fillBuildMapInKeyOrder(
            StaticSymbolTable probeKeyTable,
            StaticSymbolTable buildKeyTable,
            int probeKeyCount,
            int buildKeyCount,
            BuildKeyCursor buildKeyCursor,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        final long size = ((buildKeyCount + (long) Long.SIZE - 1) >>> 6) * Long.BYTES;
        final long bitmapAddress = Unsafe.malloc(size, MemoryTag.NATIVE_JOIN_MAP, memoryTracker);
        try {
            for (long offset = 0; offset < size; offset += FILL_CHUNK_SIZE) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                Vect.memset(bitmapAddress + offset, Math.min(size - offset, FILL_CHUNK_SIZE), 0);
            }
            buildKeyCursor.toTop(circuitBreaker);
            while (buildKeyCursor.hasNext()) {
                final int buildKey = buildKeyCursor.next();
                // NULL's key, VALUE_IS_NULL, has no text, and the dictionary holds no text past its keys.
                if (buildKey > -1 && buildKey < buildKeyCount) {
                    final long wordAddress = bitmapAddress + (long) (buildKey >>> 6) * Long.BYTES;
                    Unsafe.putLong(wordAddress, Unsafe.getLong(wordAddress) | (1L << buildKey));
                }
            }
            int lookupCount = 0;
            for (long offset = 0; offset < size; offset += Long.BYTES) {
                long word = Unsafe.getLong(bitmapAddress + offset);
                while (word != 0) {
                    final int buildKey = (int) ((offset << 3) + Long.numberOfTrailingZeros(word));
                    word &= word - 1;
                    if ((lookupCount++ & FILL_FROM_BUILD_CHECK_MASK) == 0) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                    putBuildKey(probeKeyTable, buildKeyTable, probeKeyCount, buildKey);
                }
            }
        } finally {
            Unsafe.free(bitmapAddress, size, MemoryTag.NATIVE_JOIN_MAP, memoryTracker);
        }
    }

    // Fills the fused GROUP BY's cache: every entry reads VALUE_NOT_FOUND, then each build key looks
    // its text up in the probe dictionary and writes itself at the probe key it finds.
    private void fillCache(
            StaticSymbolTable probeKeyTable,
            StaticSymbolTable buildKeyTable,
            int probeKeyCount,
            int buildKeyCount,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        if (probeKeyCount == 0) {
            return;
        }
        final long size = (long) probeKeyCount * Integer.BYTES;
        cacheAddress = Unsafe.malloc(size, MemoryTag.NATIVE_JOIN_MAP, memoryTracker);
        cacheSize = size;
        cacheKeyCount = probeKeyCount;
        final long chunkKeyCount = FILL_CHUNK_SIZE / Integer.BYTES;
        for (long key = 0; key < probeKeyCount; key += chunkKeyCount) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            Vect.setMemoryInt(cacheAddress + key * Integer.BYTES, SymbolTable.VALUE_NOT_FOUND,
                    Math.min(probeKeyCount - key, chunkKeyCount));
        }
        for (int buildKey = 0; buildKey < buildKeyCount; buildKey++) {
            if ((buildKey & FILL_FROM_BUILD_CHECK_MASK) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final CharSequence value = buildKeyTable.valueOfOnce(buildKey);
            // A key without a text is no probe text's build key, so it resolves nothing.
            if (value == null) {
                continue;
            }
            // A miss, and any key outside the cache, leaves VALUE_NOT_FOUND in place.
            final int probeKey = probeKeyTable.keyOf(value);
            if (probeKey > -1 && probeKey < probeKeyCount) {
                final long address = cacheAddress + (long) probeKey * Integer.BYTES;
                // An entry fills once, as a dictionary holds a text once. Should a build
                // dictionary hold one twice, the entry takes the key that keyOf() picks, as
                // resolving the probe key lazily does.
                Unsafe.putInt(address, Unsafe.getInt(address) == SymbolTable.VALUE_NOT_FOUND
                        ? buildKey
                        : buildKeyTable.keyOf(value));
            }
        }
    }

    // Records the build key under the probe key of its text in the build map: a key without a text, or
    // whose text the probe dictionary lacks below probeKeyCount, records nothing.
    private void putBuildKey(StaticSymbolTable probeKeyTable, StaticSymbolTable buildKeyTable, int probeKeyCount, int buildKey) {
        final CharSequence value = buildKeyTable.valueOfOnce(buildKey);
        // A key without a text is no probe text's build key, so it resolves nothing.
        if (value == null) {
            return;
        }
        final int probeKey = probeKeyTable.keyOf(value);
        if (probeKey > -1 && probeKey < probeKeyCount) {
            final long index = buildMap.keyIndex(probeKey + BUILD_MAP_KEY_SHIFT);
            // An entry fills once, as a dictionary holds a text once. Should a build dictionary
            // hold a text twice under two different keys, the entry takes the key that keyOf()
            // picks, as resolving the probe key lazily does.
            if (index > -1) {
                buildMap.putAt(index, probeKey + BUILD_MAP_KEY_SHIFT, buildKey);
            } else if (buildMap.valueAt(index) != buildKey) {
                buildMap.putAt(index, probeKey + BUILD_MAP_KEY_SHIFT, buildKeyTable.keyOf(value));
            }
        }
    }

    /**
     * One worker's translation path: its own two symbol tables over the shared translation, the
     * build map or the cache, or over a cache of its own when the translator opened neither. A view is valid while the translator stays
     * open and both tables stay open, which is one execution; the object itself survives
     * {@link #close()} and rebinds for the next execution.
     */
    public static final class View implements QuietCloseable {
        // The view's own cache starts as the ordinary join's SymbolTranslatingRecord's do: a page
        // table of 32 slots and a hash map of 16 entries, 256 bytes each.
        private static final int SLOT_CACHE_INITIAL_HASH_CAPACITY = 16;
        private static final int SLOT_CACHE_INITIAL_PAGE_TABLE_CAPACITY = 32;
        private static final double SLOT_CACHE_LOAD_FACTOR = 0.5;
        // Closed, and holding no memory, until the first miss of a view without a shared translation. A
        // probe key is never VALUE_IS_NULL there, which translate() answers first.
        private final DirectIntIntPagedMap slotCache = new DirectIntIntPagedMap(
                SLOT_CACHE_INITIAL_PAGE_TABLE_CAPACITY,
                SLOT_CACHE_INITIAL_HASH_CAPACITY,
                SLOT_CACHE_LOAD_FACTOR,
                SymbolTable.VALUE_IS_NULL,
                UNRESOLVED,
                MemoryTag.NATIVE_JOIN_MAP
        );
        // The translator's build map while it is open, which the view only reads; null otherwise.
        @Nullable
        private DirectIntIntHashMap buildMap;
        private StaticSymbolTable buildKeyTable;
        private long cacheAddress;
        private int cacheKeyCount;
        private boolean isSlotCached;
        private SymbolTable probeKeyTable;
        private int slotCacheCapacity;

        /**
         * Both tables are borrowed views of this execution's sources; the caller keeps them alive.
         * The view's own cache starts empty, under the translator's tracker: a key that a previous
         * binding cached may stand for another text in these tables.
         */
        public void of(SymbolKeyTranslator translator, SymbolTable probeKeyTable, StaticSymbolTable buildKeyTable) {
            this.buildMap = translator.isBuildMapped ? translator.buildMap : null;
            this.cacheAddress = translator.cacheAddress;
            this.cacheKeyCount = translator.cacheKeyCount;
            this.isSlotCached = translator.isSlotCached;
            this.slotCacheCapacity = translator.slotCacheCapacity;
            this.probeKeyTable = probeKeyTable;
            this.buildKeyTable = buildKeyTable;
            slotCache.close();
            slotCache.setMemoryTracker(translator.memoryTracker);
        }

        /**
         * Points the view at the shared translation that the translator's
         * {@link SymbolKeyTranslator#widen(long, SqlExecutionCircuitBreaker)} opened, over the view's
         * own tables, and releases the view's own cache, which the shared translation supersedes.
         */
        public void rebind(SymbolKeyTranslator translator) {
            assert !translator.isSlotCached;
            of(translator, probeKeyTable, buildKeyTable);
        }

        @Override
        public void close() {
            slotCache.close();
            buildMap = null;
            cacheAddress = 0;
            cacheKeyCount = 0;
            isSlotCached = false;
            probeKeyTable = null;
            buildKeyTable = null;
        }

        /**
         * Returns the build symbol key for a probe symbol key: VALUE_IS_NULL for null, and
         * VALUE_NOT_FOUND when the build dictionary lacks the text, so no build row can match.
         */
        public int translate(int probeKey) {
            if (probeKey == SymbolTable.VALUE_IS_NULL) {
                return SymbolTable.VALUE_IS_NULL;
            }
            if (probeKey < 0 || probeKey >= cacheKeyCount) {
                return translateOutsideCache(probeKey);
            }
            if (buildMap != null) {
                return buildMap.get(probeKey + BUILD_MAP_KEY_SHIFT);
            }
            final long address = cacheAddress + (long) probeKey * Integer.BYTES;
            int buildKey = Unsafe.getInt(address);
            if (buildKey == UNRESOLVED) {
                buildKey = buildKeyTable.keyOf(probeKeyTable.valueOfOnce(probeKey));
                Unsafe.putInt(address, buildKey);
            }
            return buildKey;
        }

        // A key outside the shared translation: any key of a view without one, which goes through the
        // view's own cache as SymbolTranslatingRecord's keys do, and, past the cap, stays only where its
        // page exists; or a key past the dictionary that the shared translation covers, which a
        // concurrent writer added, or a negative one, which resolves without caching.
        private int translateOutsideCache(int probeKey) {
            if (isSlotCached && probeKey > -1) {
                final int cachedBuildKey = slotCache.get(probeKey);
                if (cachedBuildKey != UNRESOLVED) {
                    return cachedBuildKey;
                }
                final int buildKey = buildKeyTable.keyOf(probeKeyTable.valueOf(probeKey));
                if (slotCache.size() < slotCacheCapacity) {
                    slotCache.reopen();
                    slotCache.put(probeKey, buildKey);
                } else {
                    slotCache.putIfPageExists(probeKey, buildKey);
                }
                return buildKey;
            }
            return buildKeyTable.keyOf(probeKeyTable.valueOf(probeKey));
        }
    }

    /**
     * The keys of one SYMBOL key column that the parallel hash join's frozen build holds, in the build
     * dictionary's key domain, from which the translation fills the build map. The cursor yields the key
     * of every build row at least once, in any order: a key may come more than once, as the SYMBOL
     * column of a composite key does, and so may NULL's key, {@link SymbolTable#VALUE_IS_NULL}. It reads
     * the frozen build of the open execution, on the owner, while no probe task runs.
     */
    public interface BuildKeyCursor {
        /**
         * The most distinct keys that the cursor yields: the frozen build's key count.
         */
        long getKeyCount();

        boolean hasNext();

        /**
         * True when the cursor yields each build symbol key at most once (a single-column SYMBOL
         * key), false when a key may repeat across composite keys.
         */
        default boolean isDistinct() {
            return true;
        }

        int next();

        /**
         * Rewinds the cursor to the build's first key. The cursor checks the circuit breaker as it
         * walks the build's storage, so that a walk of storage that holds few keys stays cancellable.
         */
        void toTop(SqlExecutionCircuitBreaker circuitBreaker);
    }
}
