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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.SingleColumnType;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TimeFrame;
import io.questdb.cairo.sql.TimeFrameCursor;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.batch.QueryBudget;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongConsumer;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.scaleTimestamp;

/**
 * Helper for navigating and searching through time frames for ASOF join lookups
 * in HORIZON JOIN queries.
 * <p>
 * Wraps a {@link TimeFrameCursor} and provides efficient ASOF-style lookups
 * (finding the last row with timestamp less or equal to target) using a combination of
 * linear scan and binary search. Maintains bookmarks for efficient subsequent lookups.
 * <p>
 * Also supports forward and backward scanning to build key-to-rowId maps for keyed ASOF JOIN.
 * Watermarks are maintained internally to track scanning progress within a frame.
 * <p>
 * The keyed lookup switches from backward-only mode to forward scan mode by the checks of
 * {@link #shouldSwitchToForwardScan}. A helper built with the window switch enabled also runs
 * {@link #shouldSwitchToForwardScanOverWindow}, and in forward scan mode it restarts the forward
 * scan at a position that {@link #countForwardGap} finds too far ahead, see the constructor. A helper
 * of a batch join also switches after a position whose backward scans read deep, as a filtered one
 * does, see {@link #forBatchJoin}.
 * In backward-only mode, it drops the key cache at a new position as a restart does, see
 * {@link #dropKeyCache}.
 * <p>
 * An optional borrowed filter excludes rows before choosing the latest match, and an optional
 * borrowed key check skips the lookup of a master row no slave row can match. Their factory or atom
 * owns, initializes and closes them; this helper never frees them.
 * <p>
 * A helper whose owner registers its key cache, see {@link #registerKeyCache}, keeps in the key cache
 * and the key miss map together as many keys as its share of the query memory limit holds, and more
 * while the query has headroom for them. Its scans cache a key only while there is room, so the cache
 * stays complete above the backward watermark: a full backward scan leaves the watermark where it is
 * and searches below it for the target key alone, and a forward scan that meets a key with no room
 * empties the cache and moves the watermark up to that row, see {@link #keyRoom}. A key of variable size takes
 * its value's bytes in the key memory of the maps on top of its entry, which the room counts as well.
 */
public class HorizonJoinTimeFrameHelper implements QueryBudget.Reclaimable, QuietCloseable {
    private static final int CIRCUIT_BREAKER_CHECK_INTERVAL = 64;
    // The peaks of the key cache are evidence that tests read, which run with assertions on, so a lookup measures them
    // only then, see getKeyPeak()
    private static final boolean IS_KEY_PEAK_MEASURED = HorizonJoinTimeFrameHelper.class.desiredAssertionStatus();
    private static final int LINEAR_SCAN_LIMIT = 64;
    // The owner of the key cache is outside a step, see enterStep(), so another thread may take its growth back
    private static final int KEY_CACHE_IDLE = 0;
    // The owner is in a step
    private static final int KEY_CACHE_IN_STEP = 1;
    // Another thread takes the growth back while the owner is outside a step
    private static final int KEY_CACHE_RECLAIMING = 2;
    // Keys a key cache's cap stays short of its slots at their load factor: a map counts the keys it takes before it
    // grows as it grows, rounding each growth down, so it may grow by itself up to a key per earlier growth sooner
    private static final int KEY_CACHE_SLOT_MARGIN = 32;
    // Key cache slots per entry that a drop of the key cache clears at most, see dropKeyCache()
    private static final int MAX_CLEARED_SLOTS_PER_KEY = 8;
    private static final long UNRESOLVED_ROW_ID = -1;
    // Bytes a variable-size key column takes in a key cache entry besides its value: the reference to the value
    private static final int VAR_KEY_COLUMN_BYTES = 16;
    // Observes the keys a key cache may hold once it grew, on the owner's thread in its step, see setKeyGrowthObserver()
    private static volatile @Nullable LongConsumer keyGrowthObserver;
    // Adaptive scan thresholds (set at construction, used by findKeyedAsOfMatch)
    private final long bwdScanAbsoluteThreshold;
    private final long bwdScanMinGap;
    private final long bwdScanSwitchFactor;
    private final @Nullable Function filter;
    // Whether a key column has a variable size, whose values the maps keep in their key memory, see heldKeys()
    private final boolean hasVarSizeKey;
    // Whether a position whose backward scans read more than the min gap times the switch factor switches to forward
    // scan mode at the next position whatever the gap, as a filter does, see the constructor
    private final boolean isDeepScanSwitchEnabled;
    // Whether the switch check also covers runs of gaps below the min gap, whether the lookup
    // restarts a forward scan over a long gap, and whether a new position in backward-only mode
    // may keep key cache entries, see the constructor
    private final boolean isWindowSwitchEnabled;
    private final @Nullable Function keyCheck;
    // The bytes of each chunk of the key memory a VARCHAR map of the key cache copies its keys into, see createKeyCache()
    private final long keyChunkBytes;
    // Bytes a key takes at most in the key cache or the key miss map, see keyEntryBytes(). 0 without join keys.
    private final long keyEntryBytes;
    // The share of the key cache's slots it fills before it grows them, see growKeyRoom()
    private final double keyLoadFactor;
    // The bytes of a key and its row, which every slot of an unordered key cache holds, see getReclaimableBytes()
    private final long keyPayloadBytes;
    // Join key -> position with no qualifying row for the key at or below it, valid for the whole cursor.
    private final @Nullable Map keyMissMap;
    private final long lookahead;
    // Scale factor for slave timestamps to normalize to nanoseconds (1 if no scaling needed)
    private final long slaveTsScale;
    // The key a backward scan searches for alone once the key cache is full, see beginSearchAlone()
    private final @Nullable Map searchedKey;
    // The rows the backward scans read since of(), see getBackwardScanRows(); the adaptive switching logic reads its
    // differences
    private long backwardScanRows;
    private int remainingBudget;
    // Backward watermark: lowest rowId we've backward-scanned (inclusive)
    private long backwardWatermark = Long.MAX_VALUE;
    // Bookmark position: where to start the next findAsOfRow search (optimization for sequential access)
    private int bookmarkedFrameIndex = -1;
    private long bookmarkedRowIndex = Long.MIN_VALUE;
    // Adaptive scan state (managed by findKeyedAsOfMatch, reset by toTop).
    // Backward scan row counter at the last drop of the key cache: the start of a position in
    // backward-only mode, a restart of the forward scan in forward scan mode
    private long bwdScanRowsAtPositionStart;
    // Backward scan row counter at the first position of the current window of small gaps
    private long bwdScanRowsAtWindowStart;
    // Distance in rows that the current window of small gaps covers
    private long bwdScanWindowGap;
    // findAsOfRow() returns cachedAsOfRowId for targets in [cachedTargetLo, cachedNextRowTs).
    // Long.MIN_VALUE in cachedNextRowTs empties the cache; in cachedAsOfRowId it caches "no row".
    private long cachedAsOfRowId = Long.MIN_VALUE;
    private long cachedNextRowTs = Long.MIN_VALUE;
    private long cachedTargetLo = Long.MAX_VALUE;
    private final BackwardScan scan = new BackwardScan();
    private final ForwardScan forwardScan = new ForwardScan();
    private final TimestampLookup timestampLookup = new TimestampLookup();
    private MatchPhase matchPhase = MatchPhase.START;
    private long filteredAsOfRowId = Long.MIN_VALUE;
    private long filteredMatchRowId = Long.MIN_VALUE;
    // No qualifying row at or below this position, valid for the whole cursor.
    private long filterMissWatermark = Long.MIN_VALUE;
    // Forward watermark: highest rowId we've forward-scanned (inclusive)
    private long forwardWatermark = Long.MIN_VALUE;
    private boolean isFilterAlwaysFalse;
    private boolean isForwardScanMode;
    // The step of the owner of the key cache and the reclaims of its growth, see enterStep()
    private final AtomicInteger keyCacheState = new AtomicInteger(KEY_CACHE_IDLE);
    // Whether the next lookup reads the key cache's share of the limit, see registerKeyCache()
    private boolean isKeyLimitPending;
    // Whether a reclaim closed the key cache, which the next lookup reopens, see giveBackKeyGrowth()
    private boolean isReclaimPending;
    // The owner's key cache, see registerKeyCache()
    private @Nullable Map keyCache;
    // The key cache's account in the budget of the query, which holds its growth past its share, see growKeyRoom()
    private final QueryBudget.Handle keyCacheAccount = new QueryBudget.Handle(QueryBudget.Kind.KEY_CACHE, this);
    // Last pressure epoch observed by the owner thread, for cooperative shrinking of optional key-cache growth
    private long observedPressureEpoch;
    // The most bytes the key cache grows by past its share after a reclaim, half the growth that reclaim took
    private long keyGrowthCeiling;
    // The times the key cache gave back its growth since registerKeyCache()
    private volatile long keyReclaims;
    // The keys of the key cache's share of the limit
    private long keyShare;
    // The most keys the key cache and the key miss map may hold together
    private long keyLimit = Long.MAX_VALUE;
    // The most bytes the maps of the key cache held together since registerKeyCache(), see mapBytes()
    private volatile long keyBytePeak;
    // The most keys the key cache and the key miss map held together since registerKeyCache()
    private volatile long keyPeak;
    // Highest bound in keyMissMap. A scan above it cannot benefit from a miss lookup.
    private long keyMissWatermark = Long.MIN_VALUE;
    private long minTimestamp = Long.MIN_VALUE;
    private long prevAsOfRowId = Long.MIN_VALUE;
    private Record record;
    // the last target of the latest run that beginRun() started; a rewind in the middle of a run keeps it
    private long runEnd = Long.MIN_VALUE;
    // ASOF position of the last drop of the key cache since toTop() that may have kept entries, or
    // Long.MIN_VALUE: key cache entries at or below it may predate the drop, see dropKeyCache()
    private long restartRowId = Long.MIN_VALUE;
    private TimeFrame timeFrame;
    private TimeFrameCursor timeFrameCursor;
    private int timestampIndex;

    public HorizonJoinTimeFrameHelper(
            CairoConfiguration configuration,
            long lookahead,
            long slaveTsScale,
            long bwdScanAbsoluteThreshold,
            long bwdScanMinGap,
            long bwdScanSwitchFactor,
            @Nullable Function filter,
            @Nullable ColumnTypes asOfJoinKeyTypes,
            @Nullable Function keyCheck
    ) {
        this(
                configuration,
                lookahead,
                slaveTsScale,
                bwdScanAbsoluteThreshold,
                bwdScanMinGap,
                bwdScanSwitchFactor,
                filter,
                asOfJoinKeyTypes,
                keyCheck,
                false
        );
    }

    /**
     * @param keyCheck              the predicate over the master row that a slave row can match it, or null when the
     *                              join looks up every key, see {@link #findKeyedAsOfMatch}
     * @param isWindowSwitchEnabled whether the switch to forward scan mode also checks runs of
     *                              gaps below the min gap, see {@link #shouldSwitchToForwardScanOverWindow}.
     *                              Without a filter, forward scan mode is sticky until
     *                              {@link #toTop()}, and a short burst of closely spaced positions
     *                              can pass the window check. A sparse stretch after the burst, or
     *                              the distance to the next offset of a batch of horizon
     *                              timestamps, would then cost a forward scan of every row in
     *                              between where backward scans read a few. A helper with the
     *                              window switch therefore also bounds its forward scans: in
     *                              forward scan mode, the lookup drops the key cache and restarts
     *                              the forward scan at a position that {@link #countForwardGap}
     *                              finds too far ahead. A toTop() before every batch does not bound
     *                              them, since one batch already spans all offsets. Only
     *                              {@link HorizonJoinMatcher} and {@link #forBatchJoin} enable it. The aggregating
     *                              HORIZON JOIN factories keep a helper's epoch for a whole page frame or
     *                              query and leave it disabled: after a switch, they scan every gap
     *                              forward unless the right-hand table has a filter. With a filter,
     *                              the lookup of any helper, with or without the window switch,
     *                              returns to backward-only mode at a position ahead when a lower
     *                              bound of the rows in between exceeds both the min gap and the
     *                              rows that backward scans read since the last clear or drop of
     *                              the key cache, see {@link #findKeyedAsOfMatch}.
     *                              In backward-only mode, a helper with the window switch drops
     *                              the key cache at a new position as a restart does, so that a
     *                              cache that one deep lookup grew does not cost a clear of its
     *                              whole capacity at every later position, see {@link #dropKeyCache}.
     */
    public HorizonJoinTimeFrameHelper(
            CairoConfiguration configuration,
            long lookahead,
            long slaveTsScale,
            long bwdScanAbsoluteThreshold,
            long bwdScanMinGap,
            long bwdScanSwitchFactor,
            @Nullable Function filter,
            @Nullable ColumnTypes asOfJoinKeyTypes,
            @Nullable Function keyCheck,
            boolean isWindowSwitchEnabled
    ) {
        this(
                configuration,
                lookahead,
                slaveTsScale,
                bwdScanAbsoluteThreshold,
                bwdScanMinGap,
                bwdScanSwitchFactor,
                filter,
                asOfJoinKeyTypes,
                keyCheck,
                isWindowSwitchEnabled,
                false,
                false
        );
    }

    /**
     * @param isKeyMemoryCounted      whether the owner registers the key cache with a tracker, which counts the key
     *                                memory of its maps against the cache's share, see {@link #createKeyCache}
     * @param isDeepScanSwitchEnabled whether a position in backward-only mode whose backward scans read more rows than
     *                                the min gap times the switch factor switches the lookup to forward scan mode at
     *                                the next position whatever the gap, as a filter does: a key that no row near the
     *                                positions holds repeats such a scan at the next position, back to the start of
     *                                the table or to its miss, while the window check waits for the min gap of
     *                                positions. Forward scan mode reads those rows once and keeps the keys it read,
     *                                so that a later search of such a key reads no row above the backward watermark,
     *                                see {@link #findKeyedAsOfMatch}
     */
    private HorizonJoinTimeFrameHelper(
            CairoConfiguration configuration,
            long lookahead,
            long slaveTsScale,
            long bwdScanAbsoluteThreshold,
            long bwdScanMinGap,
            long bwdScanSwitchFactor,
            @Nullable Function filter,
            @Nullable ColumnTypes asOfJoinKeyTypes,
            @Nullable Function keyCheck,
            boolean isWindowSwitchEnabled,
            boolean isKeyMemoryCounted,
            boolean isDeepScanSwitchEnabled
    ) {
        this.filter = filter;
        this.keyCheck = keyCheck;
        // Projection batches reset scan watermarks, but a key miss remains valid for the slave
        // cursor. Keep its bound so later batches scan only rows above it, as filtered joins do.
        this.keyMissMap = (filter != null || isWindowSwitchEnabled) && asOfJoinKeyTypes != null
                ? createKeyCache(configuration, asOfJoinKeyTypes, new SingleColumnType(ColumnType.LONG), isKeyMemoryCounted)
                : null;
        // a helper without keys may have no configuration
        this.keyPayloadBytes = asOfJoinKeyTypes != null ? keyPayloadBytes(asOfJoinKeyTypes) : 0;
        this.keyLoadFactor = asOfJoinKeyTypes != null ? configuration.getSqlFastMapLoadFactor() : 1;
        this.keyEntryBytes = (long) Math.ceil(2 * keyPayloadBytes / keyLoadFactor);
        this.keyChunkBytes = asOfJoinKeyTypes != null ? configuration.getSqlSmallMapKeyCapacity() * keyEntryBytes : 0;
        this.hasVarSizeKey = asOfJoinKeyTypes != null && hasVarSizeColumn(asOfJoinKeyTypes);
        this.searchedKey = asOfJoinKeyTypes != null ? createKeyCache(configuration, asOfJoinKeyTypes, null, isKeyMemoryCounted) : null;
        this.lookahead = lookahead;
        this.slaveTsScale = slaveTsScale;
        this.bwdScanAbsoluteThreshold = bwdScanAbsoluteThreshold;
        this.bwdScanMinGap = bwdScanMinGap;
        this.bwdScanSwitchFactor = bwdScanSwitchFactor;
        this.isWindowSwitchEnabled = isWindowSwitchEnabled;
        this.isDeepScanSwitchEnabled = isDeepScanSwitchEnabled;
    }

    /**
     * A key cache for the lookups of a helper, see {@link #registerKeyCache}: closed until reopened, it starts with room
     * for the keys of a small map and grows as its share of the query memory limit allows, so that its first allocation
     * stays within the share. When {@code isKeyMemoryCounted}, for a helper whose owner registers the cache, a VARCHAR
     * map copies the keys it keeps into chunks of that small map's size, so the key memory the share counts grows in
     * steps far below a share; otherwise into chunks of the GROUP BY allocator's default size, as other maps do.
     */
    public static Map createKeyCache(CairoConfiguration configuration, ColumnTypes keyTypes, @Nullable ColumnTypes valueTypes, boolean isKeyMemoryCounted) {
        final int keyCapacity = configuration.getSqlSmallMapKeyCapacity();
        final long heapSize = keyCapacity * keyEntryBytes(configuration, keyTypes);
        final long keyChunkSize = isKeyMemoryCounted ? heapSize : configuration.getGroupByAllocatorDefaultChunkSize();
        return MapFactory.createUnorderedMap(configuration, keyTypes, valueTypes, keyCapacity, heapSize, false, false, keyChunkSize);
    }

    /**
     * A test hook: {@code observer} sees the keys a key cache may hold each time it grows, on its owner's thread in the
     * owner's step, where a reclaim of the cache waits for the step's end; null removes it.
     */
    @TestOnly
    public static void setKeyGrowthObserver(@Nullable LongConsumer observer) {
        keyGrowthObserver = observer;
    }

    /**
     * A helper of a batch join over a time-frame access: the configured lookahead and backward scan thresholds, the
     * window switch, which a helper kept across match steps needs, and the switch after a deep backward scan, see the
     * constructor.
     */
    public static HorizonJoinTimeFrameHelper forBatchJoin(
            CairoConfiguration configuration,
            long slaveTsScale,
            @Nullable Function filter,
            @Nullable ColumnTypes asOfJoinKeyTypes,
            @Nullable Function keyCheck
    ) {
        return new HorizonJoinTimeFrameHelper(
                configuration,
                configuration.getSqlAsOfJoinLookAhead(),
                slaveTsScale,
                configuration.getSqlHorizonJoinBwdScanAbsoluteThreshold(),
                configuration.getSqlHorizonJoinBwdScanMinGap(),
                configuration.getSqlHorizonJoinBwdScanSwitchFactor(),
                filter,
                asOfJoinKeyTypes,
                keyCheck,
                true,
                true,
                true
        );
    }

    /**
     * Decides whether backward scan cost justifies switching to forward scan mode.
     * Uses a relative check (cost vs gap * factor) with overflow protection via
     * {@link Math#multiplyExact}, plus an absolute threshold for cross-frame gaps
     * where the relative check can't trigger (gap encodes frame index bits, >= 2^44).
     *
     * @return true if forward scan mode should be activated
     */
    public static boolean shouldSwitchToForwardScan(
            long bwdScanCost,
            long gap,
            long bwdScanMinGap,
            long bwdScanSwitchFactor,
            long bwdScanAbsoluteThreshold
    ) {
        boolean relativeSwitch = false;
        if (gap > bwdScanMinGap) {
            try {
                relativeSwitch = bwdScanCost > Math.multiplyExact(gap, bwdScanSwitchFactor);
            } catch (ArithmeticException ignore) {
                // overflow: gap is huge, relative switch won't help
            }
        }
        return relativeSwitch || bwdScanCost > bwdScanAbsoluteThreshold;
    }

    private static boolean hasVarSizeColumn(ColumnTypes keyTypes) {
        for (int i = 0, n = keyTypes.getColumnCount(); i < n; i++) {
            if (ColumnType.isVarSize(keyTypes.getColumnType(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * The bytes a key takes at most in a key cache or a key miss map: the key and its row, twice over for the free slots
     * of a hash table that doubles past its load factor. A variable-size key column counts the reference to its value;
     * the bytes of the value come on top, in the key memory of the map, see {@link #heldKeys}.
     */
    private static long keyEntryBytes(CairoConfiguration configuration, ColumnTypes keyTypes) {
        return (long) Math.ceil(2 * keyPayloadBytes(keyTypes) / configuration.getSqlFastMapLoadFactor());
    }

    private static long keyPayloadBytes(ColumnTypes keyTypes) {
        long keyBytes = Long.BYTES;
        for (int i = 0, n = keyTypes.getColumnCount(); i < n; i++) {
            final int size = ColumnType.sizeOf(keyTypes.getColumnType(i));
            keyBytes += size > 0 ? size : VAR_KEY_COLUMN_BYTES;
        }
        return keyBytes;
    }

    /**
     * Backward scan from current backward watermark toward smaller rowIds, looking for a matching key.
     * <p>
     * Adds all keys encountered to the map (only if not already present, since we want
     * the latest/highest rowId for each key, or if the map holds an older row for the key, which
     * only an entry that a drop of the key cache kept can be). Stops when the target key is found.
     * <p>
     * This is used for the "dense ASOF" algorithm: when a key is not in the cache,
     * we scan backward from the current position to find earlier occurrences.
     * <p>
     * Updates the internal backward watermark after scanning.
     *
     * @param startRowId              starting position for backward scan (inclusive), typically the ASOF position
     * @param masterRecord            master record containing the target key
     * @param masterAsOfJoinMapSink   copier for master's join key columns
     * @param slaveAsOfJoinMapSink    copier for slave's join key columns
     * @param keyToRowIdMap           map to update with (key -> rowId) entries
     * @param symbolTranslatingRecord nullable; when non-null, it is {@code masterRecord}, which translates the symbol
     *                                keys of the master row, and used to skip scan for non-existent slave symbols
     * @return the rowId where target key was found, or Long.MIN_VALUE if not found
     */
    public long backwardScanForKeyMatch(
            long startRowId,
            Record masterRecord,
            RecordSink masterAsOfJoinMapSink,
            RecordSink slaveAsOfJoinMapSink,
            Map keyToRowIdMap,
            @Nullable SymbolTranslatingRecord symbolTranslatingRecord,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        forwardScan.phase = ForwardPhase.IDLE;
        beginBackwardKeyScan(startRowId, masterRecord, masterAsOfJoinMapSink, keyToRowIdMap, symbolTranslatingRecord);
        return finishKeyedLookup(masterRecord, masterAsOfJoinMapSink, slaveAsOfJoinMapSink, keyToRowIdMap, circuitBreaker);
    }

    private void beginBackwardKeyScan(
            long startRowId,
            Record masterRecord,
            RecordSink masterAsOfJoinMapSink,
            Map keyToRowIdMap,
            @Nullable SymbolTranslatingRecord symbolTranslatingRecord
    ) {
        scan.frame = -1;
        scan.result = Long.MIN_VALUE;
        scan.isAlone = false;
        if (startRowId == Long.MIN_VALUE) {
            return;
        }

        // Fast path: skip backward scan for keys with non-existent slave symbols and for a master row the key check
        // rejects, which it reads untranslated
        if (symbolTranslatingRecord != null && symbolTranslatingRecord.hasNonExistentKey()
                || keyCheck != null && !keyCheck.getBool(symbolTranslatingRecord != null ? symbolTranslatingRecord.getBaseRecord() : masterRecord)) {
            return;
        }

        long effectiveStart;
        if (backwardWatermark != Long.MAX_VALUE) {
            // We've done backward scanning before. Check the cache first —
            // the key might have been added by a previous backward or forward scan.
            MapKey targetKey = keyToRowIdMap.withKey();
            targetKey.put(masterRecord, masterAsOfJoinMapSink);
            MapValue targetValue = targetKey.findValue();
            if (targetValue != null) {
                final long targetRowId = targetValue.getLong(0);
                if (isKeyCacheEntryValid(targetRowId)) {
                    scan.result = targetRowId;
                    return;
                }
            }

            if (backwardWatermark == 0) {
                // We've scanned all the way to the beginning; key doesn't exist.
                return;
            }

            // Continue scanning below the backward watermark into unvisited territory.
            // Start at BWM so that the first loop iteration re-checks BWM (harmless,
            // since it's already cached) and then moves to BWM-1.
            effectiveStart = backwardWatermark;
        } else {
            effectiveStart = startRowId;
        }

        scan.miss = null;
        scan.stop = keyMissWatermark;
        if (effectiveStart <= scan.stop) {
            scan.miss = findKeyMiss(masterRecord, masterAsOfJoinMapSink);
            scan.stop = scan.miss != null ? scan.miss.getLong(0) : Long.MIN_VALUE;
            if (effectiveStart <= scan.stop) {
                recordKeyMiss(scan.miss, masterRecord, masterAsOfJoinMapSink, startRowId, keyToRowIdMap);
                return;
            }
        }

        final MapKey masterKey = keyToRowIdMap.withKey();
        masterKey.put(masterRecord, masterAsOfJoinMapSink);
        masterKey.commit();
        scan.masterHash = masterKey.hash();
        scan.room = keyRoom(keyToRowIdMap);
        startBackward(effectiveStart, startRowId);
    }

    public boolean stepKeyedMatch(int budget, Record masterRecord, RecordSink masterAsOfJoinMapSink, RecordSink slaveAsOfJoinMapSink,
                                  Map keyToRowIdMap, SqlExecutionCircuitBreaker circuitBreaker) {
        assert budget > 0;
        remainingBudget = budget;
        if (forwardScan.phase == ForwardPhase.COUNT) {
            if (!countForwardGap(circuitBreaker)) {
                return false;
            }
            if (forwardScan.gapRows > forwardScan.gapLimit) {
                dropKeyCache(keyToRowIdMap, forwardScan.target);
                resetBackwardWatermark();
                bwdScanRowsAtPositionStart = backwardScanRows;
                initForwardWatermark(forwardScan.target);
            } else if (beginForwardScan(forwardScan.target, keyToRowIdMap)) {
                forwardScan.phase = ForwardPhase.COPY;
                return false;
            }
            prevAsOfRowId = forwardScan.target;
            forwardScan.phase = ForwardPhase.IDLE;
            beginBackwardKeyScan(prevAsOfRowId, masterRecord, masterAsOfJoinMapSink, keyToRowIdMap, forwardScan.masterSymbols);
            forwardScan.masterSymbols = null;
            return scan.frame < 0;
        }
        if (forwardScan.phase == ForwardPhase.COPY) {
            if (!forwardScanToPosition(budget, slaveAsOfJoinMapSink, keyToRowIdMap, circuitBreaker)) {
                return false;
            }
            forwardScan.phase = ForwardPhase.IDLE;
            prevAsOfRowId = forwardScan.target;
            beginBackwardKeyScan(prevAsOfRowId, masterRecord, masterAsOfJoinMapSink, keyToRowIdMap, forwardScan.masterSymbols);
            forwardScan.masterSymbols = null;
            return scan.frame < 0;
        }
        return scan.frame < 0 || backwardScanForKeyMatch(budget, masterRecord, masterAsOfJoinMapSink, slaveAsOfJoinMapSink, keyToRowIdMap, circuitBreaker);
    }

    private boolean backwardScanForKeyMatch(int budget, Record masterRecord, RecordSink masterAsOfJoinMapSink, RecordSink slaveAsOfJoinMapSink,
                                            Map keyToRowIdMap, SqlExecutionCircuitBreaker circuitBreaker) {
        remainingBudget = budget;
        while (remainingBudget > 0) {
            remainingBudget--;
            if (!positionBackward(circuitBreaker)) {
                if (scan.frame < 0) {
                    return scan.row >= 0 || finishKeyMiss(masterRecord, masterAsOfJoinMapSink, keyToRowIdMap);
                }
                continue;
            }
            if (filter != null && (++scan.visits & (CIRCUIT_BREAKER_CHECK_INTERVAL - 1)) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final long currentRowId = Rows.toRowID(scan.frame, scan.row);
            if (currentRowId <= scan.stop) {
                // Defer copying and hashing the key until a miss bound can stop the scan.
                // Successful scans above every known bound need no miss-map lookup.
                if (scan.miss == null) {
                    scan.miss = findKeyMiss(masterRecord, masterAsOfJoinMapSink);
                    scan.stop = scan.miss != null ? scan.miss.getLong(0) : Long.MIN_VALUE;
                }
                if (currentRowId <= scan.stop) {
                    return finishKeyMiss(masterRecord, masterAsOfJoinMapSink, keyToRowIdMap);
                }
            }
            timeFrameCursor.recordAtRowIndex(record, scan.row);
            if (isBeforeTolerance()) {
                scan.frame = -1;
                scan.result = Long.MIN_VALUE;
                return true;
            }
            backwardScanRows++;
            if (!scan.isAlone && cacheRowKey(currentRowId, masterRecord, masterAsOfJoinMapSink, slaveAsOfJoinMapSink, keyToRowIdMap)) {
                return true;
            }
            if (scan.isAlone && isSearchedRow(slaveAsOfJoinMapSink)) {
                scan.result = currentRowId;
                scan.frame = -1;
                return true;
            }
            advanceBackward();
            if (scan.frame < 0) {
                return finishKeyMiss(masterRecord, masterAsOfJoinMapSink, keyToRowIdMap);
            }
        }
        return false;
    }

    /**
     * Caches the key of the current row of a backward scan and tells whether the cache now answers the scan's target,
     * which it then records as the scan's result. A full key cache that does not hold the row's key leaves the cache
     * and the backward watermark as they are and starts the search for the target alone, see
     * {@link #beginSearchAlone}.
     */
    private boolean cacheRowKey(long currentRowId, Record masterRecord, RecordSink masterAsOfJoinMapSink, RecordSink slaveAsOfJoinMapSink,
                                Map keyToRowIdMap) {
        if (scan.room == 0) {
            scan.room = growKeyRoom(keyToRowIdMap);
        }
        // Add key to map only if not already present (we want latest/highest rowId), or over
        // an older row that a drop of the key cache kept
        final MapKey slaveKey = keyToRowIdMap.withKey();
        slaveKey.put(record, slaveAsOfJoinMapSink);
        final long slaveHash;
        final MapValue value;
        if (scan.room < 0) {
            value = slaveKey.findValue();
            if (value == null) {
                beginSearchAlone(masterRecord, masterAsOfJoinMapSink);
                return false;
            }
            slaveHash = slaveKey.hash();
        } else {
            slaveKey.commit();
            slaveHash = slaveKey.hash();
            value = slaveKey.createValue(slaveHash);
            if (value.isNew()) {
                scan.room = takeKeyRoom(scan.room, keyToRowIdMap);
            }
        }

        // Update backward watermark
        if (backwardWatermark == Long.MAX_VALUE || currentRowId < backwardWatermark) {
            backwardWatermark = currentRowId;
        }

        final boolean isKeyResolved;
        if (filter == null) {
            if (value.isNew() || value.getLong(0) < currentRowId) {
                value.putLong(0, currentRowId);
            }
            isKeyResolved = true;
        } else if (!value.isNew() && value.getLong(0) >= currentRowId) {
            // The entry holds a qualifying row at or above the current one. An unresolved
            // entry, or an older row that a drop of the key cache kept, falls through to the
            // filter.
            isKeyResolved = true;
        } else {
            if (value.isNew()) {
                value.putLong(0, UNRESOLVED_ROW_ID);
            }
            isKeyResolved = filter.getBool(record);
            if (isKeyResolved) {
                value.putLong(0, currentRowId);
            }
        }

        // Fast path: only check for master key match when hashes match
        // This eliminates N-1 redundant master key lookups
        if (isKeyResolved && slaveHash == scan.masterHash) {
            // Hashes match - verify with actual map lookup (handles rare hash collisions)
            final MapKey targetKey = keyToRowIdMap.withKey();
            targetKey.put(masterRecord, masterAsOfJoinMapSink);
            final MapValue targetValue = targetKey.findValue();
            if (targetValue != null) {
                // Found the target key in the map; on a hash collision, its entry may
                // be unresolved or predate a drop of the key cache
                final long targetRowId = targetValue.getLong(0);
                if (isKeyCacheEntryValid(targetRowId)) {
                    scan.result = targetRowId;
                    scan.frame = -1;
                    return true;
                }
            }
        }
        return false;
    }

    private boolean finishKeyMiss(Record master, RecordSink sink, Map keyToRowIdMap) {
        if (scan.frame < 0 && !scan.isAlone) {
            backwardWatermark = 0;
        }
        recordKeyMiss(scan.miss, master, sink, scan.start, keyToRowIdMap);
        scan.frame = -1;
        return true;
    }

    private long finishKeyedLookup(Record masterRecord, RecordSink masterAsOfJoinMapSink, RecordSink slaveAsOfJoinMapSink,
                                   Map keyToRowIdMap, SqlExecutionCircuitBreaker circuitBreaker) {
        while (!stepKeyedMatch(Integer.MAX_VALUE, masterRecord, masterAsOfJoinMapSink, slaveAsOfJoinMapSink, keyToRowIdMap, circuitBreaker)) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        }
        return scan.result;
    }

    @Override
    public void close() {
        final QueryBudget budget = keyCacheAccount.getBudget();
        boolean shouldWake = false;
        if (budget != null) {
            // Unregistering acquires the budget lock, so any in-flight reclaim finishes before unregister returns
            // and no subsequent reclaim can reach this helper while its maps close below.
            shouldWake = budget.unregister(keyCacheAccount);
            keyCacheState.set(KEY_CACHE_IDLE);
        }
        matchPhase = MatchPhase.START;
        forwardScan.masterSymbols = null;
        forwardScan.phase = ForwardPhase.IDLE;
        scan.miss = null;
        Misc.free(keyMissMap);
        Misc.free(searchedKey);
        if (keyCache != null) {
            keyCache.close();
            keyCache = null;
        }
        keyMissWatermark = Long.MIN_VALUE;
        keyLimit = Long.MAX_VALUE;
        isKeyLimitPending = false;
        isReclaimPending = false;
        if (shouldWake) {
            MemoryTracker.publishResourceMemoryCurrentThread();
            budget.wakeCapacityWaiters();
        }
    }

    /**
     * Finds the row with the largest timestamp less or equal to targetTimestamp (ASOF semantics).
     * Returns the row ID, or Long.MIN_VALUE if not found.
     * <p>
     * After a successful call, the helper is positioned at the found row.
     *
     * @param targetTimestamp the target timestamp to search for
     * @return rowId if found, Long.MIN_VALUE otherwise
     */
    public long findAsOfRow(long targetTimestamp, SqlExecutionCircuitBreaker circuitBreaker) {
        beginTimestampLookup(targetTimestamp);
        while (!stepTimestampLookup(Integer.MAX_VALUE, circuitBreaker)) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        }
        return timestampLookup.result;
    }

    /**
     * Starts a run of ascending targets in {@code [first, last]}. The scan state holds while targets do not decrease,
     * so the run rewinds as {@link #toTop()} does only when it starts below the last target of the previous run, which
     * a rewind within that run does not change. Returns whether the run rewound.
     */
    public boolean beginRun(long first, long last) {
        final boolean isRewound = first < runEnd;
        if (isRewound) {
            toTop();
        }
        runEnd = last;
        return isRewound;
    }

    private void beginTimestampLookup(long targetTimestamp) {
        final TimestampLookup lookup = timestampLookup;
        lookup.target = targetTimestamp;
        lookup.result = Long.MIN_VALUE;
        lookup.bestFrame = -1;
        lookup.phase = TimestampPhase.DONE;
        if (!isFilterAlwaysFalse) {
            if (targetTimestamp < cachedNextRowTs && targetTimestamp >= cachedTargetLo) {
                lookup.result = cachedAsOfRowId;
            } else {
                cachedNextRowTs = Long.MIN_VALUE;
                lookup.phase = bookmarkedFrameIndex < 0 ? TimestampPhase.SEEK : TimestampPhase.BOOKMARK;
            }
        }
    }

    /**
     * The slave rows the backward scans of the keyed lookups read since {@link #of}, across {@link #toTop()}.
     */
    public long getBackwardScanRows() {
        return backwardScanRows;
    }

    /**
     * The most keys the key cache and the key miss map may hold together now, the keys of the cache's share of the limit
     * or what it grew to, Long.MAX_VALUE when the owner registered no key cache or the query has no memory limit, see
     * {@link #registerKeyCache}.
     */
    public long getKeyLimit() {
        return keyLimit;
    }

    /**
     * The most bytes the maps of the key cache held together, their slots and their key memory, at the end of a lookup
     * or before a drop of the key cache, since {@link #registerKeyCache}, which the helper measures only where
     * assertions are enabled, as in tests; 0 elsewhere.
     */
    public long getKeyBytePeak() {
        return keyBytePeak;
    }

    /**
     * The most keys the key cache and the key miss map held together, at the end of a lookup or before a drop of the
     * key cache, since {@link #registerKeyCache}, which the helper measures only where assertions are enabled, as in
     * tests; 0 elsewhere.
     */
    public long getKeyPeak() {
        return keyPeak;
    }

    public int getRemainingBudget() {
        return remainingBudget;
    }

    public boolean isMatching() {
        return matchPhase != MatchPhase.START;
    }

    public boolean stepMatch(long timestamp, long minTimestamp, int budget, Record master, @Nullable RecordSink masterSink, @Nullable RecordSink slaveSink,
                             @Nullable Map keys, SqlExecutionCircuitBreaker breaker) {
        if (matchPhase == MatchPhase.START) {
            yieldKeyGrowthIfPressured();
        }
        if (isReclaimPending) {
            // a reclaim closed the cache between steps: the lookup starts over as after toTop(), the one in flight too
            assert keys != null;
            keys.reopen();
            toTop();
            isReclaimPending = false;
        }
        if (matchPhase == MatchPhase.START) {
            final QueryBudget queryBudget = keyCacheAccount.getBudget();
            if (queryBudget != null) {
                final long byteLimit = queryBudget.getKeyCacheByteLimit();
                if (byteLimit == 0) {
                    keyShare = Long.MAX_VALUE;
                    keyLimit = Long.MAX_VALUE;
                    isKeyLimitPending = false;
                } else {
                    final long newShare = Math.max(1, byteLimit / keyEntryBytes);
                    if (isKeyLimitPending || newShare != keyShare) {
                        if (keyShare == Long.MAX_VALUE && keys != null && heldKeys(keys) > newShare) {
                            // Transitioned dynamically from unlimited to limited after growing unboundedly: reset
                            // the cache back within the new share so it does not starve other operators.
                            keys.close();
                            Misc.free(keyMissMap);
                            Misc.free(searchedKey);
                            keyMissWatermark = Long.MIN_VALUE;
                            MemoryTracker.publishResourceMemoryCurrentThread();
                            keys.reopen();
                            toTop();
                        }
                        keyShare = newShare;
                        keyLimit = keyShare + keyCacheAccount.getBytes() / keyEntryBytes;
                        isKeyLimitPending = false;
                    }
                }
            }
            this.minTimestamp = minTimestamp;
            beginTimestampLookup(timestamp);
            matchPhase = MatchPhase.TIMESTAMP;
        }
        if (matchPhase == MatchPhase.TIMESTAMP) {
            if (!stepTimestampLookup(budget, breaker)) {
                return false;
            }
            final long row = timestampLookup.result;
            if (keys == null) {
                beginNotKeyedMatch(keyCheck == null || keyCheck.getBool(master) ? row : Long.MIN_VALUE);
            } else {
                beginKeyedMatch(row, master, masterSink, keys, null);
            }
            matchPhase = MatchPhase.CANDIDATES;
            budget = remainingBudget;
        }
        if (matchPhase == MatchPhase.CANDIDATES) {
            if (budget == 0) {
                return false;
            }
            final boolean done = keys == null
                    ? stepNotKeyedMatch(budget, breaker)
                    : stepKeyedMatch(budget, master, masterSink, slaveSink, keys, breaker);
            if (!done) {
                return false;
            }
            if (minTimestamp == Long.MIN_VALUE || scan.result == Long.MIN_VALUE) {
                return finishMatch(keys);
            }
            matchPhase = MatchPhase.CHECK_TOLERANCE;
            budget = remainingBudget;
        }
        if (budget == 0) {
            return false;
        }
        remainingBudget = budget - 1;
        recordAt(scan.result);
        if (isBeforeTolerance()) {
            scan.result = Long.MIN_VALUE;
        }
        return finishMatch(keys);
    }

    private boolean finishMatch(@Nullable Map keys) {
        if (keys != null) {
            noteKeyPeak(keys);
        }
        matchPhase = MatchPhase.START;
        return true;
    }

    private boolean isBeforeTolerance() {
        return minTimestamp != Long.MIN_VALUE && scaleTimestamp(record.getTimestamp(timestampIndex), slaveTsScale) < minTimestamp;
    }

    private boolean stepTimestampLookup(int budget, SqlExecutionCircuitBreaker circuitBreaker) {
        assert budget > 0;
        final TimestampLookup lookup = timestampLookup;
        remainingBudget = budget;
        while (lookup.phase != TimestampPhase.DONE && remainingBudget > 0) {
            switch (lookup.phase) {
                case BOOKMARK -> lookup.readBookmark();
                case BOOKMARK_ROW -> lookup.readBookmarkedRow();
                case BOOKMARK_NEXT -> lookup.readBookmarkedSuccessor();
                case CACHE_SUCCESSOR -> {
                    remainingBudget--;
                    cacheAsOfRow(lookup.result, Long.MIN_VALUE, lookup.timestampAt(bookmarkedRowIndex + 1));
                    lookup.phase = TimestampPhase.DONE;
                }
                case PREVIOUS -> lookup.readPrevious(circuitBreaker);
                case SEEK -> {
                    timeFrameCursor.seekEstimate(slaveTsScale == 1 ? lookup.target : lookup.target / slaveTsScale);
                    lookup.phase = TimestampPhase.ESTIMATE;
                }
                case ESTIMATE -> lookup.readEstimate();
                case NEXT -> {
                    if (timeFrameCursor.next()) {
                        lookup.phase = TimestampPhase.OPEN_NEXT;
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    } else {
                        lookup.finishBefore(Long.MAX_VALUE);
                    }
                }
                case OPEN_NEXT -> lookup.readNext();
                case LINEAR -> lookup.linearScanAsOf(circuitBreaker);
                case BINARY -> lookup.binarySearchAsOf();
                default -> throw new AssertionError(lookup.phase);
            }
        }
        return lookup.phase == TimestampPhase.DONE;
    }

    /**
     * Keyed ASOF match with adaptive backward/forward scanning.
     * <p>
     * Manages position tracking and scan mode switching internally.
     * Call {@link #toTop()} before processing a new frame to reset state.
     *
     * @param asOfRowId               the ASOF position (from {@link #findAsOfRow}), or Long.MIN_VALUE if none
     * @param masterKeyRecord         master record containing the target key
     * @param masterAsOfJoinMapSink   copier for master's join key columns
     * @param slaveAsOfJoinMapSink    copier for slave's join key columns
     * @param keyToRowIdMap           map to update with (key -> rowId) entries
     * @param symbolTranslatingRecord nullable; when non-null, it is {@code masterKeyRecord}, which translates the
     *                                symbol keys of the master row, and used to skip scan for non-existent slave symbols
     * @return the rowId where the target key was found, or Long.MIN_VALUE if not found
     */
    public long findKeyedAsOfMatch(
            long asOfRowId,
            Record masterKeyRecord,
            RecordSink masterAsOfJoinMapSink,
            RecordSink slaveAsOfJoinMapSink,
            Map keyToRowIdMap,
            @Nullable SymbolTranslatingRecord symbolTranslatingRecord,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        beginKeyedMatch(asOfRowId, masterKeyRecord, masterAsOfJoinMapSink, keyToRowIdMap, symbolTranslatingRecord);
        return finishKeyedLookup(masterKeyRecord, masterAsOfJoinMapSink, slaveAsOfJoinMapSink, keyToRowIdMap, circuitBreaker);
    }

    public void beginKeyedMatch(
            long asOfRowId,
            Record masterKeyRecord,
            RecordSink masterAsOfJoinMapSink,
            Map keyToRowIdMap,
            @Nullable SymbolTranslatingRecord symbolTranslatingRecord
    ) {
        forwardScan.phase = ForwardPhase.IDLE;
        forwardScan.masterSymbols = null;
        if (asOfRowId == Long.MIN_VALUE) {
            scan.frame = -1;
            scan.result = Long.MIN_VALUE;
            return;
        }

        if (asOfRowId != prevAsOfRowId) {
            if (isForwardScanMode && filter != null && asOfRowId > prevAsOfRowId
                    && rowGapLowerBound(prevAsOfRowId, asOfRowId) > Math.max(backwardScanRows - bwdScanRowsAtPositionStart, bwdScanMinGap)) {
                isForwardScanMode = false;
                forwardWatermark = Long.MIN_VALUE;
                bwdScanRowsAtPositionStart = backwardScanRows;
                // Backward-only mode starts over, and so does the window of small gaps.
                bwdScanWindowGap = 0;
                bwdScanRowsAtWindowStart = backwardScanRows;
            }
            if (!isForwardScanMode) {
                long bwdScanCost = backwardScanRows - bwdScanRowsAtPositionStart;
                if (prevAsOfRowId != Long.MIN_VALUE) {
                    final long gap = asOfRowId - prevAsOfRowId;
                    long switchGap = gap;
                    long minGap = bwdScanMinGap;
                    if ((filter != null || isDeepScanSwitchEnabled) && gap > 0) {
                        // A filter, or a key that no row near the positions holds, repeats a deep
                        // scan at every position, so a small gap also switches at the cost the
                        // minimum gap implies.
                        minGap = 0;
                        switchGap = Math.max(gap, bwdScanMinGap);
                    }
                    if (shouldSwitchToForwardScan(
                            bwdScanCost,
                            switchGap,
                            minGap,
                            bwdScanSwitchFactor,
                            bwdScanAbsoluteThreshold
                    ) || (isWindowSwitchEnabled && shouldSwitchToForwardScanOverWindow(gap))) {
                        isForwardScanMode = true;
                        initForwardWatermark(prevAsOfRowId);
                    }
                }
                if (!isForwardScanMode) {
                    if (!isWindowSwitchEnabled || prevAsOfRowId == Long.MIN_VALUE) {
                        // Without the window switch, the lookup clears the cache at every new
                        // position. With it, this is the first lookup since toTop(), and an entry
                        // of an earlier walk may hold a row above this position. The clear keeps
                        // the capacity, see HorizonJoinMatcher#toTop(). restartRowId already holds
                        // Long.MIN_VALUE here: only dropKeyCache() sets it, which neither a helper
                        // without the window switch nor the first lookup since toTop() reaches,
                        // and toTop() resets it.
                        keyToRowIdMap.clear();
                    } else {
                        dropKeyCache(keyToRowIdMap, asOfRowId);
                    }
                    resetBackwardWatermark();
                    bwdScanRowsAtPositionStart = backwardScanRows;
                }
            }
            if (isForwardScanMode) {
                forwardScan.masterSymbols = symbolTranslatingRecord;
                beginForwardGap(asOfRowId);
                return;
            }
            prevAsOfRowId = asOfRowId;
        }

        beginBackwardKeyScan(asOfRowId, masterKeyRecord, masterAsOfJoinMapSink, keyToRowIdMap, symbolTranslatingRecord);
    }

    public long findNotKeyedAsOfMatch(long asOfRowId, SqlExecutionCircuitBreaker circuitBreaker) {
        beginNotKeyedMatch(asOfRowId);
        while (!stepNotKeyedMatch(Integer.MAX_VALUE, circuitBreaker)) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        }
        return scan.result;
    }

    private void beginNotKeyedMatch(long asOfRowId) {
        forwardScan.phase = ForwardPhase.IDLE;
        forwardScan.masterSymbols = null;
        scan.frame = -1;
        if (filter == null || asOfRowId == Long.MIN_VALUE) {
            scan.result = asOfRowId;
        } else if (asOfRowId <= filteredAsOfRowId && asOfRowId >= filteredMatchRowId) {
            scan.result = filteredMatchRowId;
        } else {
            final boolean incremental = filteredAsOfRowId != Long.MIN_VALUE && asOfRowId > filteredAsOfRowId;
            scan.stop = incremental ? Math.max(filteredAsOfRowId, filterMissWatermark) : filterMissWatermark;
            scan.result = incremental && filteredAsOfRowId > filterMissWatermark ? filteredMatchRowId : Long.MIN_VALUE;
            startBackward(asOfRowId, asOfRowId);
        }
    }

    public long getMatchRowId() {
        assert scan.frame < 0;
        return scan.result;
    }

    private boolean stepNotKeyedMatch(int budget, SqlExecutionCircuitBreaker circuitBreaker) {
        assert budget > 0;
        remainingBudget = budget;
        return scan.frame < 0 || backwardScanForFilterMatch(budget, circuitBreaker);
    }

    /**
     * Forward scan from current forward watermark to targetRowId, updating the map with all keys encountered.
     * <p>
     * This method is used for efficient sorted horizon timestamp processing. Since horizon
     * timestamps are processed in ascending order, the ASOF positions also generally increase.
     * By scanning forward and caching all keys, we ensure each slave row is scanned at most once.
     * <p>
     * The map is updated with (key -> rowId), with later positions overwriting earlier ones.
     * This means after scanning, the map contains the LATEST position for each key up to targetRowId.
     * <p>
     * Updates the internal forward watermark to targetRowId after successful scan.
     *
     * @param targetRowId          the ASOF position to scan up to (inclusive)
     * @param slaveAsOfJoinMapSink copier for slave's join key columns
     * @param keyToRowIdMap        map to update with (key -> rowId) entries
     */
    public void forwardScanToPosition(
            long targetRowId,
            RecordSink slaveAsOfJoinMapSink,
            Map keyToRowIdMap,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        if (beginForwardScan(targetRowId, keyToRowIdMap)) {
            while (!forwardScanToPosition(Integer.MAX_VALUE, slaveAsOfJoinMapSink, keyToRowIdMap, circuitBreaker)) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
        }
    }

    private boolean beginForwardScan(long target, Map keys) {
        if (target == Long.MIN_VALUE || target <= forwardWatermark) {
            return false;
        }
        final ForwardScan state = forwardScan;
        state.target = target;
        if (forwardWatermark == Long.MIN_VALUE) {
            timeFrameCursor.toTop();
            if (!timeFrameCursor.next()) {
                return false;
            }
            state.frame = timeFrame.getFrameIndex();
            state.row = -1;
        } else {
            state.frame = Rows.toPartitionIndex(forwardWatermark);
            state.row = Rows.toLocalRowID(forwardWatermark) + 1;
        }
        state.nextFrame = false;
        state.needsOpen = true;
        state.room = keyRoom(keys);
        state.visits = 0;
        return true;
    }

    private boolean forwardScanToPosition(int budget, RecordSink slaveSink, Map keys, SqlExecutionCircuitBreaker circuitBreaker) {
        final ForwardScan state = forwardScan;
        remainingBudget = budget;
        while (remainingBudget > 0) {
            remainingBudget--;
            if (state.nextFrame) {
                if (!timeFrameCursor.next()) {
                    return true;
                }
                state.frame = timeFrame.getFrameIndex();
                state.row = -1;
                state.nextFrame = false;
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            if (state.needsOpen) {
                timeFrameCursor.jumpTo(state.frame);
                if (openFrame() == 0 || state.row >= timeFrame.getRowHi()) {
                    state.nextFrame = true;
                    continue;
                }
                if (state.row < 0) {
                    state.row = timeFrame.getRowLo();
                }
                timeFrameCursor.recordAt(record, state.frame, state.row);
                state.needsOpen = false;
            }
            final long rowId = Rows.toRowID(state.frame, state.row);
            if (rowId > state.target) {
                return true;
            }
            if (filter != null && (++state.visits & (CIRCUIT_BREAKER_CHECK_INTERVAL - 1)) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            timeFrameCursor.recordAtRowIndex(record, state.row);
            if (!isBeforeTolerance() && (filter == null || filter.getBool(record))) {
                if (state.room == 0) {
                    state.room = growKeyRoom(keys);
                }
                MapKey key = keys.withKey();
                key.put(record, slaveSink);
                MapValue value = state.room < 0 ? key.findValue() : key.createValue();
                if (value == null) {
                    restartKeyCacheAt(keys, rowId);
                    state.room = keyRoom(keys);
                    key = keys.withKey();
                    key.put(record, slaveSink);
                    value = key.createValue();
                }
                if (value.isNew()) {
                    state.room = takeKeyRoom(state.room, keys);
                }
                value.putLong(0, rowId);
            }
            forwardWatermark = rowId;
            if (rowId == state.target) {
                return true;
            }
            if (++state.row >= timeFrame.getRowHi()) {
                state.needsOpen = state.nextFrame = true;
            }
        }
        return false;
    }

    public Record getRecord() {
        return record;
    }

    /**
     * Initialize the forward watermark. Called after the first backward scan
     * to set the starting point for subsequent forward scans.
     */
    public void initForwardWatermark(long rowId) {
        this.forwardWatermark = rowId;
    }

    /**
     * Tells whether the keyed lookup has left backward-only mode in the current epoch.
     */
    @TestOnly
    public boolean isForwardScanMode() {
        return isForwardScanMode;
    }

    public void of(TimeFrameCursor timeFrameCursor, @Nullable MemoryTracker memoryTracker) {
        if (keyMissMap != null) {
            keyMissMap.close();
            keyMissMap.setMemoryTracker(memoryTracker);
        }
        if (searchedKey != null) {
            searchedKey.close();
            searchedKey.setMemoryTracker(memoryTracker);
        }
        keyMissWatermark = Long.MIN_VALUE;
        this.timeFrameCursor = timeFrameCursor;
        this.record = timeFrameCursor.getRecord();
        this.timeFrame = timeFrameCursor.getTimeFrame();
        this.timestampIndex = timeFrameCursor.getTimestampIndex();
        // The owner initializes the filter before this call.
        isFilterAlwaysFalse = filter != null && filter.isConstantOrRuntimeConstant() && !filter.getBool(null);
        filterMissWatermark = Long.MIN_VALUE;
        filteredAsOfRowId = Long.MIN_VALUE;
        filteredMatchRowId = Long.MIN_VALUE;
        // Reset all state for new query
        bookmarkedFrameIndex = -1;
        bookmarkedRowIndex = Long.MIN_VALUE;
        backwardScanRows = 0;
        toTop();
    }

    public void recordAt(long rowId) {
        timeFrameCursor.recordAt(record, rowId);
    }

    /**
     * Registers the key cache of this keyed helper with the budget of the query memory limit of {@code tracker}, see
     * {@link QueryBudget.Kind#KEY_CACHE}, until {@link #close()}: the caches of the query share an eighth of the limit, so this helper's lookups may always keep
     * as many keys in the key cache and the key miss map together as its share holds entries of {@link #keyEntryBytes},
     * and more while the query has headroom for them, see {@link #growKeyRoom}. The owner registers when it opens,
     * before any of the query's lookups starts, so each reads its share at its first lookup. Without a limit nothing
     * registers and the caches grow as the scans need. Only a keyed helper registers.
     */
    public void registerKeyCache(@Nullable MemoryTracker tracker, Map keys) {
        assert keyEntryBytes > 0 && keyCacheAccount.getBudget() == null;
        keyGrowthCeiling = Long.MAX_VALUE;
        keyBytePeak = 0;
        keyPeak = 0;
        keyReclaims = 0;
        if (tracker != null && tracker.hasLimit()) {
            keyCache = keys;
            isKeyLimitPending = true;
            final QueryBudget budget = tracker.getBudget();
            observedPressureEpoch = budget.getPressureEpoch();
            budget.register(keyCacheAccount);
        }
    }

    /**
     * Starts a step of the owner, a call that runs lookups: while in a step, another thread does not touch the key
     * cache directly, and the owner cooperatively drops optional growth on memory pressure at lookup / step boundaries.
     */
    public void enterStep() {
        if (keyCacheAccount.getBudget() == null) {
            return;
        }
        while (!keyCacheState.compareAndSet(KEY_CACHE_IDLE, KEY_CACHE_IN_STEP)) {
            final int state = keyCacheState.get();
            assert state == KEY_CACHE_RECLAIMING || state == KEY_CACHE_IDLE;
            Os.pause();
        }
    }

    /**
     * Ends the step {@link #enterStep()} started, cooperatively giving back optional growth if the budget is under
     * memory pressure. A step that did not start ends nothing.
     */
    public void exitStep() {
        final QueryBudget budget = keyCacheAccount.getBudget();
        if (budget == null || keyCacheState.get() != KEY_CACHE_IN_STEP) {
            return;
        }
        yieldKeyGrowthIfPressured();
        final boolean hasGrowth = keyCacheAccount.getBytes() > 0;
        if (hasGrowth) {
            reserveKeyMemory(keyCache, keyLimit);
        }
        keyCacheState.set(KEY_CACHE_IDLE);
        if (hasGrowth) {
            // Re-check pressure after publishing KEY_CACHE_IDLE (Dekker ordering against reserveDecodePages/reclaim)
            // and wake waiters since this cache is now synchronously reclaimable.
            if (budget.getPressureEpoch() != observedPressureEpoch || budget.isUnderPressure()) {
                reclaim();
                MemoryTracker.publishResourceMemoryCurrentThread();
                observedPressureEpoch = budget.getPressureEpoch();
            }
            budget.wakeCapacityWaiters();
        }
    }

    @Override
    public long getReclaimableBytes() {
        return keyCacheState.get() == KEY_CACHE_IDLE ? keyCacheAccount.getBytes() : 0;
    }

    /**
     * The times the key cache gave back its growth since {@link #registerKeyCache}.
     */
    public long getKeyReclaims() {
        return keyReclaims;
    }

    @Override
    public void reclaim() {
        if (keyCacheState.compareAndSet(KEY_CACHE_IDLE, KEY_CACHE_RECLAIMING)) {
            try {
                if (keyCacheAccount.getBytes() > 0) {
                    giveBackKeyGrowth();
                }
            } finally {
                keyCacheState.set(KEY_CACHE_IDLE);
            }
        }
    }

    /**
     * Reset the backward watermark so the next backward scan starts from scratch.
     * Called at a new ASOF position, after the lookup clears or drops the key cache. A drop may
     * keep entries, and the lookup returns a kept entry only once the backward scans from the
     * position reach its row, see {@link #isKeyCacheEntryValid}.
     */
    public void resetBackwardWatermark() {
        backwardWatermark = Long.MAX_VALUE;
    }

    /**
     * Reset state for processing a new master page frame.
     * <p>
     * Resets navigation and keyed-scan state. The unkeyed filtered interval and the keyed
     * misses stay valid for the slave cursor. Bookmarks are reset because workers process
     * master page frames in non-deterministic order (dispatched via ring queue). A stale
     * bookmark from a previously processed frame could point to a slave position far from
     * the current target, causing findAsOfRow() to linearly scan through O(N) slave frames
     * instead of using seekEstimate's O(log N) binary search. Resetting bookmarks forces
     * seekEstimate on the first findAsOfRow() call per frame, which is fast and eliminates
     * the jitter caused by out-of-order frame processing.
     */
    public void toTop() {
        minTimestamp = Long.MIN_VALUE;
        matchPhase = MatchPhase.START;
        forwardScan.phase = ForwardPhase.IDLE;
        forwardScan.masterSymbols = null;
        scan.miss = null;
        scan.frame = -1;
        if (timeFrameCursor != null) {
            timeFrameCursor.toTop();
        }
        bookmarkedFrameIndex = -1;
        bookmarkedRowIndex = Long.MIN_VALUE;
        bwdScanRowsAtPositionStart = backwardScanRows;
        bwdScanRowsAtWindowStart = backwardScanRows;
        bwdScanWindowGap = 0;
        forwardWatermark = Long.MIN_VALUE;
        backwardWatermark = Long.MAX_VALUE;
        cachedAsOfRowId = Long.MIN_VALUE;
        cachedNextRowTs = Long.MIN_VALUE;
        cachedTargetLo = Long.MAX_VALUE;
        isForwardScanMode = false;
        prevAsOfRowId = Long.MIN_VALUE;
        restartRowId = Long.MIN_VALUE;
    }

    private boolean backwardScanForFilterMatch(int budget, SqlExecutionCircuitBreaker circuitBreaker) {
        remainingBudget = budget;
        while (remainingBudget > 0) {
            remainingBudget--;
            if (!positionBackward(circuitBreaker)) {
                if (scan.frame < 0) {
                    return finishFilterScan();
                }
                continue;
            }
            final long rowId = Rows.toRowID(scan.frame, scan.row);
            if (rowId <= scan.stop) {
                return finishFilterScan();
            }
            if ((++scan.visits & (CIRCUIT_BREAKER_CHECK_INTERVAL - 1)) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            timeFrameCursor.recordAtRowIndex(record, scan.row);
            if (isBeforeTolerance()) {
                scan.frame = -1;
                scan.result = Long.MIN_VALUE;
                return true;
            }
            if (filter.getBool(record)) {
                scan.result = rowId;
                return finishFilterScan();
            }
            advanceBackward();
            if (scan.frame < 0) {
                return finishFilterScan();
            }
        }
        return false;
    }

    private void advanceBackward() {
        if (--scan.row < timeFrame.getRowLo()) {
            scan.frame--;
            scan.row = -1;
            scan.needsOpen = true;
        }
    }

    private void startBackward(long position, long start) {
        scan.frame = Rows.toPartitionIndex(position);
        scan.row = Rows.toLocalRowID(position);
        scan.start = start;
        scan.needsOpen = true;
        scan.visits = 0;
    }

    private boolean positionBackward(SqlExecutionCircuitBreaker circuitBreaker) {
        if (scan.needsOpen) {
            if (scan.row < 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            timeFrameCursor.jumpTo(scan.frame);
            if (openFrame() == 0) {
                scan.frame = scan.row >= 0 ? -1 : scan.frame - 1;
                return false;
            }
            if (scan.row < 0) {
                scan.row = timeFrame.getRowHi() - 1;
            }
            timeFrameCursor.recordAt(record, scan.frame, scan.row);
            scan.needsOpen = false;
        }
        return true;
    }

    private boolean finishFilterScan() {
        if (scan.frame < 0 && scan.row < 0) {
            filterMissWatermark = Math.max(filterMissWatermark, scan.start);
            scan.result = Long.MIN_VALUE;
        }
        filteredAsOfRowId = scan.start;
        filteredMatchRowId = scan.result;
        scan.frame = -1;
        return true;
    }

    /**
     * Bookmark the last row of the best frame and cache it for targets from targetTimestamp
     * up to nextFrameTsLo, where the next frame with rows can start.
     */
    private long bookmarkAndCacheBest(int bestFrameIndex, long bestRowIndex, long targetTimestamp, long nextFrameTsLo) {
        bookmarkedFrameIndex = bestFrameIndex;
        bookmarkedRowIndex = bestRowIndex;
        final long result = Rows.toRowID(bestFrameIndex, bestRowIndex);
        cacheAsOfRow(result, targetTimestamp, nextFrameTsLo);
        return result;
    }

    private void bookmarkCurrentFrame(long rowIndex) {
        bookmarkedFrameIndex = timeFrame.getFrameIndex();
        bookmarkedRowIndex = rowIndex;
    }

    // An answer found inside a frame passes no lower bound, as before: targets do not decrease
    // between toTop() calls. An answer at a frame boundary holds from the target that found it.
    private void cacheAsOfRow(long rowId, long targetLo, long nextRowTs) {
        cachedAsOfRowId = rowId;
        cachedTargetLo = targetLo;
        cachedNextRowTs = nextRowTs;
    }

    /**
     * Drops the key cache at an ASOF position: for a restart of the forward scan, and in a helper
     * with the window switch also at every new position in backward-only mode after the first one
     * since {@link #toTop()}. A clear writes every slot of the cache, and the cache keeps the
     * capacity it grew to: one deep backward scan or one long forward scan can leave it far larger
     * than what the lookup puts into it between two drops, and a clear at every drop would then
     * cost all of that capacity each time, which neither {@link #countForwardGap} nor the
     * switch checks count. The drop therefore clears the cache only while its entries fill at
     * least one slot in {@link #MAX_CLEARED_SLOTS_PER_KEY}, so that a clear costs at most that many
     * slots per entry that a scan paid a row for. Otherwise it keeps the entries, and the lookup
     * trusts one only once the scans after the drop have confirmed it, see
     * {@link #isKeyCacheEntryValid}. A kept entry holds no row above the position, since positions
     * do not decrease between toTop() calls.
     *
     * @param keyToRowIdMap the key cache
     * @param restartRowId  the ASOF position of the drop
     */
    private void dropKeyCache(Map keyToRowIdMap, long restartRowId) {
        noteKeyPeak(keyToRowIdMap);
        if (keyToRowIdMap.size() * MAX_CLEARED_SLOTS_PER_KEY >= keyToRowIdMap.getKeyCapacity()) {
            keyToRowIdMap.clear();
        }
        this.restartRowId = restartRowId;
    }

    /**
     * Starts the search of a backward scan for its target alone, once the key cache has no room for the key of the
     * current row: the scan stops caching keys and moving the backward watermark, so every key with a row at or above
     * the watermark stays cached, and it compares each row below with the target key. A later lookup of a key the
     * cache could not take searches below the watermark again.
     */
    private void beginSearchAlone(Record masterRecord, RecordSink masterAsOfJoinMapSink) {
        assert searchedKey != null;
        if (!searchedKey.isOpen()) {
            searchedKey.reopen();
        }
        searchedKey.clear();
        final MapKey key = searchedKey.withKey();
        key.put(masterRecord, masterAsOfJoinMapSink);
        key.create();
        scan.isAlone = true;
    }

    /**
     * Grows the keys the key cache and the key miss map may hold together, once a scan has no room left: into the slots
     * of the cache it does not fill yet, or else by as many keys as the query has free memory for, up to twice as many,
     * and up to the ceiling a reclaim left, see {@link QueryBudget#tryGrowKeyCache}. Returns the room that leaves; -1
     * when it may not grow by an eighth, so the scan caches no further key.
     */
    private long growKeyRoom(Map keyToRowIdMap) {
        final QueryBudget budget = keyCacheAccount.getBudget();
        assert budget != null;
        if (budget.getPressureEpoch() != observedPressureEpoch || budget.isUnderPressure()) {
            return -1;
        }
        final long held = keyLimit * keyEntryBytes;
        final long least = Math.max(keyEntryBytes, held / 8);
        // the slots of the cache hold more keys than its cap at their load factor, and take no more memory for them, so
        // the cap grows into them before it doubles them, short of the load factor, where a map grows by itself past the
        // reach of the grant
        final long filled = ((long) (keyToRowIdMap.getKeyCapacity() * keyLoadFactor) - KEY_CACHE_SLOT_MARGIN - keyLimit) * keyEntryBytes;
        final boolean hasFreeSlots = filled >= least;
        final long wanted = Math.min(hasFreeSlots ? filled : held, keyGrowthCeiling - keyCacheAccount.getBytes());
        if (wanted < least) {
            return -1;
        }
        // a map that doubles its slots allocates the new ones before it frees the old ones
        final long peak = hasFreeSlots ? 0 : 2 * slotBytes(keyToRowIdMap, true);
        if (keyCacheAccount.getBytes() > 0) {
            // what the maps allocated since then no longer counts against the growth
            reserveKeyMemory(keyToRowIdMap, keyLimit);
        }
        final long granted = budget.tryGrowKeyCache(keyCacheAccount, held, wanted, least, peak);
        if (granted == 0) {
            return -1;
        }
        final long grownLimit = keyLimit + granted / keyEntryBytes;
        final long slotKeys = hasVarSizeKey ? grownLimit - heldKeys(keyToRowIdMap) + keyToRowIdMap.size() : grownLimit;
        boolean isCommitted = false;
        try {
            if (slotKeys <= 0) {
                return -1;
            }
            // past the cap, so the map holds the cap short of its load factor; for a key of variable size, its keys
            // and the room the growth leaves
            keyToRowIdMap.setKeyCapacity((int) Math.min(Integer.MAX_VALUE, slotKeys + KEY_CACHE_SLOT_MARGIN));
            reserveKeyMemory(keyToRowIdMap, grownLimit);
            isCommitted = true;
        } catch (CairoException e) {
            if (!e.isOutOfMemory()) {
                throw e;
            }
            // the rest of the query took the memory since the grant: the scan goes on without the growth
            return -1;
        } finally {
            if (budget.finishKeyCacheGrowth(keyCacheAccount, granted, isCommitted)) {
                budget.wakeCapacityWaiters();
            }
        }
        keyLimit = grownLimit;
        // outside any budget lock, so an observer that waits holds no reclaim up
        final LongConsumer observer = keyGrowthObserver;
        if (observer != null) {
            observer.accept(keyLimit);
        }
        // a key memory that took the growth leaves no room
        final long room = keyRoom(keyToRowIdMap);
        return room > 0 ? room : -1;
    }

    /**
     * Gives back the growth of the key cache past its share: closes the key cache and miss maps so the next lookup
     * reopens them and starts over, and halves the growth ceiling so a cache that keeps losing memory stops growing.
     */
    private void giveBackKeyGrowth() {
        final QueryBudget budget = keyCacheAccount.getBudget();
        assert keyCache != null && budget != null;
        noteKeyPeak(keyCache);
        keyCache.close();
        Misc.free(keyMissMap);
        Misc.free(searchedKey);
        keyMissWatermark = Long.MIN_VALUE;
        final long grown = keyCacheAccount.getBytes();
        budget.releaseKeyCacheGrowth(keyCacheAccount, grown);
        keyGrowthCeiling = grown / 2;
        keyLimit = keyShare;
        keyReclaims++;
        isReclaimPending = true;
    }

    private void yieldKeyGrowthIfPressured() {
        final QueryBudget budget = keyCacheAccount.getBudget();
        if (budget == null) {
            return;
        }
        final long epoch = budget.getPressureEpoch();
        if (keyCacheAccount.getBytes() > 0 && (epoch != observedPressureEpoch || budget.isUnderPressure())) {
            giveBackKeyGrowth();
            MemoryTracker.publishResourceMemoryCurrentThread();
            observedPressureEpoch = budget.getPressureEpoch();
            budget.wakeCapacityWaiters();
        } else {
            observedPressureEpoch = epoch;
        }
    }

    /**
     * The keys the key cache and the key miss map have room for together, see {@link #registerKeyCache}: a scan caches
     * the key of a row only while there is room, or if the cache holds the key already, and counts the keys it adds,
     * or for a key of variable size what they take, see {@link #heldKeys}.
     */
    private long keyRoom(Map keyToRowIdMap) {
        if (keyLimit == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        return Math.max(0, keyLimit - heldKeys(keyToRowIdMap));
    }

    /**
     * The bytes a map of a key cache whose key has a variable size takes for the keys it holds, counting what it may
     * take as it grows: an unordered VARCHAR map {@link #keyEntryBytes} a key in its slots, and the arena it copies its
     * keys into a chunk at a time, so a chunk more than the arena holds; an ordered map its 8-byte offsets, twice over
     * for slots that double past their load factor, and its key memory, which doubles as well, so twice what its keys
     * use when that is more than it holds. Unless {@code isGrowthCounted}, the key memory counts as it is now.
     */
    private long heldBytes(@Nullable Map map, boolean isGrowthCounted) {
        if (map == null || !map.isOpen()) {
            return 0;
        }
        final long keyMemory = map.getKeyMemorySize();
        if (map instanceof OrderedMap) {
            return (long) Math.ceil(map.size() * 2.0 * Long.BYTES / keyLoadFactor)
                    + (isGrowthCounted ? Math.max(keyMemory, 2 * map.getUsedHeapSize()) : keyMemory);
        }
        return map.size() * keyEntryBytes + keyMemory + (isGrowthCounted ? keyChunkBytes : 0);
    }

    /**
     * The keys of {@link #keyEntryBytes} the key cache and the key miss map hold together, which their room counts, see
     * {@link #keyRoom}: their keys, or for a key of variable size, whose values its maps keep in their key memory, what
     * the maps take in keys of that many bytes, see {@link #heldBytes}.
     */
    private long heldKeys(Map keyToRowIdMap) {
        if (!hasVarSizeKey) {
            return keyToRowIdMap.size() + (keyMissMap != null ? keyMissMap.size() : 0);
        }
        final long bytes = heldBytes(keyToRowIdMap, true) + heldBytes(keyMissMap, true) + heldBytes(searchedKey, true);
        return (bytes + keyEntryBytes - 1) / keyEntryBytes;
    }

    /**
     * Keeps the memory reserved that the maps may still allocate for the keys of a cap of {@code limit}, see
     * {@link QueryBudget#reserveKeyMemory}: only the key memory of keys of variable size grows after the budget granted
     * it, as a growth allocates its slots at once. A query that lost its limit since the growth reserves nothing.
     */
    private void reserveKeyMemory(Map keyToRowIdMap, long limit) {
        if (hasVarSizeKey) {
            final long held = heldBytes(keyToRowIdMap, false) + heldBytes(keyMissMap, false) + heldBytes(searchedKey, false);
            final long bytes = limit == Long.MAX_VALUE ? 0 : Math.max(0, limit * keyEntryBytes - held);
            keyCacheAccount.getBudget().reserveKeyMemory(keyCacheAccount, bytes);
        }
    }

    /**
     * The bytes a map of the key cache holds, its slots and its key memory, see {@link #getKeyBytePeak}.
     */
    private long mapBytes(@Nullable Map map, boolean hasRows) {
        return map != null && map.isOpen() ? slotBytes(map, hasRows) + map.getKeyMemorySize() : 0;
    }

    /**
     * The bytes of the slots of a map of the key cache, which only grow until it closes: an unordered map keeps the key
     * in each, and the row of a map with values, an ordered one an 8-byte offset.
     */
    private long slotBytes(@Nullable Map map, boolean hasRows) {
        if (map == null || !map.isOpen()) {
            return 0;
        }
        final long entryBytes = map instanceof OrderedMap ? Long.BYTES : hasRows ? keyPayloadBytes : keyPayloadBytes - Long.BYTES;
        return entryBytes * map.getKeyCapacity();
    }

    /**
     * The room a scan has left once it added a key to the key cache, {@code room} before it: a key less, or for a key of
     * variable size, whose value took key memory, the room the cache has now.
     */
    private long takeKeyRoom(long room, Map keyToRowIdMap) {
        return hasVarSizeKey ? keyRoom(keyToRowIdMap) : room - 1;
    }

    /**
     * Tells whether the current row of a backward scan that searches alone holds its target key and qualifies.
     */
    private boolean isSearchedRow(RecordSink slaveAsOfJoinMapSink) {
        final MapKey key = searchedKey.withKey();
        key.put(record, slaveAsOfJoinMapSink);
        return !key.notFound() && (filter == null || filter.getBool(record));
    }

    private void noteKeyPeak(Map keyToRowIdMap) {
        if (IS_KEY_PEAK_MEASURED) {
            keyPeak = Math.max(keyPeak, keyToRowIdMap.size() + (keyMissMap != null ? keyMissMap.size() : 0));
            if (keyCacheAccount.getBudget() != null) {
                keyBytePeak = Math.max(keyBytePeak, mapBytes(keyToRowIdMap, true) + mapBytes(keyMissMap, true) + mapBytes(searchedKey, false));
            }
        }
    }

    /**
     * Starts the key cache over at row {@code rowId} of a forward scan, whose key the full cache cannot take: it empties
     * the key cache and the key miss map and moves the backward watermark up to the row, so the rows the scan reads from
     * there to the position make the cache complete above the watermark again, and a lookup of a key it lacks searches
     * below the row.
     */
    private void restartKeyCacheAt(Map keyToRowIdMap, long rowId) {
        noteKeyPeak(keyToRowIdMap);
        keyToRowIdMap.clear();
        if (keyMissMap != null && keyMissMap.isOpen()) {
            keyMissMap.clear();
        }
        keyMissWatermark = Long.MIN_VALUE;
        backwardWatermark = rowId;
    }

    private @Nullable MapValue findKeyMiss(Record masterRecord, RecordSink masterAsOfJoinMapSink) {
        if (keyMissMap == null || !keyMissMap.isOpen()) {
            return null;
        }
        final MapKey key = keyMissMap.withKey();
        key.put(masterRecord, masterAsOfJoinMapSink);
        return key.findValue();
    }

    private void beginForwardGap(long target) {
        final ForwardScan state = forwardScan;
        state.target = target;
        state.phase = ForwardPhase.COUNT;
        state.gapFrame = -1;
        state.gapRows = 0;
        state.gapLimit = Long.MAX_VALUE;
        if (!isWindowSwitchEnabled || target - forwardWatermark <= bwdScanMinGap) {
            return;
        }
        try {
            state.gapLimit = Math.max(bwdScanMinGap, Math.multiplyExact(backwardScanRows - bwdScanRowsAtPositionStart, bwdScanSwitchFactor));
        } catch (ArithmeticException ignore) {
            return;
        }
        final int frame = Rows.toPartitionIndex(forwardWatermark);
        if (frame == Rows.toPartitionIndex(target)) {
            state.gapRows = target - forwardWatermark;
        } else {
            state.gapFrame = frame;
        }
    }

    private boolean countForwardGap(SqlExecutionCircuitBreaker breaker) {
        final ForwardScan state = forwardScan;
        if (state.gapFrame < 0) {
            return true;
        }
        final int firstFrame = Rows.toPartitionIndex(forwardWatermark);
        final int lastFrame = Rows.toPartitionIndex(state.target);
        while (state.gapFrame <= lastFrame && state.gapRows <= state.gapLimit) {
            if (remainingBudget == 0) {
                return false;
            }
            remainingBudget--;
            final int frame = state.gapFrame;
            if (frame != firstFrame) {
                breaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            timeFrameCursor.jumpTo(frame);
            if (openFrame() > 0) {
                final long lo = frame == firstFrame ? Rows.toLocalRowID(forwardWatermark) + 1 : timeFrame.getRowLo();
                final long hi = frame == lastFrame ? Rows.toLocalRowID(state.target) + 1 : timeFrame.getRowHi();
                state.gapRows += hi - lo;
            }
            state.gapFrame++;
        }
        return true;
    }

    /**
     * Tells whether a key cache entry holds the latest row of its key at or before the current
     * ASOF position. Every entry does until a drop of the key cache keeps entries, see
     * {@link #dropKeyCache}. After such a drop, the forward scan writes rows above the drop
     * position, and a backward scan writes the first row of each key it reads, overwriting an older
     * one, so the entries that the scans wrote since the drop hold the latest row. An entry that the
     * drop kept holds a row at or below the forward watermark or the ASOF position of the time, and
     * a later row of its key may lie in the rows between that row and the drop position, which no
     * scan read. Once the backward scans pass the entry's own row, they have read all those rows:
     * an entry still unchanged is the latest row.
     * <p>
     * With a filter, an entry may also hold {@link #UNRESOLVED_ROW_ID}: a backward scan read rows
     * of the key, and none of them passed the filter. Such an entry holds no row to return.
     *
     * @param rowId the row id that the entry holds
     * @return true if the lookup can return the entry's row
     */
    private boolean isKeyCacheEntryValid(long rowId) {
        return rowId != UNRESOLVED_ROW_ID && (rowId > restartRowId || rowId >= backwardWatermark);
    }

    private void recordKeyMiss(@Nullable MapValue missValue, Record masterRecord, RecordSink masterAsOfJoinMapSink, long rowId, Map keyToRowIdMap) {
        if (keyMissMap == null) {
            return;
        }
        if (missValue == null) {
            if (keyRoom(keyToRowIdMap) == 0 && growKeyRoom(keyToRowIdMap) < 0) {
                // a later lookup of the key searches for it again
                return;
            }
            keyMissMap.reopen();
            final MapKey key = keyMissMap.withKey();
            key.put(masterRecord, masterAsOfJoinMapSink);
            missValue = key.createValue();
            missValue.putLong(0, rowId);
        } else if (missValue.getLong(0) < rowId) {
            missValue.putLong(0, rowId);
        }
        keyMissWatermark = Math.max(keyMissWatermark, rowId);
    }

    private long openFrame() {
        if (matchPhase == MatchPhase.START) {
            return timeFrameCursor.open();
        }
        final long rows = timeFrameCursor.tryOpen();
        if (rows == TimeFrameCursor.FRAME_PENDING) {
            throw QueryPendingException.INSTANCE;
        }
        return rows;
    }

    private long rowGapLowerBound(long fromRowId, long toRowId) {
        final int toFrameIndex = Rows.toPartitionIndex(toRowId);
        if (Rows.toPartitionIndex(fromRowId) == toFrameIndex) {
            return toRowId - fromRowId;
        }
        timeFrameCursor.jumpTo(toFrameIndex);
        return openFrame() > 0 ? Rows.toLocalRowID(toRowId) - timeFrame.getRowLo() : 0;
    }

    /**
     * Applies the relative switch check to a run of ASOF positions that sit at most the min gap
     * apart. No single gap of such a run passes the min gap test of
     * {@link #shouldSwitchToForwardScan}, so backward-only mode would re-scan for the key at every
     * position however long the run is. The gaps and the backward scan cost at the positions they
     * connect accumulate into a window instead. Once the window covers more than the min gap, the
     * check compares the window's cost with the rows a forward scan would have read over the same
     * distance, and the next window starts. Runs only when the window switch is enabled, see the
     * constructor.
     *
     * @param gap distance in rows from the previous ASOF position to the current one
     * @return true if forward scan mode should be activated
     */
    private boolean shouldSwitchToForwardScanOverWindow(long gap) {
        boolean isSwitch = false;
        boolean isWindowOpen = gap > 0 && gap <= bwdScanMinGap;
        if (isWindowOpen) {
            bwdScanWindowGap += gap;
            if (bwdScanWindowGap > bwdScanMinGap) {
                isSwitch = shouldSwitchToForwardScan(
                        backwardScanRows - bwdScanRowsAtWindowStart,
                        bwdScanWindowGap,
                        bwdScanMinGap,
                        bwdScanSwitchFactor,
                        Long.MAX_VALUE
                );
                isWindowOpen = false;
            }
        }
        if (!isWindowOpen) {
            // The window is spent, or the gap is above the min gap and had its own check; a
            // cross-frame gap is far above it. Either way, a new window starts at the current position.
            bwdScanWindowGap = 0;
            bwdScanRowsAtWindowStart = backwardScanRows;
        }
        return isSwitch;
    }
    private enum ForwardPhase { IDLE, COUNT, COPY }

    private enum MatchPhase { START, TIMESTAMP, CANDIDATES, CHECK_TOLERANCE }

    private enum TimestampPhase {
        BOOKMARK, BOOKMARK_ROW, BOOKMARK_NEXT, CACHE_SUCCESSOR, PREVIOUS, SEEK, ESTIMATE, NEXT, OPEN_NEXT, LINEAR, BINARY, DONE
    }

    private final class TimestampLookup {
        private int bestFrame;
        private long bestRow;
        private int frame;
        private boolean fromFirst;
        private long hi;
        private long lo;
        private TimestampPhase phase;
        private long result;
        private long rowMatch;
        private long scanStart;
        private long target;

        private long timestampAt(long row) {
            timeFrameCursor.recordAtRowIndex(record, row);
            return scaleTimestamp(record.getTimestamp(timestampIndex), slaveTsScale);
        }

        private void rememberFrame() {
            bestFrame = timeFrame.getFrameIndex();
            bestRow = timeFrame.getRowHi() - 1;
            bookmarkCurrentFrame(0);
        }

        private void readBookmark() {
            remainingBudget--;
            timeFrameCursor.jumpTo(bookmarkedFrameIndex);
            if (openFrame() > 0) {
                if (scaleTimestamp(timeFrame.getTimestampHi() - 1, slaveTsScale) <= target) {
                    rememberFrame();
                } else if (scaleTimestamp(timeFrame.getTimestampLo(), slaveTsScale) <= target) {
                    if (bookmarkedRowIndex < timeFrame.getRowHi()) {
                        phase = TimestampPhase.BOOKMARK_ROW;
                    } else {
                        startRows(timeFrame.getRowLo());
                    }
                    return;
                } else {
                    frame = bookmarkedFrameIndex - 1;
                    phase = TimestampPhase.PREVIOUS;
                    return;
                }
            }
            phase = TimestampPhase.ESTIMATE;
        }

        private void readBookmarkedRow() {
            remainingBudget--;
            timeFrameCursor.recordAt(record, bookmarkedFrameIndex, bookmarkedRowIndex);
            if (scaleTimestamp(record.getTimestamp(timestampIndex), slaveTsScale) > target) {
                startRows(timeFrame.getRowLo());
            } else if (bookmarkedRowIndex + 1 == timeFrame.getRowHi()) {
                startRows(bookmarkedRowIndex);
            } else {
                phase = TimestampPhase.BOOKMARK_NEXT;
            }
        }

        private void readBookmarkedSuccessor() {
            remainingBudget--;
            final long next = timestampAt(bookmarkedRowIndex + 1);
            if (next > target) {
                result = Rows.toRowID(bookmarkedFrameIndex, bookmarkedRowIndex);
                cacheAsOfRow(result, Long.MIN_VALUE, next);
                phase = TimestampPhase.DONE;
            } else {
                startRows(bookmarkedRowIndex);
            }
        }

        private void readPrevious(SqlExecutionCircuitBreaker circuitBreaker) {
            if (frame < 0) {
                timeFrameCursor.toTop();
                fromFirst = true;
                phase = TimestampPhase.NEXT;
                return;
            }
            remainingBudget--;
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            timeFrameCursor.jumpTo(frame);
            if (openFrame() > 0) {
                if (scaleTimestamp(timeFrame.getTimestampHi() - 1, slaveTsScale) <= target) {
                    rememberFrame();
                    phase = TimestampPhase.ESTIMATE;
                    return;
                }
                if (scaleTimestamp(timeFrame.getTimestampLo(), slaveTsScale) <= target) {
                    startRows(timeFrame.getRowLo());
                    return;
                }
            }
            frame--;
        }

        private void readEstimate() {
            remainingBudget--;
            final int estimate = timeFrame.getFrameIndex();
            if (estimate >= 0 && openFrame() > 0) {
                if (scaleTimestamp(timeFrame.getTimestampHi() - 1, slaveTsScale) <= target) {
                    rememberFrame();
                } else if (scaleTimestamp(timeFrame.getTimestampLo(), slaveTsScale) <= target) {
                    startRows(timeFrame.getRowLo());
                    return;
                } else if (estimate == 0) {
                    cacheAsOfRow(Long.MIN_VALUE, target, scaleTimestamp(timeFrame.getTimestampLo(), slaveTsScale));
                    phase = TimestampPhase.DONE;
                    return;
                }
            }
            if (estimate > 0 && bestFrame < 0) {
                frame = estimate - 1;
                phase = TimestampPhase.PREVIOUS;
                return;
            }
            fromFirst = timeFrame.getFrameIndex() < 0;
            phase = TimestampPhase.NEXT;
        }

        private void readNext() {
            remainingBudget--;
            if (scaleTimestamp(timeFrame.getTimestampEstimateHi(), slaveTsScale) <= target) {
                if (openFrame() > 0) {
                    rememberFrame();
                }
                phase = TimestampPhase.NEXT;
                return;
            }
            final long estimateLo = scaleTimestamp(timeFrame.getTimestampEstimateLo(), slaveTsScale);
            if (estimateLo <= target) {
                if (openFrame() == 0) {
                    phase = TimestampPhase.NEXT;
                } else if (scaleTimestamp(timeFrame.getTimestampHi() - 1, slaveTsScale) <= target) {
                    rememberFrame();
                    phase = TimestampPhase.NEXT;
                } else {
                    final long actualLo = scaleTimestamp(timeFrame.getTimestampLo(), slaveTsScale);
                    if (actualLo <= target) {
                        startRows(timeFrame.getRowLo());
                    } else {
                        if (bestFrame < 0) {
                            bookmarkCurrentFrame(0);
                        }
                        finishBefore(actualLo);
                    }
                }
            } else if (bestFrame >= 0) {
                finishBefore(estimateLo);
            } else {
                if (fromFirst && openFrame() > 0) {
                    cacheAsOfRow(Long.MIN_VALUE, target, scaleTimestamp(timeFrame.getTimestampLo(), slaveTsScale));
                }
                bookmarkCurrentFrame(0);
                phase = TimestampPhase.DONE;
            }
        }

        private void finishBefore(long nextTimestamp) {
            if (bestFrame >= 0) {
                result = bookmarkAndCacheBest(bestFrame, bestRow, target, nextTimestamp);
            } else if (fromFirst) {
                cacheAsOfRow(Long.MIN_VALUE, target, nextTimestamp);
            }
            phase = TimestampPhase.DONE;
        }

        private void startRows(long start) {
            bookmarkCurrentFrame(start);
            timeFrameCursor.recordAt(record, timeFrame.getFrameIndex(), timeFrame.getRowLo());
            lo = scanStart = start;
            hi = Math.min(start + lookahead, timeFrame.getRowHi());
            rowMatch = Long.MIN_VALUE;
            phase = TimestampPhase.LINEAR;
        }

        private void linearScanAsOf(SqlExecutionCircuitBreaker circuitBreaker) {
            while (lo < hi && remainingBudget > 0) {
                remainingBudget--;
                if (timestampAt(lo) > target) {
                    finishRows();
                    return;
                }
                rowMatch = lo++;
                if (lo < hi && ((lo - scanStart) & (CIRCUIT_BREAKER_CHECK_INTERVAL - 1)) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
            }
            if (lo == hi) {
                if (hi == timeFrame.getRowHi()) {
                    finishRows();
                } else {
                    rowMatch = hi - 1;
                    hi = timeFrame.getRowHi() - 1;
                    phase = TimestampPhase.BINARY;
                }
            }
        }

        private void binarySearchAsOf() {
            while (remainingBudget > 0 && lo <= hi) {
                remainingBudget--;
                if (hi - lo > LINEAR_SCAN_LIMIT) {
                    final long mid = (lo + hi) >>> 1;
                    if (timestampAt(mid) <= target) {
                        rowMatch = mid;
                        lo = mid + 1;
                    } else {
                        hi = mid - 1;
                    }
                } else if (timestampAt(lo) <= target) {
                    rowMatch = lo++;
                } else {
                    finishRows();
                    return;
                }
            }
            if (lo > hi) {
                finishRows();
            }
        }

        private void finishRows() {
            if (rowMatch != Long.MIN_VALUE) {
                bookmarkCurrentFrame(rowMatch);
                result = Rows.toRowID(bookmarkedFrameIndex, rowMatch);
                if (rowMatch + 1 < timeFrame.getRowHi()) {
                    phase = TimestampPhase.CACHE_SUCCESSOR;
                    return;
                }
            } else if (bestFrame >= 0) {
                bookmarkedFrameIndex = bestFrame;
                bookmarkedRowIndex = bestRow;
                result = Rows.toRowID(bestFrame, bestRow);
            }
            phase = TimestampPhase.DONE;
        }
    }

    private static final class ForwardScan {
        private int frame;
        private int gapFrame;
        private long gapLimit;
        private long gapRows;
        private SymbolTranslatingRecord masterSymbols;
        private boolean needsOpen;
        private boolean nextFrame;
        private ForwardPhase phase = ForwardPhase.IDLE;
        // the keys the scan may still add to the key cache, see keyRoom(), or -1 once the limit has no headroom for more
        private long room;
        private long row;
        private long target;
        private int visits;
    }

    private static final class BackwardScan {
        private int frame = -1;
        // whether the scan searches for the target alone, see beginSearchAlone()
        private boolean isAlone;
        private long masterHash;
        private MapValue miss;
        private boolean needsOpen;
        private long result;
        // the keys the scan may still add to the key cache, see keyRoom(), or -1 once the limit has no headroom for more
        private long room;
        private long row;
        private long start;
        private long stop;
        private int visits;
    }

}
