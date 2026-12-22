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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkTemplate;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.join.NullRecordFactory;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.NullKeyMatch;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The build of a hash join step: the rows of one input of the step, which every {@link BatchHashProbe} of the step
 * reads, keyed by a {@link HashKeyTable}, with the facts of the join that the probes read. A step that owns its master,
 * see {@link HashJoinStep}, opens both inputs and chooses the input each execution builds, see {@link #orient}; a build
 * without one builds its slave, which its first reader opens, and its probes read their master from the drivers they
 * run in. The build owns its slave and reads the master its step owns.
 * <p>
 * The build keeps one row locator per row and fetches the payload for the probe's output batches by locator. Without
 * keys every build row matches. Rows the probe NULL-extends read {@link BatchPageRows#NULL_ROW}. Over a table scan of
 * explicit reads, whose storage the query's limit charges, the build pins the storage of its rows up to its share of the
 * limit and keeps the rows past it by the locators of the scan's rows, see
 * {@link BatchPageRows.Policy#PIN_THEN_LOCATE}: each driver's probe then reads the columns of variable size of the
 * build rows of an output batch back, each distinct row once.
 * <p>
 * The build collects its input in lanes: the owner's single lane, which reads the input's batches, or one lane per
 * driver of a table scan that feeds the build directly. A lane holds the runs of rows of the morsels its driver read,
 * and the build numbers its rows by morsel ordinal and their place in the morsel, whatever lane read them and whenever
 * it finished, so the row order, the chains and the unmatched rows are those of a serial read of the input. A build
 * that only counts the rows of each key keeps no payload.
 * <p>
 * Each execution opens the build for its first reader and releases it after its last, see {@link SharedOpen}: the step,
 * each driver's probe and each reader of the rows nothing matched attach through a hold of their own. The owner of the
 * build, its step or the preparation of its segment, runs {@link #build()}, the only writer of what the probes read: the
 * row count, the payload, the chains and the NULL-key chain, which the open and the release of the build reset. Once
 * {@link #build()} returned true, the build is read-only for the rest of the execution but for what probes store as they
 * match, each written so concurrent probes lose nothing: the match flags, the found keys of a counting table, and the
 * NULL-key progress of a step NULL-extended by its ON residual, which runs on one driver. The probes read nothing of it
 * before, which they assert once a batch, see {@link #isBuilt()}, as do the accessors that run once a batch or less.
 * The accessors a probe calls for each row assert nothing: their size decides how far the JIT inlines the key lookup
 * into the probe's loop.
 */
final class HashBuild implements MatchedRows, QuietCloseable {
    // a row's locator: its page and physical row, and its copy row
    private static final int LOCATOR_BYTES = Long.BYTES + Integer.BYTES;
    private final boolean canReadAhead;
    private final MatchFlags flags = new MatchFlags();
    private final boolean isMasterMarked;
    private final boolean isMasterPreserved;
    private final boolean isSlavePreserved;
    private final @Nullable HashKeyTable keys;
    // the key set of a SEMI or ANTI step with keys, in place of the key table, see KeySetBuild
    private final @Nullable KeySetTable keySet;
    // the kind of the step, which decides what a probe row emits by whether it found build rows
    private final JoinKind kind;
    private final DirectIntList links = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    // the master, which the step that owns it opens, or null for a build without a step
    private final @Nullable BatchPipeline master;
    private final int masterColumnCount;
    // the master column that holds a key set's keys as their bytes, see NativeKeyBatch, or -1
    private final int masterKeyColumn;
    private final int masterLongKey;
    // the master as a build, when the plan or the execution can build it
    private final @Nullable BuildInput masterInput;
    private final @Nullable Record masterNullRecord;
    private final @Nullable RecordSink masterSink;
    private final @Nullable NullKeyMatch nullKeyMatch;
    // NULL in the columns of either input, the record of the probing input's NULL row that the ON residual reads
    private final BatchView nullRow;
    private final SharedOpen<SqlExecutionContext> opens = new SharedOpen<>(this::openBuild, this::releaseBuild);
    private final @Nullable Runnable rowsListener;
    // per morsel ordinal: the build ordinal of its run's first row, the lane that read the run and its row count
    private final IntList runBases = new IntList();
    private final IntList runLanes = new IntList();
    private final IntList runRows = new IntList();
    private final BatchPipeline slave;
    private final int slaveColumnCount;
    private final int slaveLongKey;
    private final BuildInput slaveInput;
    private final @Nullable Record slaveNullRecord;
    private final @Nullable RecordSink slaveSink;
    private BatchPipeline build;
    // the input the execution builds
    private BuildInput built;
    private int buildRowCount;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the execution the build is open in
    private @Nullable SqlExecutionContext executionContext;
    private boolean hasProbeRow;
    // whether a lane collected a row in this execution, which tells before the build ends that a probe can be reached
    private volatile boolean hasRows;
    private boolean isBuildPreserved;
    private boolean isBuilt;
    private boolean isCollected;
    private boolean isMasterBuilt;
    private boolean isProbePreserved;
    private int nullChainHead;
    private int nullChainToMatch;
    private BatchPageRows payload;
    private BatchView payloadCopy;

    /**
     * Takes {@code slave} and {@code keys}, and reads {@code master}, which its step owns, or null when the probes read
     * their master from their drivers; the build then builds its slave. {@code joinKeys} keys the build rows, null with
     * {@code keys} without keys. {@code nullKeyMatch} is null unless the ON residual decides the NULL extension.
     * {@code buildSide}: MASTER, SLAVE, or SMALLER to build the input that reports fewer rows when it opens.
     * {@code isMasterMarked}: a BOOLEAN column after the slave columns tells whether a row holds a master row, which an
     * OUTER CROSS join reads. {@code masterSegment} and {@code slaveSegment}: the driver segments of the table scans
     * whose drivers feed the build of the master or of the slave directly, one lane each, or null; a build that builds
     * the input that reports fewer rows when it opens has each input that is one delivers its rows to the lanes when
     * the execution builds it and through its delivery when it probes it. {@code rowsListener} runs on the thread that
     * collects the first row of an execution, or is null.
     */
    HashBuild(
            @Nullable BatchPipeline master,
            BatchPipeline slave,
            RecordMetadata masterMetadata,
            RecordMetadata slaveMetadata,
            JoinKind kind,
            BuildSide buildSide,
            @Nullable JoinKeys joinKeys,
            @Nullable HashKeyTable keys,
            @Nullable KeySetTable keySet,
            @Nullable NullKeyMatch nullKeyMatch,
            boolean isMasterMarked,
            @Nullable DriverSegment masterSegment,
            @Nullable DriverSegment slaveSegment,
            @Nullable Runnable rowsListener
    ) throws SqlException {
        assert (master != null || buildSide == BuildSide.SLAVE) && (joinKeys == null) == (keys == null && keySet == null)
                && (keys == null || keySet == null) && (!isMasterMarked || kind.isMasterNulling())
                && (!kind.isFiltering() || buildSide == BuildSide.SLAVE && !isMasterMarked && nullKeyMatch == null)
                && (keySet == null || kind.isFiltering())
                && (masterSegment == null || buildSide != BuildSide.SLAVE && joinKeys != null)
                && (slaveSegment == null || buildSide != BuildSide.MASTER && joinKeys != null);
        this.master = master;
        this.slave = slave;
        this.keys = keys;
        this.keySet = keySet;
        masterLongKey = joinKeys != null ? joinKeys.getLayout().getSingleLongKeyColumn(masterMetadata, true) : -1;
        slaveLongKey = joinKeys != null ? joinKeys.getLayout().getSingleLongKeyColumn(slaveMetadata, false) : -1;
        this.nullKeyMatch = nullKeyMatch;
        this.isMasterMarked = isMasterMarked;
        this.rowsListener = rowsListener;
        this.masterColumnCount = masterMetadata.getColumnCount();
        this.slaveColumnCount = slaveMetadata.getColumnCount();
        this.kind = kind;
        this.isMasterPreserved = isMasterPreserved(kind);
        this.isSlavePreserved = isSlavePreserved(kind);
        this.canReadAhead = canReadAhead(kind, isMasterMarked, nullKeyMatch);
        this.masterSink = JoinKeys.newMasterSink(joinKeys);
        this.slaveSink = JoinKeys.newSlaveSink(joinKeys);
        this.masterKeyColumn = keySet != null ? joinKeys.getLayout().getSingleKeyColumn(masterMetadata, true, KeySetTable::isIntegerKey) : -1;
        final int slaveKeyColumn = keySet != null ? joinKeys.getLayout().getSingleKeyColumn(slaveMetadata, false, KeySetTable::isIntegerKey) : -1;
        this.masterInput = buildSide != BuildSide.SLAVE
                ? new BuildInput(masterMetadata, masterSink, masterKeyColumn, master, masterSegment, masterSegment != null ? joinKeys.getMasterSinks() : null)
                : null;
        try {
            this.slaveInput = new BuildInput(slaveMetadata, slaveSink, slaveKeyColumn, slave, slaveSegment,
                    slaveSegment != null ? joinKeys.getSlaveSinks() : null);
        } catch (Throwable th) {
            Misc.free(masterInput, th);
            throw th;
        }
        this.nullRow = BatchView.nullRow(Math.max(masterColumnCount, slaveColumnCount));
        this.masterNullRecord = nullKeyMatch != null ? NullRecordFactory.getInstance(masterMetadata) : null;
        this.slaveNullRecord = nullKeyMatch != null ? NullRecordFactory.getInstance(slaveMetadata) : null;
    }

    /**
     * Whether the step of a join of {@code kind} keeps the order of the probing input, see {@link #canReadAhead()}: it
     * preserves neither input, which an OUTER CROSS join's gate makes it do, marks no master row and decides no NULL
     * extension by its ON residual.
     */
    static boolean canReadAhead(JoinKind kind, boolean isMasterMarked, @Nullable NullKeyMatch nullKeyMatch) {
        return !isMasterPreserved(kind) && !isSlavePreserved(kind) && !isMasterMarked && nullKeyMatch == null;
    }

    static boolean isMasterPreserved(JoinKind kind) {
        return kind == JoinKind.LEFT_OUTER || kind == JoinKind.FULL_OUTER || kind.isMasterNullExtensionRead();
    }

    static boolean isSlavePreserved(JoinKind kind) {
        return kind == JoinKind.RIGHT_OUTER || kind == JoinKind.FULL_OUTER;
    }

    /**
     * The rows of the table scan whose rows {@code input} delivers unchanged, of {@code metadata}, which a build keeps
     * by locator past its share of the query's limit: rows of a scan of explicit reads with columns of variable size,
     * which the scan locates, see {@link BatchPipeline#retainScanRows}; null for any other input, whose pages stay
     * mapped, or whose values the build copies.
     */
    private static @Nullable RetainedRows retainBuildRows(BatchPipeline input, RecordMetadata metadata) {
        if (input.retainsNativePages() || !BatchPageRows.hasWideColumns(metadata)) {
            return null;
        }
        return input.retainScanRows(null);
    }

    /**
     * Frees the slave, the inputs and the key table; the readers released the build before.
     */
    @Override
    public void close() {
        assert !opens.isOpen() : "build closed while a reader holds it";
        Throwable failure = Misc.freeBestEffort(null, slave);
        failure = Misc.freeBestEffort(failure, masterInput);
        failure = Misc.freeBestEffort(failure, slaveInput);
        failure = Misc.freeBestEffort(failure, keys);
        failure = Misc.freeBestEffort(failure, keySet);
        Misc.free(nullRow);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * The rows whose match flags the scan for the rows nothing matched reads. A build that the execution stopped
     * before it completed, as an empty build of a later step stops it, never started, as
     * {@link BatchHashBuilds} starts no build before every earlier one that ends the probe when empty holds a row.
     */
    @Override
    public long getUnmatchedScanRows() {
        assert isBuilt || buildRowCount == 0;
        return buildRowCount;
    }

    /**
     * The rows of the build no probe row matched, which the drivers of the parallel scan for them read; the step is
     * neither NULL-extended by its ON residual nor marks its master rows, which a step of one driver does.
     */
    @Override
    public MatchedRows.Reader newUnmatchedReader(CairoConfiguration configuration, int columnCount) {
        assert nullKeyMatch == null && !isMasterMarked;
        return new UnmatchedReader();
    }

    /**
     * Binds {@code view} to the layout of the build's keys, which a probe stages its rows' keys in.
     */
    void bindKeys(OrderedMap.ProbeView view) {
        keys.bindLayout(view);
    }

    /**
     * Builds once per execution, resuming after a task wait, and tells whether a probe can produce a row. Only the
     * owner of the build calls it, on one thread at a time.
     */
    boolean build() {
        assert opens.isOpen() : "build of a closed build";
        if (!isBuilt) {
            if (!isCollected) {
                BatchView batch;
                while ((batch = build.next()) != null) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    built.lanes.getQuick(0).append(0, batch);
                }
                sealRuns();
                isCollected = true;
            }
            if (keySet != null) {
                keySet.seal(built.keySetLanes, buildRowCount);
            } else if (keys != null) {
                if (!keys.isCounting()) {
                    if (links.getCapacity() < buildRowCount) {
                        links.setCapacity(buildRowCount);
                    }
                    links.setPos(buildRowCount);
                }
                keys.seal(buildRowCount, built.collectors, links, runBases);
            }
            nullChainHead = -1;
            if (nullKeyMatch != null && isBuildPreserved && buildRowCount > 0) {
                nullChainHead = keys.find(isMasterBuilt ? slaveNullRecord : masterNullRecord, isMasterBuilt ? slaveSink : masterSink);
            }
            if (isBuildPreserved && !isCounting()) {
                flags.reset(buildRowCount);
            }
            hasProbeRow = false;
            nullChainToMatch = 0;
            if (!isPerHashedRow()) {
                for (int row = nullChainHead; row >= 0; row = links.get(row)) {
                    nullChainToMatch++;
                }
            }
            isBuilt = true;
        }
        return buildRowCount > 0 || isEmptyBuildProbed();
    }

    int buildOffset() {
        return isMasterBuilt ? 0 : masterColumnCount;
    }

    /**
     * The build ordinal of the row a key set of rows references by {@code reference}, see {@link KeySetTable#rowReference}.
     */
    int buildOrdinal(long reference) {
        return runBases.getQuick(Numbers.decodeHighInt(reference)) + Numbers.decodeLowInt(reference);
    }

    /**
     * Whether the output keeps the order of the probing input with each probe row's rows together, so a tail of it
     * reads from the tail of that input.
     */
    boolean canReadAhead() {
        return canReadAhead;
    }

    /**
     * The memory the build takes at most in this execution under query memory limit {@code limit}, for which
     * {@link BatchHashBuilds} keeps headroom before it runs another build alongside: each row the table scan of a
     * local build can deliver takes a key entry until its partition is inserted and at most as much again in the key
     * table, two locators, a link, a match flag and a copy of its fixed-size columns, each lane fills at most a page of
     * key entries per bucket, each partition's key table starts with a page, and a scan with explicit reads holds the
     * windows it reads, as the lanes copy the rows they keep, see {@link DriverSegment#readWindowBytes()}. Over rows
     * the scan keeps by locator, a row's copy takes the columns the scan does not locate and the entries of those it
     * does, and the locator of the row beside it, and the lanes pin the storage of their batches within the eighth of
     * the limit that the pinning stores of the query share, see {@link BatchPageRows.Policy#PIN_THEN_LOCATE}; the
     * bytes the values of a column of variable size take a row on average, as the scan measured them, stand for those
     * of each row, in the copies and the windows. A build that keeps no rows, see {@link #isCounting()}, takes the keys
     * and the windows alone. -1 when the build is not local, the scan cannot tell its rows or the bytes of its windows,
     * as it reads a column of variable size it did not measure, a key's size is not fixed, or the input has columns of
     * variable size whose values a lane copies from frames it cannot pin.
     */
    long estimateBuildBytes(long limit) {
        final long rows = built.segment != null ? built.segment.scanReportedSize() : -1;
        final long keyTableBytes = rows < 0 ? -1 : keys != null ? keys.estimateBytes(rows, built.lanes.size())
                : keySet != null ? keySet.estimateBytes(rows, built.lanes.size()) : -1;
        final long windowBytes = keyTableBytes < 0 ? -1 : built.segment.readWindowBytes();
        if (windowBytes < 0) {
            return -1;
        }
        if (isCounting()) {
            return keyTableBytes + windowBytes;
        }
        final long copyBytes;
        final long pinnedBytes;
        if (built.retained != null) {
            final long copyRowBytes = built.retained.getCopyRowBytes();
            // the scan measured each column of variable size the lanes copy, as the measure decided they copy it
            assert copyRowBytes >= 0 : "copy of an unmeasured column";
            copyBytes = copyRowBytes + Long.BYTES;
            pinnedBytes = limit / 8;
        } else if (BatchPageRows.hasWideColumns(built.metadata)) {
            return -1;
        } else {
            copyBytes = built.fixedBytes;
            pinnedBytes = 0;
        }
        return keyTableBytes + rows * (2L * LOCATOR_BYTES + Integer.BYTES + Byte.BYTES + copyBytes) + windowBytes + pinnedBytes;
    }

    /**
     * The first build row of the chain of a step without keys, or -1.
     */
    int first() {
        return buildRowCount > 0 ? 0 : -1;
    }

    int getBuildColumnCount() {
        return isMasterBuilt ? masterColumnCount : slaveColumnCount;
    }

    int getBuildRowCount() {
        return buildRowCount;
    }

    /**
     * The kind of the step whose probes read the build.
     */
    JoinKind getKind() {
        return kind;
    }

    int getMasterColumnCount() {
        return masterColumnCount;
    }

    /**
     * The match flags of the build rows, which a step that emits the build rows nothing matched stores.
     */
    MatchFlags getMatchFlags() {
        return flags;
    }

    int getNullChainHead() {
        assert isBuilt;
        return nullChainHead;
    }

    @Nullable NullKeyMatch getNullKeyMatch() {
        return nullKeyMatch;
    }

    BatchView getNullRow() {
        return nullRow;
    }

    int getProbeColumnCount() {
        return isMasterBuilt ? slaveColumnCount : masterColumnCount;
    }

    /**
     * The slave, which the build owns and the step that owns the master opens.
     */
    BatchPipeline getSlave() {
        return slave;
    }

    int getSlaveColumnCount() {
        return slaveColumnCount;
    }

    /**
     * The build rows that no probe row matched, which a RIGHT or FULL step that counts its rows adds once every probe
     * finished: the rows of the keys no probe row found in a build that counts them, else the rows whose match flag no
     * probe stored.
     */
    long getUnmatchedRowCount() {
        assert isBuilt;
        if (isCounting()) {
            return keys.countUnmatched();
        }
        long count = 0;
        for (long row = flags.nextUnmatched(0, buildRowCount); row < buildRowCount; row = flags.nextUnmatched(row + 1, buildRowCount)) {
            count++;
        }
        return count;
    }

    boolean hasKeys() {
        return keys != null || keySet != null;
    }

    boolean hasProbeRow() {
        return hasProbeRow;
    }

    /**
     * Whether a lane collected a row in this execution, which a build that has not ended tells already.
     */
    boolean hasRows() {
        return hasRows;
    }

    /**
     * The first build row of the chain of the key {@code view} staged, or -1.
     */
    int head(OrderedMap.ProbeView view) {
        return buildRowCount > 0 ? keys.find(view) : -1;
    }

    boolean isBuildPreserved() {
        return isBuildPreserved;
    }

    /**
     * Whether {@link #build()} returned true in this execution, after which the probes read the build.
     */
    boolean isBuilt() {
        return isBuilt;
    }

    /**
     * Whether the build keeps no rows: it only counts the rows of each key, which {@link #matchCount} reads, or keeps
     * the keys of a key set, or their summaries, which a probe row's key decides alone.
     */
    boolean isCounting() {
        return keySet != null ? keySet.isCounting() : keys != null && keys.isCounting();
    }

    /**
     * Whether the build keeps every row's key and reference in a key set, whose candidate pairs the probes evaluate the
     * ON residual over, see {@link KeySetTable.Probe#beginPairs}.
     */
    boolean isKeyRows() {
        return keySet != null && !keySet.isCounting();
    }

    /**
     * Whether the build keeps a key set of a SEMI or ANTI step, which the probes look up a batch at a time, see
     * {@link #newKeySetProbe}.
     */
    boolean isKeySet() {
        return keySet != null;
    }

    /**
     * Whether the drivers of the table scan of the input the execution builds collect the build.
     */
    boolean isLocalBuild() {
        return built.segment != null;
    }

    boolean isSmallLocalBuild() {
        return built != null && built.segment != null && built.segment.isSmallJoinInput();
    }

    long getSingleLongKey() {
        return keys.getSingleLongKey();
    }

    int getIndexedLongProbeColumn() {
        return keys != null && keys.hasLongIndex() ? (isMasterBuilt ? slaveLongKey : masterLongKey) : -1;
    }

    int longHead(long key) {
        return keys.findLong(key);
    }

    boolean isMasterBuilt() {
        return isMasterBuilt;
    }

    boolean isMasterMarked() {
        return isMasterMarked;
    }

    boolean isNullChainMatched() {
        return nullChainToMatch == 0;
    }

    /**
     * Whether a step NULL-extended by its ON residual tests the NULL-key rows of the build against the residual alone,
     * which reads only the built input.
     */
    boolean isPerHashedRow() {
        return nullKeyMatch == (isMasterBuilt ? NullKeyMatch.PER_MASTER_ROW : NullKeyMatch.PER_SLAVE_ROW);
    }

    /**
     * Whether a step NULL-extended by its ON residual tests its NULL-key probe rows against the residual alone, which
     * reads only the probed input.
     */
    boolean isPerProbedRow() {
        return nullKeyMatch == (isMasterBuilt ? NullKeyMatch.PER_SLAVE_ROW : NullKeyMatch.PER_MASTER_ROW);
    }

    /**
     * Whether a probe emits rows when the build holds none: one that preserves the probing input emits each of its rows
     * NULL-extended, and an ANTI probe each of them unmatched.
     */
    boolean isEmptyBuildProbed() {
        return isProbePreserved || kind == JoinKind.ANTI;
    }

    boolean isProbePreserved() {
        return isProbePreserved;
    }

    /**
     * Records that a row of the NULL-key chain passed the ON residual with a probe row; {@code isWholeChain} when one
     * pass matches every row of the chain.
     */
    void markNullChainMatched(boolean isWholeChain) {
        nullChainToMatch = isWholeChain ? 0 : nullChainToMatch - 1;
    }

    void markProbeRow() {
        hasProbeRow = true;
    }

    /**
     * The lookups of one probe in a key set build, whose probing keys {@code sink} encodes.
     */
    KeySetTable.Probe newKeySetProbe(RecordSink sink) {
        // a key set build builds its slave, see the constructor
        assert keySet != null;
        return keySet.newProbe(sink, masterKeyColumn);
    }

    /**
     * The build rows of the key {@code view} staged, in a build that counts them, which a step that emits the build
     * rows nothing matched marks matched.
     */
    int matchCount(OrderedMap.ProbeView view) {
        return buildRowCount > 0 ? keys.count(view) : 0;
    }

    /**
     * The build columns of the probe or unmatched rows of one driver, with symbol tables of the driver's own.
     */
    BuildColumns newBuildColumns() {
        return new BuildColumns();
    }

    SymbolTable newBuildSymbolTable(int columnIndex) {
        return build.newSymbolTable(columnIndex);
    }

    /**
     * A hold of one more reader of the build, through which it attaches to the build of each execution, see
     * {@link SharedOpen}.
     */
    SharedOpen.Hold<SqlExecutionContext> newHold() {
        return opens.newHold();
    }

    /**
     * The next build row of the chain after {@code row}, or -1; without keys every row is on the chain.
     */
    int next(int row) {
        return keys != null ? links.get(row) : row + 1 < buildRowCount ? row + 1 : -1;
    }

    /**
     * Fixes the input the execution builds, the master with {@code isMasterBuilt}, before the first reader of the
     * execution attaches. The scan of an input the execution builds delivers to its lanes, and that of an input it
     * probes to the probe.
     */
    void orient(boolean isMasterBuilt) {
        assert !opens.isOpen() && (!isMasterBuilt || masterInput != null);
        this.isMasterBuilt = isMasterBuilt;
        build = isMasterBuilt ? master : slave;
        built = isMasterBuilt ? masterInput : slaveInput;
        if (masterInput != null && masterInput.segment != null) {
            masterInput.segment.deliverLocally(isMasterBuilt ? masterInput.sink : null);
        }
        if (slaveInput.segment != null) {
            slaveInput.segment.deliverLocally(isMasterBuilt ? null : slaveInput.sink);
        }
        isProbePreserved = isMasterBuilt ? isSlavePreserved : isMasterPreserved;
        isBuildPreserved = isMasterBuilt ? isMasterPreserved : isSlavePreserved;
    }

    /**
     * Where the probing input's columns sit in the join's output, and the probe reads them in its input.
     */
    int probeOffset() {
        return isMasterBuilt ? masterColumnCount : 0;
    }

    /**
     * Adds the bytes the rows of the build hold to {@code sink}, see {@link BuildInput#getRowStoreBytes()}: those of the
     * input the execution builds, as the other holds none.
     */
    void readEvidence(ExchangeEvidence sink) {
        sink.addRowStore(slaveInput.getRowStoreBytes() + (masterInput != null ? masterInput.getRowStoreBytes() : 0));
        if (built != null && built.retained != null) {
            built.readPinEvidence(sink);
        }
    }

    /**
     * Inserts on the caller one partition of the build that the runtime runs on no fiber for now; false when none is.
     */
    boolean runStalledInsert() {
        return keys != null ? keys.runStalledInsert() : keySet != null && keySet.runStalledInsert();
    }

    /**
     * Stops collecting and inserting a build the execution no longer reads. Its release waits for its input's drivers
     * and its partition tasks.
     */
    void stopBuild() {
        build.stop();
        if (keys != null) {
            keys.stop();
        }
        if (keySet != null) {
            keySet.stop();
        }
    }

    /**
     * Adopts every lane's rows into the merged rows in build order, which have room for {@code capacity} rows. A lane's
     * runs follow each other in it, in ascending morsel ordinal. The merge holds the locators of every row twice, the
     * lanes' and the merged ones, and each set takes exactly its rows, so its peak follows the row count and not how
     * the morsels spread over the lanes.
     */
    private void mergeLanes(int capacity) {
        final BatchPageRows mergedRows = built.mergedRows;
        assert mergedRows != null && built.mergedCopy != null && executionContext != null;
        mergedRows.open(executionContext, false);
        for (int i = 0, n = built.openedLanes; i < n; i++) {
            final Lane lane = built.lanes.getQuick(i);
            lane.rows.setCapacity(lane.rows.size());
            lane.copyPage = mergedRows.adoptPages(lane.rows, lane.copy);
            lane.adopted = 0;
        }
        mergedRows.setCapacity(capacity);
        for (int ordinal = 0, n = runRows.size(); ordinal < n; ordinal++) {
            final int count = runRows.getQuick(ordinal);
            if (count > 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                final Lane lane = built.lanes.getQuick(runLanes.getQuick(ordinal));
                mergedRows.adoptRows(lane.rows, lane.adopted, lane.adopted + count, lane.copyPage);
                lane.adopted += count;
            }
        }
        // the merged rows hold the locators now; the lanes' copies keep the values
        for (int i = 0, n = built.openedLanes; i < n; i++) {
            built.lanes.getQuick(i).rows.release();
        }
        payload = mergedRows;
        payloadCopy = built.mergedCopy;
    }

    /**
     * Opens the build for the execution of {@code context}, for its first reader; a build without a step opens its
     * slave, which fixes the build to the slave.
     */
    private void openBuild(SqlExecutionContext context) throws SqlException {
        if (master == null) {
            BatchOpen.openInPlace(slave, context);
            orient(false);
        }
        circuitBreaker = context.getCircuitBreaker();
        final MemoryTracker tracker = context.getMemoryTracker();
        executionContext = context;
        // A small scan can run fewer drivers than its reusable plan constructed.
        final int lanes = built.segment != null ? built.segment.getTaskCount() : 1;
        if (keys != null || keySet != null) {
            final long rows = built.segment != null ? built.segment.scanReportedSize() : build.reportedSize();
            if (keys != null) {
                keys.open(context, rows, canReadAhead && masterLongKey >= 0 && slaveLongKey >= 0);
            } else {
                keySet.open(context, rows, lanes);
            }
        }
        final boolean canReference = build.retainsNativePages();
        if (built.retained != null) {
            built.retained.open(context);
        }
        for (int i = 0; i < lanes; i++) {
            built.openedLanes = i + 1;
            final Lane lane = built.lanes.getQuick(i);
            lane.open(context, canReference, built.retained);
            if (lane.keyRows != null) {
                built.collectors.add(lane.keyRows);
            }
            if (lane.keySetRows != null) {
                built.keySetLanes.add(lane.keySetRows);
            }
        }
        // a single lane collects every row the build reports, where lanes that share the rows take shares no lane can
        // tell
        if (built.lanes.size() == 1 && !isCounting()) {
            built.lanes.getQuick(0).expectRows(build.reportedSize());
        }
        links.setMemoryTracker(tracker);
        flags.open(tracker, circuitBreaker);
        buildRowCount = 0;
        hasRows = false;
        isCollected = false;
        isBuilt = false;
    }

    private @Nullable Throwable releaseBuild(@Nullable Throwable failure) {
        // the drivers of the build input append to the lanes and the partition tasks read them: both end first
        if (master == null) {
            failure = slave.release(failure);
        }
        if (keys != null) {
            failure = keys.release(failure);
        }
        if (keySet != null) {
            // the lanes need no set, so the lanes of the build input release after it
            failure = keySet.release(failure);
        }
        if (built != null) {
            failure = built.release(failure);
        }
        payload = null;
        payloadCopy = null;
        executionContext = null;
        links.close();
        flags.close();
        isBuilt = false;
        isCollected = false;
        buildRowCount = 0;
        circuitBreaker = null;
        return failure;
    }

    /**
     * Numbers the collected rows in build order: by the morsel ordinal of their run, then their place in it. Picks the
     * payload the probes read by build ordinal, the rows of the one lane that has any, or else all lanes' rows adopted
     * in build order. The payload's locators take exactly its rows, whatever the lanes' lists grew to while they
     * collected.
     */
    private void sealRuns() {
        int morselCount = 0;
        for (int i = 0, n = built.openedLanes; i < n; i++) {
            final Lane lane = built.lanes.getQuick(i);
            lane.finishRun();
            if (lane.runs.size() > 0) {
                morselCount = Math.max(morselCount, Numbers.decodeHighInt(lane.runs.getLast()) + 1);
            }
        }
        runRows.setAll(morselCount, 0);
        runLanes.setAll(morselCount, -1);
        runBases.clear();
        Lane filled = null;
        int filledLanes = 0;
        for (int i = 0, n = built.openedLanes; i < n; i++) {
            final Lane lane = built.lanes.getQuick(i);
            final LongList runs = lane.runs;
            for (int r = 0, m = runs.size(); r < m; r++) {
                final int ordinal = Numbers.decodeHighInt(runs.getQuick(r));
                runRows.setQuick(ordinal, Numbers.decodeLowInt(runs.getQuick(r)));
                runLanes.setQuick(ordinal, i);
            }
            if (lane.size > 0) {
                filled = lane;
                filledLanes++;
            }
        }
        int rowCount = 0;
        for (int ordinal = 0, n = runRows.size(); ordinal < n; ordinal++) {
            runBases.add(rowCount);
            // build rows are int32 ordinals
            rowCount = Math.addExact(rowCount, runRows.getQuick(ordinal));
        }
        buildRowCount = rowCount;
        if (isCounting()) {
            return;
        }
        if (filledLanes > 1) {
            mergeLanes(rowCount);
        } else {
            final Lane first = filledLanes == 1 ? filled : built.lanes.getQuick(0);
            payload = first.rows;
            payloadCopy = first.copy;
            payload.setCapacity(rowCount);
        }
    }

    /**
     * The build columns one driver publishes, from the build ordinals of rows, with symbol tables of its own, which no
     * other driver reads, and the fetchers of its own that read the build rows kept by locator back. They open once the
     * build is oriented.
     */
    final class BuildColumns implements QuietCloseable {
        // the rows of the batches the build rows publish into, where the build keeps rows by locator
        private final EmittedBatches batches = new EmittedBatches();
        private final BatchPageRows.@Nullable Fetcher masterFetcher;
        private final BatchPageRows.@Nullable Fetcher slaveFetcher;
        private final ObjList<SymbolTable> symbols = new ObjList<>();

        private BuildColumns() {
            masterFetcher = masterInput != null ? masterInput.newFetcher() : null;
            slaveFetcher = slaveInput.newFetcher();
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(release(null));
            Misc.free(masterFetcher);
            Misc.free(slaveFetcher);
        }

        /**
         * The rows of the next batch of build rows, see {@link #measure}.
         */
        int getBatchRows() {
            return batches.getRows();
        }

        /**
         * The most bytes a batch of build rows took in the open execution, with the memory of the read-back.
         */
        long getPeakBatchBytes() {
            return batches.getPeakBytes();
        }

        SymbolTable getSymbolTable(int columnIndex) {
            return symbols.getQuick(columnIndex);
        }

        /**
         * Records the batch of {@code count} rows whose build columns the last publish wrote, where the build keeps
         * rows by locator: the values the publish gathered into the output and the memory the fetcher holds, which
         * size the batches after it, see {@link EmittedBatches}.
         */
        void measure(int count) {
            final BatchPageRows.Fetcher fetcher = fetcher();
            if (fetcher != null && count > 0) {
                batches.measure(count, fetcher.getPublishedBytes(), fetcher.getHeldBytes());
            }
        }

        void open() {
            final RecordMetadata metadata = built.metadata;
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                symbols.extendAndSet(i, ColumnType.isSymbol(metadata.getColumnType(i)) ? build.newSymbolTable(i) : null);
            }
            final BatchPageRows.Fetcher fetcher = fetcher();
            if (fetcher != null) {
                fetcher.open(executionContext.getMemoryTracker());
            }
            // build values read back take a width the batches cannot tell before they measured them
            batches.open(executionContext.getMemoryTracker(), fetcher != null ? -1 : 0);
        }

        /**
         * Publishes the build columns of the build rows of {@code ordinals} into {@code view}, through its index lists
         * {@code mappingSlot} and the one after it. A read back of build rows kept by locator that waits throws
         * {@link io.questdb.griffin.QueryPendingException} under a task-wait sink, before anything but the view
         * changed, and the caller publishes the same rows again once the wait fires.
         */
        void publish(DirectIntList ordinals, BatchView view, int mappingSlot) {
            assert isBuilt;
            final int offset = buildOffset();
            final int count = (int) ordinals.size();
            final BatchPageRows.Fetcher fetcher = fetcher();
            if (fetcher != null) {
                payload.publishAll(ordinals.getAddress(), count, payloadCopy, view, offset, mappingSlot, fetcher);
            } else {
                final int published = payload.publish(ordinals.getAddress(), count, payloadCopy, view, offset, mappingSlot);
                assert published == count;
            }
            for (int i = 0, n = symbols.size(); i < n; i++) {
                final SymbolTable table = symbols.getQuick(i);
                if (table != null) {
                    view.getColumn(offset + i).setSymbolTable(table);
                }
            }
        }

        /**
         * Publishes as {@link #publish} does, for a caller that cannot publish the same rows again: a read back that
         * waits keeps the caller's stack meanwhile, see {@link io.questdb.mp.continuation.TaskWait#awaitInPlace}.
         */
        void publishWaitingInPlace(DirectIntList ordinals, BatchView view, int mappingSlot) {
            if (fetcher() == null) {
                publish(ordinals, view, mappingSlot);
                return;
            }
            final TaskWait.Sink previous = TaskWait.enter(null);
            try {
                publish(ordinals, view, mappingSlot);
            } finally {
                TaskWait.enter(previous);
            }
        }

        @Nullable Throwable release(@Nullable Throwable failure) {
            failure = Misc.freeObjListIfCloseableBestEffort(failure, symbols);
            symbols.clear();
            if (masterFetcher != null) {
                failure = masterFetcher.release(failure);
            }
            if (slaveFetcher != null) {
                failure = slaveFetcher.release(failure);
            }
            return failure;
        }

        /**
         * The fetcher of the input the execution builds, when it keeps rows by locator, else null.
         */
        private BatchPageRows.@Nullable Fetcher fetcher() {
            return isMasterBuilt ? masterFetcher : slaveFetcher;
        }
    }

    /**
     * An input of the step as a build: its lanes, the owner's single lane or one per driver of the table scan whose
     * drivers feed them, and for the latter the rows of several lanes in build order, which read every column from the
     * lanes' pages and copies and keep an empty copy of their own.
     */
    private final class BuildInput implements QuietCloseable {
        // the key collectors of the lanes, in lane order, which the key table inserts from
        private final ObjList<HashKeyTable.Collector> collectors = new ObjList<>(1);
        // the column that holds a key set's keys as their bytes, or -1
        private final int keyColumn;
        // the key set lanes of the opened lanes, in lane order, which the key set finalizes from
        private final ObjList<KeySetTable.Lane> keySetLanes = new ObjList<>(1);
        // the bytes of the input's fixed-size columns, which a lane copies where it cannot reference its input's pages
        private final long fixedBytes;
        private final ObjList<Lane> lanes = new ObjList<>(1);
        private final RecordMetadata metadata;
        // the rows of the scan the input reads, which the lanes keep by locator past their shares, or null
        private final @Nullable RetainedRows retained;
        // the driver segment of the table scan whose drivers feed the lanes, or null
        private final @Nullable DriverSegment segment;
        // the local sink of the lanes, to which the drivers of the scan deliver when the execution builds the input
        private final LocalSinks.Sink sink = (driver, ordinal, batch) -> lanes.getQuick(driver).append(ordinal, batch);
        // Includes a lane whose open started and may require cleanup.
        private int openedLanes;
        private @Nullable BatchView mergedCopy;
        private @Nullable BatchPageRows mergedRows;

        /**
         * The input of {@code input}'s rows, of {@code metadata}, keyed by {@code sink}; with {@code segment}, the
         * driver segment of the scan whose drivers feed the build directly, a lane per driver, keyed by sinks of
         * {@code sinks}.
         */
        private BuildInput(RecordMetadata metadata, @Nullable RecordSink sink, int keyColumn, BatchPipeline input, @Nullable DriverSegment segment,
                           @Nullable RecordSinkTemplate sinks) throws SqlException {
            this.metadata = metadata;
            this.keyColumn = keyColumn;
            this.segment = segment;
            long bytes = 0;
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                final int type = metadata.getColumnType(i);
                bytes += ColumnType.isVarSize(type) ? 0 : Math.max(0, ColumnType.sizeOf(type));
            }
            fixedBytes = bytes;
            // the scan owns its rows
            retained = retainBuildRows(input, metadata);
            try {
                addLane(sink);
                if (segment != null) {
                    for (int i = 1, n = segment.getDriverCount(); i < n; i++) {
                        addLane(sinks.newInstance());
                    }
                    mergedRows = new BatchPageRows(metadata);
                    mergedCopy = new BatchView(metadata.getColumnCount(), 1);
                }
            } catch (Throwable th) {
                Misc.free(this, th);
                throw th;
            }
        }

        @Override
        public void close() {
            Throwable failure = Misc.freeObjListBestEffort(null, lanes);
            failure = Misc.freeBestEffort(failure, mergedRows);
            Misc.free(mergedCopy);
            CairoException.rethrowCleanupFailure(failure);
        }

        private void addLane(@Nullable RecordSink sink) throws SqlException {
            final Lane lane = new Lane(metadata, sink, keyColumn);
            lanes.add(lane);
        }

        /**
         * The bytes the copies and the locators of the rows of the lanes hold, and the locators of the rows merged from
         * them.
         */
        private long getRowStoreBytes() {
            long bytes = mergedRows != null ? mergedRows.getLocatorBytes() : 0;
            for (int i = 0, n = lanes.size(); i < n; i++) {
                final Lane lane = lanes.getQuick(i);
                bytes += lane.copy.getOwnedSize() + lane.rows.getLocatorBytes();
            }
            return bytes;
        }

        /**
         * A fetcher of the rows the lanes keep by locator for one more publishing thread, or null when they keep none.
         */
        private BatchPageRows.@Nullable Fetcher newFetcher() {
            return retained != null ? new BatchPageRows.Fetcher(retained.newFetch(), metadata.getColumnCount()) : null;
        }

        /**
         * Adds to {@code sink} the most storage each lane held in place within its share and the rows that moved to their
         * locators past it, and what the probes read back.
         */
        private void readPinEvidence(ExchangeEvidence sink) {
            assert retained != null;
            for (int i = 0; i < openedLanes; i++) {
                final BatchPageRows rows = lanes.getQuick(i).rows;
                sink.addRowStoreShare(rows.getPeakPinnedCapacity(), rows.getDemotedRows());
            }
            retained.readEvidence(sink);
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            for (int i = 0; i < openedLanes; i++) {
                failure = lanes.getQuick(i).release(failure);
            }
            openedLanes = 0;
            collectors.clear();
            keySetLanes.clear();
            if (mergedRows != null) {
                mergedRows.release();
            }
            if (retained != null) {
                failure = retained.release(failure);
            }
            return failure;
        }
    }

    /**
     * The rows one driver of the build input collected, or the owner of the build when the input reaches it as
     * batches: their payload, their keys by bucket, and the runs of the morsels they came from, which follow each other
     * in ascending morsel ordinal. One thread at a time appends to a lane.
     */
    private final class Lane implements QuietCloseable {
        private final BatchCopier copier;
        private final BatchView copy;
        // a copy of a row holds all its columns, of fixed-size values, which reference no storage
        private final boolean isCopiedWhole;
        private final HashKeyTable.@Nullable Collector keyRows;
        private final KeySetTable.@Nullable Lane keySetRows;
        private final BatchRecord record = new BatchRecord();
        private final BatchPageRows rows;
        // each run's row count and morsel ordinal
        private final LongList runs = new LongList();
        private final @Nullable RecordSink sink;
        private int adopted;
        private int copyPage;
        private int runOrdinal;
        private int runRowCount;
        private int size;
        // the rows the build reports, which the lane's first batch makes room for; 0 once it did, or when it cannot tell
        private int unreservedRows;

        private Lane(RecordMetadata metadata, @Nullable RecordSink sink, int keyColumn) throws SqlException {
            this.sink = sink;
            copier = BatchCopier.forExecution(metadata);
            copy = new BatchView(metadata.getColumnCount());
            isCopiedWhole = copier.isFixedSize();
            rows = new BatchPageRows(metadata);
            keyRows = keys != null ? keys.newCollector() : null;
            keySetRows = keySet != null ? keySet.newLane(sink, keyColumn) : null;
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            failure = Misc.freeBestEffort(failure, rows);
            failure = Misc.freeBestEffort(failure, keyRows);
            failure = Misc.freeBestEffort(failure, keySetRows);
            Misc.free(copy);
            Misc.free(record);
            CairoException.rethrowCleanupFailure(failure);
        }

        /**
         * Appends the rows of a batch of morsel {@code ordinal}, which is the lane's current one or a later one.
         */
        private void append(int ordinal, BatchView batch) {
            if (ordinal != runOrdinal) {
                assert ordinal > runOrdinal;
                finishRun();
                runOrdinal = ordinal;
            }
            final int count = batch.getRowCount();
            size = Math.addExact(size, count);
            if (count > 0 && !hasRows) {
                hasRows = true;
                if (rowsListener != null) {
                    rowsListener.run();
                }
            }
            if (!isCounting()) {
                if (unreservedRows > 0) {
                    reserveRows();
                }
                rows.append(batch, 0, count, copier, copy);
            }
            if (keyRows != null) {
                keyRows.collect(batch, record, sink, ordinal, runRowCount);
            } else if (keySetRows != null) {
                keySetRows.collect(batch, ordinal, runRowCount);
            }
            runRowCount += count;
        }

        /**
         * Tells the lane the {@code rowCount} rows it collects, -1 when the build cannot tell them, which its first batch
         * makes room for, see {@link #reserveRows()}.
         */
        private void expectRows(long rowCount) {
            // the build fails past the rows an ordinal can number
            unreservedRows = rowCount > 0 ? (int) Math.min(rowCount, Integer.MAX_VALUE) : 0;
        }

        private void finishRun() {
            if (runRowCount > 0) {
                runs.add(Numbers.encodeLowHighInts(runRowCount, runOrdinal));
                runRowCount = 0;
            }
        }

        private void open(SqlExecutionContext context, boolean canReference, @Nullable RetainedRows retained) {
            final MemoryTracker tracker = context.getMemoryTracker();
            copy.open(tracker);
            rows.open(context, canReference, retained, retained != null ? BatchPageRows.Policy.PIN_THEN_LOCATE : BatchPageRows.Policy.PIN, copier, copy);
            if (keyRows != null) {
                keyRows.open(tracker);
            }
            if (keySetRows != null) {
                keySetRows.open(tracker);
            }
            runs.clear();
            runOrdinal = -1;
            runRowCount = 0;
            size = 0;
            unreservedRows = 0;
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            rows.release();
            copy.release();
            if (keyRows != null) {
                failure = keyRows.release(failure);
            }
            if (keySetRows != null) {
                failure = keySetRows.release(failure);
            }
            return failure;
        }

        /**
         * Makes room for the locators of the rows the lane collects at once, and for their copies where they keep every
         * column there, after the NULL row of the copy: a build whose input the execution never reads, under a LIMIT that
         * keeps no row, takes none.
         */
        private void reserveRows() {
            rows.setCapacity(unreservedRows);
            if (isCopiedWhole) {
                copier.reserve(copy, copy.getRowCount() + unreservedRows);
            }
            unreservedRows = 0;
        }
    }

    /**
     * The reader of the build rows no probe row matched of one driver of the parallel scan for them, which holds the
     * build while it is open.
     */
    private final class UnmatchedReader implements MatchedRows.Reader {
        private final BuildColumns columns = new BuildColumns();
        private final SharedOpen.Hold<SqlExecutionContext> hold = opens.newHold();

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(release(null));
            Misc.free(columns);
        }

        @Override
        public int getColumnCount() {
            return getBuildColumnCount();
        }

        @Override
        public int getColumnOffset() {
            return buildOffset();
        }

        @Override
        public SymbolTable getSymbolTable(int column) {
            return columns.getSymbolTable(column);
        }

        @Override
        public SymbolTable newSymbolTable(int column) {
            return newBuildSymbolTable(column);
        }

        @Override
        public void open(SqlExecutionContext executionContext) throws SqlException {
            hold.attach(executionContext);
            try {
                columns.open();
            } catch (Throwable th) {
                release(th);
                throw th;
            }
        }

        @Override
        public void publish(BatchMapping rows, BatchView output) {
            if (rows.size() > 0) {
                // the scan for the rows nothing matched selects its rows before it publishes them
                columns.publishWaitingInPlace(rows, output, 1);
                columns.measure((int) rows.size());
            }
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            failure = columns.release(failure);
            return hold.detach(failure);
        }

        @Override
        public long selectUnmatched(long row, long hi, BatchMapping rows) {
            return flags.selectUnmatched(row, hi, rows, columns.getBatchRows());
        }
    }
}
