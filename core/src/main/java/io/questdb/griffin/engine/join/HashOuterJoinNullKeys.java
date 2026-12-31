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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.RecordIdSink;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.NullKeyMatch;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The NULL extension of a filtered hash outer join by its ON residual, see
 * {@link JoinNullExtension#BY_ON_RESIDUAL}: the join NULL-extends a master row whose keys are all NULL when no
 * slave row passes the ON residual with it, and a slave row whose keys are all NULL when no master row does; a join
 * that NULL-extends {@link JoinNullExtension#BY_KEYS} does neither. The NULL key check of a LEFT or FULL join,
 * see {@link JoinInput#getNullKeyCheck}, tells a master row whose keys are all NULL, and the NULL key match of the
 * join, see {@link NullKeyMatch}, tells which row of a pair decides whether the pair passes the ON residual. The
 * {@link SlaveChains} of the join walk the chains of slave rows its join key map refers to.
 * <p>
 * The join reads its master once, unless it defers matching the rows of its NULL key chain (below): a master row
 * passes the ON residual at most once with each slave row, the rows on its own key chain as the join pairs them and
 * the others here, so that a pair the ON residual once failed cannot pass it later, as a residual that reads a clock or
 * draws a random value may.
 * <p>
 * A RIGHT or FULL join that hashes its master, see {@link #setMasterHashed}, probes it with the slave rows, which take
 * the place of the master rows above: the NULL key check of the slave, see {@link JoinInput#getSlaveNullKeyCheck},
 * tells a probed row whose keys are all NULL, and the NULL key matches of the two inputs trade places.
 * <p>
 * A join that reads the key table of a later INNER join, see {@link JoinKeyTableRead}, skips the key chains whose rows
 * the INNER join drops, see {@link #isChainSkipped}, and NULL-extends no row whose key the table does not hold: it looks
 * each row it might NULL-extend up in the table, paired with the NULL record of the other input, before it seeks a row
 * that passes the ON residual with it, or once for every such row when they all have the key of a NULL record.
 * <p>
 * The NULL key gate of the join, see {@link JoinInput#getNullKeyGate}, yields the rows of the input of a later INNER
 * join that hold the values of a NULL record in their keys on the key columns of this join. When it yields none, the
 * later join drops every row this join NULL-extends, so this join NULL-extends none and seeks none. The join opens
 * the cursor of the gate when it opens its own, so that the gate reads the rows the later join reads, and asks it for
 * a row once per execution, when it first meets a row it might NULL-extend.
 * <p>
 * A RIGHT or FULL join may defer matching the rows of the NULL key chain to the probed rows until the probe ends, see
 * {@link #isMatchDeferred}: the rows of the chain then come out as soon as a pass over the probed rows finds that none
 * matches them, so that a consumer that stops early stops the join before it matches the rest. Each pass reads the
 * probed rows again, so the ON residual of such a join gives a pair the same answer every time, see
 * {@link io.questdb.griffin.plan.logical.PlanToFactoryRules#isNullKeyMatchDeferrable}; a pass skips the probed rows
 * on the NULL key chain, whose pairs with the rows of the chain the probe evaluated, when telling them apart costs
 * less than evaluating them, see {@link #runDeferredPass}.
 */
final class HashOuterJoinNullKeys {
    static final long NO_CHAIN = -1;
    // marks a row of the deferred batch a probed row matched, see matchDeferredRows()
    private static final long MATCHED_ROW_ID = -1;
    private static final long UNMATCHED_ROWS_CAPACITY = 64;
    private final SlaveChains chains;
    // the most rows of the NULL key chain one pass over the probed rows matches, see nextBatchRows(); 0 for none
    private final long deferredBatchRows;
    private final Function filter;
    // the join looks each row it might NULL-extend up in the table of keyTableRead, see isNullExtensionDropped()
    private final boolean isNullExtensionRead;
    // each row the join NULL-extends has the key of a NULL record in the table of keyTableRead, see hasGateRow()
    private final boolean isNullKeyRead;
    private final Map joinKeyMap;
    private final @Nullable JoinKeyTableRead keyTableRead;
    // the NULL records of the inputs, which nullExtendedRecord pairs with a row the join might NULL-extend to look it up
    // in the table of keyTableRead; null without a table
    private final @Nullable Record masterNullRecord;
    private final RecordSink masterSink;
    private final @Nullable JoinRecord nullExtendedRecord;
    private final JoinNullExtension nullExtension;
    private final @Nullable Function nullKeyCheck;
    private final @Nullable RecordCursorFactory nullKeyGate;
    private final @Nullable NullKeyMatch nullKeyMatch;
    private final @Nullable Function slaveNullKeyCheck;
    private final @Nullable Record slaveNullRecord;
    // the row ids of the slave rows on the NULL key chain no master row matched yet, see matchNullKeyRows()
    private final DirectLongList unmatchedRowIds = new DirectLongList(UNMATCHED_ROWS_CAPACITY, MemoryTag.NATIVE_DEFAULT, true);
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the ON evaluations the passes over the probed rows paid for since the probe started, the rows of their batch
    // for each probed row they read, those they skip included, see nextBatchRows()
    private long deferredEvaluations;
    // the rows of the batch loadDeferredRows() loaded that matchDeferredRows() left unmatched
    private long deferredRowCount;
    // the next of them hasNextDeferred() moves to
    private long deferredRowIndex;
    // the rows of the NULL key chain the batches loaded since the probe started
    private long deferredRows;
    private @Nullable RecordCursor gateCursor;
    private boolean hasGateRow;
    private boolean hasMasterRow;
    private boolean hasNullKeyChain;
    private boolean hasNullKeyRowsToMatch;
    private boolean hasPassingSlaveRow;
    // whether matchDeferredRows() marked a row of the batch matched that dropMatchedRows() did not drop yet
    private boolean isBatchMarked;
    private boolean isDeferredChainStarted;
    // whether the batch loadDeferredRows() loaded waits for the pass over the probed rows that resolves its rows
    private boolean isDeferredPassPending;
    private boolean isGateSought;
    private boolean isKeyTableRead;
    private boolean isMasterHashed;
    private boolean isMatchRecorded;
    private boolean isPassingSlaveRowSought;
    private boolean isPerHashedRow;
    private boolean isPerProbedRow;
    private boolean isUnmatchedNullKeyChainRead;
    // the size of the map of matched rows when unmatchedRowIds last held every other row of the chain, or -1
    private long matchedRows;
    private long nullKeyChainHead;
    // the rows on the NULL key chain the probe read since it started, see runDeferredPass()
    private long nullKeyProbedRows;
    // the rows the probe read since it started
    private long probedRows;
    // the sink that writes the keys of a probed row as the probe looks them up in the join key map, see
    // setMasterHashed()
    private RecordSink probedSink;

    HashOuterJoinNullKeys(
            SlaveChains chains,
            Function filter,
            Map joinKeyMap,
            RecordSink masterSink,
            JoinNullExtension nullExtension,
            @Nullable Function nullKeyCheck,
            @Nullable Function slaveNullKeyCheck,
            @Nullable NullKeyMatch nullKeyMatch,
            @Nullable RecordCursorFactory nullKeyGate,
            @Nullable JoinKeyTableRead keyTableRead,
            RecordMetadata masterMetadata,
            RecordMetadata slaveMetadata,
            long deferredBatchRows
    ) {
        assert keyTableRead == null || nullExtension == JoinNullExtension.BY_ON_RESIDUAL : "key table read by a join its keys NULL-extend";
        assert nullKeyGate == null || nullExtension == JoinNullExtension.BY_ON_RESIDUAL : "NULL key gate of a join its keys NULL-extend";
        assert deferredBatchRows == 0 || nullKeyMatch == NullKeyMatch.PER_PAIR : "deferred NULL key match of an ON residual that reads one input";
        // A join reads a key table of a later INNER join, and defers only as the last of two inputs.
        assert deferredBatchRows == 0 || keyTableRead == null : "deferred NULL key match of a join that reads a key table";
        this.chains = chains;
        this.deferredBatchRows = deferredBatchRows;
        this.filter = filter;
        this.joinKeyMap = joinKeyMap;
        this.masterSink = masterSink;
        this.nullExtension = nullExtension;
        this.nullKeyCheck = nullKeyCheck;
        this.slaveNullKeyCheck = slaveNullKeyCheck;
        this.nullKeyMatch = nullKeyMatch;
        this.nullKeyGate = nullKeyGate;
        this.keyTableRead = keyTableRead;
        isNullKeyRead = keyTableRead != null && keyTableRead.isPerMasterRow() && keyTableRead.isPerSlaveRow();
        isNullExtensionRead = keyTableRead != null && !isNullKeyRead;
        assert !isNullKeyRead || nullKeyGate == null : "NULL key gate of a join that reads the answer off a key table";
        if (keyTableRead != null) {
            masterNullRecord = NullRecordFactory.getInstance(masterMetadata);
            slaveNullRecord = NullRecordFactory.getInstance(slaveMetadata);
            nullExtendedRecord = new JoinRecord(masterMetadata.getColumnCount());
        } else {
            masterNullRecord = null;
            slaveNullRecord = null;
            nullExtendedRecord = null;
        }
        setMasterHashed(false, masterSink);
    }

    /**
     * Adds to the plan of a join that defers matching the rows of its NULL key chain, see {@link #isMatchDeferred},
     * the most rows of a batch, {@code deferredBatchRows}.
     */
    static void toPlan(PlanSink sink, long deferredBatchRows) {
        if (deferredBatchRows > 0) {
            sink.attr("nullKeyMatchBatch").val(deferredBatchRows);
        }
    }

    private static void addMatch(Record slaveRecord, Map matchIdsMap) {
        final MapKey keys = matchIdsMap.withKey();
        keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
        keys.createValue();
    }

    /**
     * Adds to the list of unmatched rows the row ids of the next rows of the chain {@link SlaveChains#toChain} started
     * that the join may NULL-extend, see {@link #isUnmatched}, until the list holds {@code maxRows} rows or the chain
     * ends. The rows an exception interrupts it after stay in the list, and the chain resumes past them.
     */
    private void addUnmatchedRows(Record slaveRecord, Map matchIdsMap, long maxRows) {
        while (unmatchedRowIds.size() < maxRows && chains.nextChainRow()) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            if (isUnmatched(slaveRecord, matchIdsMap)) {
                unmatchedRowIds.add(slaveRecord.getRowId());
            }
        }
    }

    /**
     * Drops from the batch {@link #loadDeferredRows} loaded the rows {@link #matchDeferredRows} marked matched, if any.
     */
    private void dropMatchedRows() {
        if (!isBatchMarked) {
            return;
        }
        long unmatched = 0;
        for (long i = 0; i < deferredRowCount; i++) {
            final long rowId = unmatchedRowIds.get(i);
            if (rowId != MATCHED_ROW_ID) {
                unmatchedRowIds.set(unmatched++, rowId);
            }
        }
        unmatchedRowIds.setPos(unmatched);
        deferredRowCount = unmatched;
        isBatchMarked = false;
    }

    /**
     * Looks up the chain of the slave rows whose keys are all NULL, the key of {@code masterNullRecord}, which a
     * master row matches by the ON residual alone, see {@link #matchNullKeyRows}.
     */
    void findNullKeyChain(Record masterNullRecord) {
        hasNullKeyChain = false;
        hasNullKeyRowsToMatch = false;
        isUnmatchedNullKeyChainRead = false;
        matchedRows = -1;
        if (nullExtension == JoinNullExtension.BY_ON_RESIDUAL) {
            final MapKey key = joinKeyMap.withKey();
            key.put(masterNullRecord, masterSink);
            final MapValue value = key.findValue();
            if (value != null && hasGateRow()) {
                hasNullKeyChain = true;
                nullKeyChainHead = chains.chainHead(value);
                hasNullKeyRowsToMatch = !isPerHashedRow && deferredBatchRows == 0;
                if (isMatchDeferred()) {
                    // the largest batch, so that the join allocates nothing once it emits rows
                    unmatchedRowIds.reopen();
                    unmatchedRowIds.ensureCapacity(deferredBatchRows);
                }
            }
        }
    }

    /**
     * Whether a later INNER join may join a row this join NULL-extends: the cursor of the NULL key gate, see
     * {@link JoinInput#getNullKeyGate}, has a row in this execution, or the key table the join reads holds the one key
     * of those rows; true for a join with neither. The join asks once per execution and stops at the first row of the
     * gate.
     */
    private boolean hasGateRow() {
        if (gateCursor == null && !isNullKeyRead) {
            return true;
        }
        if (!isGateSought) {
            circuitBreaker.statefulThrowExceptionIfTripped();
            hasGateRow = gateCursor != null ? gateCursor.hasNext() : !isNullExtensionDropped(masterNullRecord, slaveNullRecord);
            isGateSought = true;
        }
        return hasGateRow;
    }

    /**
     * Whether the later INNER join whose key table the join reads drops the row that pairs the hashed row
     * {@code hashedRecord} with the NULL record of the probed input, which the join might NULL-extend; false when the join
     * looks no such row up, see {@link #isNullExtensionRead}.
     */
    private boolean isHashedNullExtensionDropped(Record hashedRecord) {
        return isNullExtensionRead && (isMasterHashed
                ? isNullExtensionDropped(hashedRecord, slaveNullRecord)
                : isNullExtensionDropped(masterNullRecord, hashedRecord));
    }

    /**
     * Whether the table of the later INNER join the join reads, see {@link JoinKeyTableRead}, lacks the key of the row
     * that pairs the master record {@code master} with the slave record {@code slave}, so that the INNER join drops it.
     */
    private boolean isNullExtensionDropped(Record master, Record slave) {
        nullExtendedRecord.of(master, slave);
        return !keyTableRead.table().hasKeyOf(nullExtendedRecord);
    }

    /**
     * Whether the later INNER join whose key table the join reads drops the row that pairs the probed row
     * {@code probedRecord} with the NULL record of the hashed input, which the join might NULL-extend; false when the join
     * looks no such row up, see {@link #isNullExtensionRead}.
     */
    private boolean isProbedNullExtensionDropped(Record probedRecord) {
        return isNullExtensionRead && (isMasterHashed
                ? isNullExtensionDropped(masterNullRecord, probedRecord)
                : isNullExtensionDropped(probedRecord, slaveNullRecord));
    }

    /**
     * Loads the next batch of rows of the NULL key chain the join defers matching, see {@link #hasNextDeferred}: at
     * most {@link #nextBatchRows} rows the chain holds past the previous batch, which {@code matchIdsMap} does not
     * record as matched, see {@link #recordMatch}; false when the chain holds no such row. A batch an exception
     * interrupts keeps the rows it loaded.
     */
    private boolean loadDeferredRows(Record slaveRecord, Map matchIdsMap) {
        if (!hasNullKeyChain) {
            return false;
        }
        if (!isDeferredChainStarted) {
            chains.toChain(nullKeyChainHead);
            isDeferredChainStarted = true;
        }
        addUnmatchedRows(slaveRecord, matchIdsMap, nextBatchRows());
        deferredRowCount = unmatchedRowIds.size();
        deferredRows += deferredRowCount;
        return deferredRowCount > 0;
    }

    /**
     * Collects the row ids of the slave rows on the NULL key chain that {@code matchIdsMap} does not record as matched
     * and that a later INNER join keeps NULL-extended, see {@link #isHashedNullExtensionDropped}.
     */
    private void loadUnmatchedRows(Record slaveRecord, Map matchIdsMap) {
        unmatchedRowIds.reopen();
        unmatchedRowIds.clear();
        chains.toChain(nullKeyChainHead);
        addUnmatchedRows(slaveRecord, matchIdsMap, Long.MAX_VALUE);
    }

    /**
     * Whether the join may NULL-extend the slave row {@code slaveRecord} reads: {@code matchIdsMap} does not record it
     * as matched, see {@link #recordMatch}, and a later INNER join keeps it NULL-extended, see
     * {@link #isHashedNullExtensionDropped}.
     */
    private boolean isUnmatched(Record slaveRecord, Map matchIdsMap) {
        final MapKey keys = matchIdsMap.withKey();
        keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
        return keys.findValue() == null && !isHashedNullExtensionDropped(slaveRecord);
    }

    /**
     * Whether the probed row {@code probedRecord} is on the NULL key chain, see {@link #findNullKeyChain}: its keys
     * find that chain in the join key map, as the probe looked them up, after the NULL key check of the probed rows,
     * see {@link #isMasterRowDropped}, passes them where the join has one. The check alone does not suffice: it passes
     * any NaN in a DOUBLE or FLOAT key, and the map tells the NaN of a NULL record from the others by their bits.
     */
    private boolean isProbedOnNullKeyChain(Record probedRecord) {
        final Function nullKeyCheck = isMasterHashed ? slaveNullKeyCheck : this.nullKeyCheck;
        if (nullKeyCheck != null && !nullKeyCheck.getBool(probedRecord)) {
            return false;
        }
        final MapKey key = joinKeyMap.withKey();
        key.put(probedRecord, probedSink);
        final MapValue value = key.findValue();
        return value != null && chains.chainHead(value) == nullKeyChainHead;
    }

    /**
     * Marks matched the rows of the batch {@link #loadDeferredRows} loaded that pass the ON residual with the current
     * probed row on {@code joined}, which pairs the probed row with the slave record, and then drops them, see
     * {@link #dropMatchedRows}; returns whether a row of the batch is left. The batches read each row of the chain
     * once, so it records no match, and the join allocates nothing as it matches them. An exception leaves the rows
     * it marked to the next pass, which drops them before it starts, so that each row of the batch it left unmatched
     * waits there once.
     */
    private boolean matchDeferredRows(Record joined) {
        // the caller checks the circuit breaker once per probed row, a batch of at most 4_096 evaluations
        for (long i = 0; i < deferredRowCount; i++) {
            final long rowId = unmatchedRowIds.get(i);
            if (rowId != MATCHED_ROW_ID) {
                chains.toRow(rowId);
                if (filter.getBool(joined)) {
                    unmatchedRowIds.set(i, MATCHED_ROW_ID);
                    isBatchMarked = true;
                }
            }
        }
        dropMatchedRows();
        return deferredRowCount > 0;
    }

    /**
     * The most rows of the next batch of the NULL key chain, see {@link #loadDeferredRows}: one more than the
     * evaluations of the earlier passes pay for at one evaluation per probed row each, so that a pass costs at most
     * the evaluations of the passes before it and one per probed row, and the batches double while no probed row
     * matches their rows. Without probed rows a pass costs no evaluation, and the batches double with the rows they
     * load. Never more than the batch rows of the join, see {@link JoinInput#getDeferredNullKeyBatchRows}.
     */
    private long nextBatchRows() {
        final long rows = probedRows > 0 ? deferredEvaluations / probedRows : deferredRows;
        return Math.min(deferredBatchRows, rows + 1);
    }

    /**
     * Whether the join skips the key chain {@code probed} refers to: a later INNER join drops every pair of the probed
     * row with a row of the chain, whose keys in its table equal that of the first pair, see {@link JoinKeyTableRead},
     * set on {@code joined}. A chain of one row costs its ON evaluation no more than the lookup. The join reads the NULL
     * key chain whose rows it may NULL-extend, as the rows it skips there would count as unmatched. A probed row that
     * skips its chain and that the join then NULL-extends has the key of the skipped pairs, so the INNER join drops it.
     */
    boolean isChainSkipped(Record joined, MapValue probed) {
        if (!isKeyTableRead || !chains.hasSeveralRows(probed)) {
            return false;
        }
        final long chainHead = chains.chainHead(probed);
        if (hasNullKeyChain && chainHead == nullKeyChainHead) {
            return false;
        }
        chains.toChain(chainHead);
        chains.nextChainRow();
        return !keyTableRead.table().hasKeyOf(joined);
    }

    /**
     * Moves the slave record to the next row of the NULL key chain no probed row passes the ON residual with, once the
     * probe ended, for a join that defers matching them, see {@link #isMatchDeferred}; false past the last row of the
     * chain. For each batch of the chain's rows, see {@link #loadDeferredRows}, it reads {@code probedCursor} again
     * from the first row, on {@code joined}, which pairs the probed record with {@code slaveRecord}, until each row of
     * the batch passes with a probed row or the probed rows end, see {@link #matchDeferredRows}, and then moves to the
     * rows of the batch left. The batches grow with the evaluations of the passes before them, see
     * {@link #nextBatchRows}, so that the first rows cost at most about twice the evaluations matching the rows one at
     * a time would, and all of them the evaluations matching them as the join probes would.
     */
    boolean hasNextDeferred(RecordCursor probedCursor, Record joined, Record slaveRecord, Map matchIdsMap) {
        while (true) {
            // a pass an exception interrupted starts again, as the rows it left are not resolved
            if (isDeferredPassPending) {
                runDeferredPass(probedCursor, joined);
                isDeferredPassPending = false;
            }
            if (deferredRowIndex < deferredRowCount) {
                // moves to the row before it counts it, so that an exception leaves the row to the next call
                chains.toRow(unmatchedRowIds.get(deferredRowIndex));
                if (++deferredRowIndex == deferredRowCount) {
                    unmatchedRowIds.clear();
                    deferredRowCount = 0;
                    deferredRowIndex = 0;
                }
                return true;
            }
            if (!loadDeferredRows(slaveRecord, matchIdsMap)) {
                return false;
            }
            isDeferredPassPending = true;
        }
    }

    /**
     * Reads {@code probedCursor} from the first row and drops from the batch {@link #loadDeferredRows} loaded the rows
     * that pass the ON residual with a probed row on {@code joined}, see {@link #matchDeferredRows}, until no row of
     * the batch is left or the probed rows end. It first drops the rows a pass an exception interrupted marked
     * matched.
     * <p>
     * A probed row on the NULL key chain failed the ON residual with each row of the batch as the probe paired it with
     * the rows of the chain, and the residual of a deferred match fails such a pair again, so the pass skips the row.
     * Telling such a row takes the NULL key check of the probed rows of a FULL join, which costs about what an ON
     * evaluation does, and a look-up of the keys of each row it passes in the join key map, see
     * {@link #isProbedOnNullKeyChain}; a RIGHT join, which NULL-extends no probed row, has no such check and looks
     * every probed row up. So the pass tells them only when the evaluations it saves, one per row of the batch for
     * each probed row on the chain, pay for one check per probed row, and stops once it met as many as the probe read:
     * a few rows on the chain among many probed rows save less than checking every probed row costs, while the batches
     * grow, and with them what each skipped row saves.
     */
    private void runDeferredPass(RecordCursor probedCursor, Record joined) {
        dropMatchedRows();
        // an interrupted pass leaves unmarked the row whose evaluation failed
        assert deferredRowCount > 0 : "deferred pass over an empty batch";
        long nullKeyRowsLeft = nullKeyProbedRows * deferredRowCount >= probedRows ? nullKeyProbedRows : 0;
        probedCursor.toTop();
        final Record probedRecord = probedCursor.getRecord();
        while (probedCursor.hasNext()) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            deferredEvaluations += deferredRowCount;
            if (nullKeyRowsLeft > 0 && isProbedOnNullKeyChain(probedRecord)) {
                nullKeyRowsLeft--;
            } else if (!matchDeferredRows(joined)) {
                break;
            }
        }
    }

    /**
     * Whether the join defers matching the rows of the NULL key chain to the probed rows until the probe ends, see
     * {@link #hasNextDeferred}, instead of matching them as it probes, see {@link #matchNullKeyRows}.
     */
    boolean isMatchDeferred() {
        return deferredBatchRows > 0;
    }

    /**
     * Whether the join drops {@code masterRecord}, which no slave row on its key chain passes the ON residual with,
     * instead of NULL-extending it: a key of the row is not NULL, a later INNER join drops the row NULL-extended, see
     * {@link #isProbedNullExtensionDropped}, or some slave row on another chain passes the ON residual with it on
     * {@code joined}, which pairs the master row with the slave record. {@code probed} is the value
     * of the key map that refers to the row's own chain, null when it has none. Per pair of rows, see
     * {@link NullKeyMatch#PER_PAIR}, a master row whose keys are all NULL costs one evaluation per slave row; an ON
     * residual that reads only the probed input costs one evaluation when the hashed input has a row; one that reads
     * only the hashed input costs them for the first such row of an execution, and every later one reuses its answer.
     */
    boolean isMasterRowDropped(Record masterRecord, Record joined, @Nullable MapValue probed) {
        if (nullExtension != JoinNullExtension.BY_ON_RESIDUAL) {
            return false;
        }
        final Function nullKeyCheck = isMasterHashed ? slaveNullKeyCheck : this.nullKeyCheck;
        assert nullKeyCheck != null : "outer join NULL-extended by its ON residual has no NULL key check of its probed rows";
        if (!nullKeyCheck.getBool(masterRecord) || !hasGateRow() || isProbedNullExtensionDropped(masterRecord)) {
            return true;
        }
        if (isPerProbedRow) {
            return joinKeyMap.size() > 0 && filter.getBool(joined);
        }
        final long probedChainHead = probed != null ? chains.chainHead(probed) : NO_CHAIN;
        if (!isPerHashedRow) {
            return chains.hasPassingSlaveRow(filter, joined, probedChainHead);
        }
        if (!isPassingSlaveRowSought) {
            hasPassingSlaveRow = chains.hasPassingSlaveRow(filter, joined, probedChainHead);
            isPassingSlaveRowSought = true;
        }
        return hasPassingSlaveRow;
    }

    /**
     * Starts the rows of the NULL key chain the join defers matching, with a batch of one row, and the chains whose
     * unmatched rows it NULL-extends, see {@link #nextUnmatchedChain}, again from the first, as the join reads its rows
     * again from the start and probes again.
     */
    void toTop() {
        isBatchMarked = false;
        isDeferredChainStarted = false;
        isDeferredPassPending = false;
        isUnmatchedNullKeyChainRead = false;
        if (isMatchDeferred()) {
            unmatchedRowIds.clear();
        }
        deferredEvaluations = 0;
        deferredRowCount = 0;
        deferredRowIndex = 0;
        deferredRows = 0;
        nullKeyProbedRows = 0;
        probedRows = 0;
    }

    /**
     * Whether the join NULL-extends {@code slaveRecord}, a row of a chain it reads, see
     * {@link #nextUnmatchedChain}, when it emits the slave rows no master row matched: a later INNER join keeps the row
     * NULL-extended, see {@link #isHashedNullExtensionDropped}, and, when the ON residual reads only the probed input,
     * no probed row passed it, see {@link #matchNullKeyRows}; when it reads only the hashed input, the master has no
     * row or the row fails it on {@code joined}, which pairs the NULL master record with the slave record; otherwise
     * {@code matchIdsMap} does not record the row as matched, see {@link #recordMatch}.
     */
    boolean isSlaveRowUnmatched(Record joined, Record slaveRecord, Map matchIdsMap) {
        if (isPerProbedRow) {
            return hasNullKeyRowsToMatch && !isHashedNullExtensionDropped(slaveRecord);
        }
        if (isPerHashedRow) {
            return !isHashedNullExtensionDropped(slaveRecord) && (!hasMasterRow || !filter.getBool(joined));
        }
        return isUnmatched(slaveRecord, matchIdsMap);
    }

    /**
     * The head of the next chain of slave rows whose rows no master row matched the join NULL-extends, see
     * {@link #isSlaveRowUnmatched}, or {@link #NO_CHAIN} past the last. A join that NULL-extends by its ON residual,
     * see {@link JoinNullExtension#BY_ON_RESIDUAL}, NULL-extends only slave rows whose keys are all NULL, so it reads
     * the NULL key chain alone, see {@link #findNullKeyChain}, and leaves {@code keys} unread; any other reads the
     * chain of each key {@code keys}, a cursor of the join key map, yields.
     */
    long nextUnmatchedChain(MapRecordCursor keys) {
        if (nullExtension != JoinNullExtension.BY_ON_RESIDUAL) {
            return keys.hasNext() ? chains.chainHead(keys.getRecord().getValue()) : NO_CHAIN;
        }
        if (!hasNullKeyChain || isUnmatchedNullKeyChainRead) {
            return NO_CHAIN;
        }
        isUnmatchedNullKeyChainRead = true;
        return nullKeyChainHead;
    }

    /**
     * Starts the current master row of a RIGHT or FULL join: {@code probed} is the value of the key map that refers to
     * its own chain, null when it has none. Per pair of rows, see {@link NullKeyMatch#PER_PAIR}, a master row on another
     * chain than the NULL key one, see {@link #findNullKeyChain}, matches each slave row of that chain no master row
     * matched yet that passes the ON residual with it on {@code joined}, which pairs the master row with
     * {@code slaveRecord}, and records it in {@code matchIdsMap}; a master row on the NULL key chain matches its rows as
     * the join pairs them, see {@link #recordMatch}. An ON residual that reads only the probed input matches every row
     * of the chain once a probed row passes it, and {@link #isSlaveRowUnmatched} evaluates one that reads only the
     * hashed input on each row of the chain instead. Counts the probed rows, which size the batches of a deferred
     * match, see {@link #nextBatchRows}, and those on the NULL key chain, which its passes skip, see
     * {@link #runDeferredPass}.
     */
    void matchNullKeyRows(Record joined, Record slaveRecord, Map matchIdsMap, @Nullable MapValue probed) {
        hasMasterRow = true;
        probedRows++;
        final boolean isOnNullKeyChain = hasNullKeyChain && probed != null && chains.chainHead(probed) == nullKeyChainHead;
        if (isOnNullKeyChain) {
            nullKeyProbedRows++;
        }
        isMatchRecorded = nullExtension != JoinNullExtension.BY_ON_RESIDUAL || isOnNullKeyChain && !isPerProbedRow && !isPerHashedRow;
        if (!hasNullKeyRowsToMatch) {
            return;
        }
        if (isPerProbedRow) {
            hasNullKeyRowsToMatch = !filter.getBool(joined);
            return;
        }
        if (isOnNullKeyChain) {
            return;
        }
        if (matchedRows != matchIdsMap.size()) {
            loadUnmatchedRows(slaveRecord, matchIdsMap);
        }
        // The list holds the unmatched rows again only once the loop ends.
        matchedRows = -1;
        long unmatched = 0;
        for (long i = 0, n = unmatchedRowIds.size(); i < n; i++) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            final long rowId = unmatchedRowIds.get(i);
            chains.toRow(rowId);
            if (filter.getBool(joined)) {
                addMatch(slaveRecord, matchIdsMap);
            } else {
                unmatchedRowIds.set(unmatched++, rowId);
            }
        }
        unmatchedRowIds.setPos(unmatched);
        matchedRows = matchIdsMap.size();
        hasNullKeyRowsToMatch = unmatched > 0;
    }

    /**
     * Records that the master has no more rows: {@code matchIdsMap} then records every match, which holds for the rows
     * the join reads again from the start.
     */
    void endMaster() {
        if (!isPerProbedRow) {
            hasNullKeyRowsToMatch = false;
        }
    }

    /**
     * Records in {@code matchIdsMap} that the slave row, on the chain of the current master row, see
     * {@link #matchNullKeyRows}, passed the ON residual with it, when the join reads the record back: a join its ON
     * residual NULL-extends seeks the unmatched rows of the NULL key chain alone.
     */
    void recordMatch(Record slaveRecord, Map matchIdsMap) {
        if (isMatchRecorded) {
            addMatch(slaveRecord, matchIdsMap);
        }
    }

    /**
     * Closes the cursor of the NULL key gate, see {@link #of}, and frees the list of unmatched rows as the cursor of the
     * join closes; returns {@code failure} with any failure of the close added.
     */
    Throwable closeBestEffort(Throwable failure) {
        final RecordCursor cursor = gateCursor;
        gateCursor = null;
        unmatchedRowIds.close();
        return Misc.freeBestEffort(failure, cursor);
    }

    /**
     * Starts an execution under {@code executionContext}, whose rows the join reads anew: forgets whether the master
     * has a row, whether a slave row passes the ON residual and whether the NULL key gate yields a row, and opens the
     * cursor of the gate, which {@link #closeBestEffort} closes.
     */
    void of(SqlExecutionContext executionContext) throws SqlException {
        circuitBreaker = executionContext.getCircuitBreaker();
        toTop();
        hasMasterRow = false;
        isGateSought = false;
        isMatchRecorded = false;
        isPassingSlaveRowSought = false;
        CairoException.rethrowCleanupFailure(closeBestEffort(null));
        unmatchedRowIds.setMemoryTracker(executionContext.getMemoryTracker());
        if (nullKeyGate != null) {
            gateCursor = nullKeyGate.getCursor(executionContext);
        }
    }

    /**
     * Records whether the execution hashes the master of a RIGHT or FULL join and probes it with the slave rows: the
     * input an ON residual reading only one input reads then is the hashed one for {@link NullKeyMatch#PER_MASTER_ROW}
     * and the probed one for {@link NullKeyMatch#PER_SLAVE_ROW}, and the other way round otherwise. {@code probedSink}
     * writes the keys of a probed row as the probe looks them up in the join key map.
     */
    void setMasterHashed(boolean isMasterHashed, RecordSink probedSink) {
        this.isMasterHashed = isMasterHashed;
        this.probedSink = probedSink;
        isKeyTableRead = keyTableRead != null && (isMasterHashed ? keyTableRead.isPerSlaveRow() : keyTableRead.isPerMasterRow());
        isPerProbedRow = nullKeyMatch == (isMasterHashed ? NullKeyMatch.PER_SLAVE_ROW : NullKeyMatch.PER_MASTER_ROW);
        isPerHashedRow = nullKeyMatch == (isMasterHashed ? NullKeyMatch.PER_MASTER_ROW : NullKeyMatch.PER_SLAVE_ROW);
    }

    /**
     * Walks the chains of slave rows that the values of a hash join key map refer to.
     */
    interface SlaveChains {
        /**
         * The head of the chain of slave rows that the key map value refers to.
         */
        long chainHead(MapValue value);

        /**
         * Whether {@code filter} passes on {@code joined} with some slave row the key map refers to, which it moves the
         * slave record to, apart from the rows on the chain at {@code skippedChainHead}, -1 to skip none.
         */
        boolean hasPassingSlaveRow(Function filter, Record joined, long skippedChainHead);

        /**
         * Whether the chain of slave rows that the key map value refers to has more than one row.
         */
        boolean hasSeveralRows(MapValue value);

        /**
         * Moves the slave record to the next row of the chain {@link #toChain} started, and returns false past its
         * last row.
         */
        boolean nextChainRow();

        /**
         * Starts walking the chain of slave rows at {@code chainHead}.
         */
        void toChain(long chainHead);

        /**
         * Moves the slave record to the row {@code rowId}, an id the slave record gave for a row of a chain.
         */
        void toRow(long rowId);
    }
}
