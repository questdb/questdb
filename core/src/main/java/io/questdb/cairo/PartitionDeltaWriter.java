/*******************************************************************************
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

package io.questdb.cairo;

import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.std.QuietCloseable;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.str.Path;

public interface PartitionDeltaWriter extends QuietCloseable {

    /**
     * Builds the partition catalog's index on {@code columnIndex}, as table metadata now defines it, over every row
     * the catalog holds, and makes it visible from {@code seqTxn}. A replay of the same {@code seqTxn} finds it and
     * returns. {@code isNewColumn} says that the column was added at {@code seqTxn}, so no row holds a value yet.
     */
    default void addIndex(
            TableWriter writer,
            int partitionIndex,
            int columnIndex,
            long seqTxn,
            boolean isNewColumn
    ) {
        throw CairoException.critical(0).put("Delta index creation is not supported [table=").put(writer.getTableToken()).put(']');
    }

    /**
     * Stops background work on a removed partition version while old readers finish. Like {@link #purge},
     * it leaves a version alone while a replicating primary still has to upload the transactions it holds.
     */
    default void cancel(CairoEngine engine, TableToken tableToken, Path partitionDir) {
    }

    /**
     * Variant of {@link #cancel(CairoEngine, TableToken, Path)} that tells the Delta writer when
     * {@code partitionDir} is a rollback orphan ({@code txn >= lastCommittedTxn}) that was never
     * committed to {@code _txn} (or accepted by the sequencer after Delta recovery), so no uploader
     * can depend on it.
     */
    default void cancel(CairoEngine engine, TableToken tableToken, Path partitionDir, boolean isRollbackOrphan) {
        cancel(engine, tableToken, partitionDir);
    }

    @Override
    default void close() {
    }

    default void dropIndex(
            TableWriter writer,
            int partitionIndex,
            int columnIndex,
            long dropSeqTxn
    ) {
    }

    /**
     * Builds the complete catalog before the table commits has_delta, discarding whatever an earlier setup left in
     * the partition.
     */
    void initialize(TableWriter writer, int partitionIndex);

    /**
     * Proves that no Run visible at the locked writer's sequence transaction uses this stable
     * column ID as a key. False (including unavailable metadata) retains the native-base files.
     */
    default boolean isColumnPurgeSafe(TableWriter writer, int partitionIndex, int stableColumnId) {
        return false;
    }

    /**
     * Returns whether WAL apply may start the next transaction that can write Delta state.
     * Implementations may use this boundary to apply back-pressure before the transaction
     * mutates the table writer.
     */
    default boolean isWalApplyReady(TableWriter writer, long seqTxn) {
        return true;
    }

    /**
     * Releases the Delta state of a removed partition version before its directory is deleted.
     * Returns false to keep the directory for the next purge pass, e.g. while a replicating
     * primary still has to upload the transactions it holds.
     */
    boolean purge(CairoEngine engine, TableToken tableToken, Path partitionDir);

    /**
     * Variant of {@link #purge(CairoEngine, TableToken, Path)} that skips the uploader retention
     * check for rollback orphans ({@code txn >= lastCommittedTxn}) that were never committed to
     * {@code _txn} or accepted by the sequencer.
     */
    default boolean purge(CairoEngine engine, TableToken tableToken, Path partitionDir, boolean isRollbackOrphan) {
        return purge(engine, tableToken, partitionDir);
    }

    /**
     * Writes the physical base the catalog selects at the writer's current sequence transaction.
     * The default clears the target, which callers read as "no catalog base".
     */
    default void readBaseSource(TableWriter writer, int partitionIndex, PartitionFrameSource target) {
        target.clear();
    }

    /**
     * Writes the Delta bounds visible at the writer's current sequence transaction.
     *
     * @param boundsAddr caller-owned, 8-byte-aligned 16-byte buffer for min then max;
     *                   only accessed during this call
     */
    void readTimestampBounds(TableWriter writer, int partitionIndex, long boundsAddr);

    /**
     * Gives the partition catalog's index on {@code columnIndex} the covers table metadata now lists, after a
     * covered column was dropped at {@code seqTxn}. Readers at earlier transactions keep the previous covers.
     */
    default void replaceIndexCovers(
            TableWriter writer,
            int partitionIndex,
            int columnIndex,
            long seqTxn
    ) {
    }

    /**
     * Finishes pending initialization and rolls back rows. Returns whether a catalog exists.
     */
    boolean rollback(TableWriter writer, int partitionIndex, long seqTxn);

    /**
     * Publishes a partition's timestamp-ordered slice {@code [srcOooLo, srcOooHi]} of one WAL transaction, or
     * of a block of transactions {@code firstSeqTxn..seqTxn} that WAL apply sorted together. Equal timestamps
     * are in transaction order, then insertion order.
     *
     * @param seqTxn            the transaction, or the block's last; a block's slice need not hold it
     * @param firstSeqTxn       {@code seqTxn} for one transaction, else the block's first
     * @param rowTxnOffsetsAddr 0 for one transaction, else each slice row's transaction as a 4-byte offset
     *                          from {@code firstSeqTxn}, starting with row {@code srcOooLo}'s; only accessed
     *                          during this call
     * @return {@code -1} when published or already committed, or the catalog's committed sequence transaction
     * ({@code >= 0}) when a replayed multi-transaction block straddles an un-rollbackable committed boundary
     * and must be retried one transaction at a time through that sequence transaction
     */
    long writeCommit(
            TableWriter writer,
            long partitionTimestamp,
            long partitionNameTxn,
            ReadOnlyObjList<? extends MemoryCR> o3Columns,
            long sortedTimestampsAddr,
            long srcOooLo,
            long srcOooHi,
            long seqTxn,
            long firstSeqTxn,
            long rowTxnOffsetsAddr,
            long commitTimestamp
    );
}
