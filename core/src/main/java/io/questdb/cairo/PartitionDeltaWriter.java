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
     * Stops background work on a removed partition version while old readers finish.
     */
    default void cancel(Path partitionDir) {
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
     * Returns the committed sequence transaction up to which the partition's catalog acknowledges a replay, or -1
     * when it acknowledges none. A catalog runs ahead of the table after a crash between its publication and the
     * table commit, or after an adaptive restart rewound the table to a save point. It rolls back to the table at
     * its next publication and takes the replay again, but no lower than its base, or than the end of a compaction
     * output an earlier version wrote across a save point: it acknowledges those transactions.
     */
    default long getWalAcknowledgedSeqTxn(TableWriter writer, int partitionIndex) {
        return -1;
    }

    /**
     * Builds the complete catalog before the table commits has_delta, discarding whatever an earlier setup left in
     * the partition.
     */
    void initialize(TableWriter writer, int partitionIndex);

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
     * Returns false to keep the directory for the next purge pass.
     */
    boolean purge(Path partitionDir);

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
     */
    void writeCommit(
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
