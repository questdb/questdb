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

package io.questdb.cairo.wal;

import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import org.jetbrains.annotations.Nullable;

public interface WalTxnTypeHandler {
    int applyUnknownWalTxn(
            byte walTxnType,
            TableWriter writer,
            WalEventCursor cursor,
            long seqTxn,
            @Nullable OperationExecutor operationExecutor
    );

    /**
     * Returns an invalidation reason if a downstream/custom WAL transaction type at the
     * cursor's current position replaces base-table history (for example a backup reseed)
     * and must invalidate dependent materialized views, or {@code null} otherwise.
     */
    default @Nullable String getMatViewInvalidationReason(byte walTxnType, WalEventCursor cursor) {
        return null;
    }

    /**
     * Returns the first transaction after {@code seqTxn} that WAL apply has to skip, or {@link Long#MAX_VALUE} when
     * there is none. WAL apply ends a block of transactions before it, and does not let it replace or truncate the
     * transactions that precede it. See {@link #getSkipUpToSeqTxn(TableToken, long)}.
     */
    default long getNextSkippedSeqTxn(TableToken tableToken, long seqTxn) {
        return Long.MAX_VALUE;
    }

    /**
     * Returns the last transaction of the range to skip that holds {@code seqTxn}, or {@code -1} when WAL apply has to
     * apply {@code seqTxn}.
     */
    default long getSkipUpToSeqTxn(TableToken tableToken, long seqTxn) {
        return -1L;
    }

    /**
     * Returns whether a downstream/custom WAL transaction type (for example in
     * {@link WalTxnType#isDownstreamType(byte)}) acts as a table-truncation barrier for
     * incremental view maintenance. Built-in {@link WalTxnType#TRUNCATE} is handled directly
     * by the engine and does not rely on this hook.
     */
    default boolean isTruncate(byte walTxnType) {
        return false;
    }
}
