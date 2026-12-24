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

package io.questdb.cairo.wal;

import io.questdb.cairo.TableToken;

/**
 * Tracks the highest sequencer txn that has been durably persisted (uploaded to
 * the configured object store) for each WAL table. Used by QWP to emit a second
 * "durable" acknowledgment frame to clients that opt in.
 * <p>
 * The OSS server ships {@link LocalDurableAckRegistry} as the default, which tracks the local-fsync
 * tier (ADAPTIVE commit mode). Enterprise installations with primary replication enabled override this
 * via {@link io.questdb.cairo.CairoEngine#setDurableAckRegistry} with an upload-pipeline-backed one.
 */
public interface DurableAckRegistry {

    /**
     * Frontier answer for a table directory that no longer resolves to a live table: the table is dropped,
     * {@code REBASE WAL} retired the directory, or the dropped token is purged. The name registry syncs the drop
     * to {@code tables.d} before the directory stops resolving, so the directory stays retired across a power
     * loss. What a client committed to it went with it, and a replay could only re-create the table or
     * duplicate rows, so QWP treats this answer as covering every seqTxn the connection committed to the
     * directory and never forwards the value itself.
     * <p>
     * {@link Long#MIN_VALUE} keeps it below every real frontier, so a caller that does not know about
     * it still reads "nothing durable yet".
     */
    long TABLE_GONE = Long.MIN_VALUE;

    /**
     * Returns the highest seqTxn of {@code tableDirName} that can ever reach
     * {@link DurabilityTier#REPLICATED} durability, or {@link Long#MAX_VALUE} while the table
     * participates in remote durability, or {@code -1} when no transaction of the
     * table can ever reach that tier. A table detached at transaction
     * {@code E} returns {@code E} so pre-detach commits {@code <= E} wait while
     * post-detach commits {@code > E} are detected as permanently ineligible.
     *
     * @param tableDirName the directory name of the table (matches {@code TableToken.getDirName()})
     */
    default long getReplicatedDurableCeiling(CharSequence tableDirName) {
        return isReplicatedNowhere(tableDirName) ? -1L : Long.MAX_VALUE;
    }

    /**
     * Returns the highest seqTxn durably replicated (uploaded to the configured object store) for
     * the given table, or -1 if nothing has been replicated yet, the table is unknown to the
     * registry, or durable-ack tracking is not enabled on this server. This is the
     * {@link DurabilityTier#REPLICATED} (failover-safe) frontier.
     *
     * @param tableDirName the directory name of the table (matches
     *                     {@code TableToken.getDirName()})
     * @return the highest durably-replicated seqTxn, or -1
     */
    long getReplicatedDurableSeqTxn(CharSequence tableDirName);

    /**
     * Returns the highest seqTxn whose WAL commit was fdatasync'd locally for the given table,
     * {@link #TABLE_GONE} if the directory no longer resolves to a live table, or -1 if no
     * local-fsync guarantee has been established (e.g. NOSYNC tables, or a registry that does not
     * track local durability).
     *
     * @param tableDirName the directory name of the table (matches
     *                     {@code TableToken.getDirName()})
     * @return the highest locally-fdatasync'd seqTxn, {@link #TABLE_GONE}, or -1
     */
    long getLocalDurableSeqTxn(CharSequence tableDirName);

    /**
     * Returns true when this server can serve at least one durability tier. When false, QWP
     * denies every {@code X-QWP-Request-Durable-Ack} opt-in at the handshake (no confirmation
     * header), so the client fails the connect instead of waiting for frames that never arrive.
     */
    boolean isEnabled();

    /**
     * Returns a short phrase describing why writes to {@code tableDirName} cannot be acknowledged as
     * {@link DurabilityTier#REPLICATED} (for example, {@code "replicates nowhere"} or
     * {@code "does not replicate to default"}). Used in QWP {@code SCHEMA_MISMATCH} error messages.
     */
    default String getUnreplicableReason(CharSequence tableDirName) {
        return "replicates nowhere";
    }

    /**
     * True when no write to the table can ever be acknowledged as {@link DurabilityTier#REPLICATED}.
     * QWP refuses such a write from a connection granted that tier at once, rather
     * than leave the client waiting for an acknowledgement that never comes.
     *
     * @param tableDirName the directory name of the table (matches {@code TableToken.getDirName()})
     */
    default boolean isReplicatedNowhere(CharSequence tableDirName) {
        return false;
    }

    /**
     * Invoked after a table, view or materialized view has been dropped so the
     * registry can release any state keyed by that table's directory name.
     * Late uploads arriving after the drop may re-create a short-lived entry;
     * that orphan is bounded by the uploader's in-flight queue depth at drop
     * time and is acceptable.
     */
    void onTableDropped(TableToken tableToken);

    /**
     * True when this registry can serve every tier in the requested set. The
     * QWP handshake grants all-or-nothing: a request naming a tier this
     * server cannot serve is denied in full, never partially granted. The empty
     * set is available; bits outside {@link DurabilityTier#TIERS_MASK} are ignored.
     * This does not enable new handshakes when {@link #isEnabled()} is false.
     */
    boolean isTierSetAvailable(int tiers);
}
