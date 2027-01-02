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

package io.questdb.cutlass.line.tcp;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cutlass.qwp.protocol.QwpSchemaCacheEntry;
import io.questdb.cutlass.qwp.server.QwpManagedUpgradeValidator;
import io.questdb.std.Pool;
import io.questdb.std.str.Utf8String;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public class WalTableUpdateDetails extends TableUpdateDetails {
    // Whether the QWP table cache's last lookup of this entry found its table renamed: the
    // entry's directory resolves to a token that is not equal to the entry's, or no longer
    // resolves, so a commit through it would fail on the sequencer's token check. Set on
    // every lookup, never latched. QWP ingest path only.
    private boolean isRenamedAtLookup;
    // Highest seqTxn already handed to the ingress committed-txn consumer (the QWP
    // ack / durable-upload watermarks). Compared against getLastSeqTxn() so a commit
    // made ANYWHERE -- including QwpWalAppender's force-commit at the
    // max-uncommitted-rows cap, which happens outside QwpTudCache entirely -- still
    // reaches the consumer, and reaches it exactly once ONCE THE CONSUMER ACCEPTS IT.
    // reportCommittedTxn advances this watermark only after the consumer returns, so a
    // consumer that throws leaves the seqTxn behind for the cache's next pass to offer
    // again: the cache-level contract is at-least-once, exactly-once after acceptance.
    // The constructor seeds it from the writer, so a previous
    // owner of the pooled writer cannot have its advance reported on this connection.
    // The seed bounds WHOSE advances reach the consumer, not WHAT KIND of advance: an
    // implicit ALTER advances getLastSeqTxn() the same way a data commit does, so a
    // metadata-only txn can be reported on its own. QwpTudCache.reportCommittedTxn
    // accepts that rather than gating on it; the reasoning lives there.
    // Never reused across connections: QwpIngressProcessorState.onDisconnected() (and
    // QwpTudCache.close()) call QwpTudCache.reset(), which frees every TUD. The writer
    // underneath is pooled and outlives the TUD, which is what the constructor seed
    // handles. QwpTudCache.clear(), which runs between frames on a live connection, does
    // NOT free: it rolls uncommitted rows back and keeps the TUD so the next frame reuses
    // the cached writer, freeing only when the cache is distressed. That free is safe:
    // every setDistressed() caller also rejects the frame, so the unresolved-sequence gate
    // in QwpIngressUpgradeProcessor.handleBinaryMessage refuses every later data frame on
    // the connection and no re-seeded TUD is ever built for it.
    // Healthy connections also free TUDs through QwpTudCache.releaseIdleWriters():
    // ingress commit paths report the writer's latest seqTxn before idle release can
    // discard its TUD. The connection state retains its ACK and durable-ACK maps across
    // release, so the next frame can safely create a TUD and re-seed this watermark.
    private long lastReportedSeqTxn;
    /**
     * Sequencer transaction this table's writer was last checked for pending
     * structure changes at. {@link Long#MIN_VALUE} forces the first check.
     * <p>
     * Read and written from the QWP ingest path only, which is single-threaded
     * per cache, so it needs no synchronisation.
     */
    private long lastStructureCheckSeqTxn = Long.MIN_VALUE;
    // Live managed QWP session bound to this connection, or null for unmanaged connections.
    private @Nullable QwpManagedUpgradeValidator.ManagedQwpSession managedSession;
    // QwpWalAppender's Phase 1 column resolution for this table: each table keeps its
    // own, so frames of several interleaved tables all skip Phase 1. Lives and dies with
    // this entry, which bounds it by the table cache. QWP ingest path only.
    private QwpWalAppender.ColumnMapping qwpColumnMapping;
    // This table's last QWP schema parse, kept for the block cursor (QwpSchemaCache).
    // Lives and dies with this entry, like the column mapping. QWP ingest path only.
    private QwpSchemaCacheEntry qwpSchemaCacheEntry;
    // Position of this table in the QWP connection's commit batch, -1 before it first
    // joins one. Only a hint: the batch confirms that the entry at this position is this
    // table's before using it, so the batch need not reset it. QWP ingest path only.
    private int qwpCommitBatchSlot = -1;
    // The table's sequencer txn tracker, fetched on first use. The tracker map keeps one
    // tracker per table directory, and removes it only when the table's WAL is purged,
    // which waits for this entry's writer to go; a rename keeps the directory, and a drop
    // or a re-created table evicts the entry. QWP ingest path only.
    /**
     * Writer metadata version this connection last reported in QWP schema
     * feedback, or {@link Long#MIN_VALUE} before the first report. Lives and
     * dies with this per-connection TUD, so a reconnect reports again.
     * <p>
     * Read and written from the QWP ingest path only, which is single-threaded
     * per cache, so it needs no synchronisation.
     */
    private long reportedSchemaVersion = Long.MIN_VALUE;
    private SeqTxnTracker seqTxnTracker;

    public WalTableUpdateDetails(
            CairoEngine engine,
            @Nullable SecurityContext securityContext,
            TableWriterAPI writer,
            DefaultColumnTypes defaultColumnTypes,
            Utf8String tableNameUtf8,
            Pool<SymbolCache> symbolCachePool,
            long commitInterval,
            boolean commitOnClose,
            long maxUncommittedRows
    ) {
        super(engine, securityContext, writer, -1, defaultColumnTypes, tableNameUtf8, symbolCachePool, commitInterval, commitOnClose, maxUncommittedRows);
        // Seed the watermark from the writer rather than from a fixed sentinel:
        // engine.getWalWriter() can hand back a pooled WalWriter whose lastSeqTxn still
        // carries the PREVIOUS owner's commit -- WalWriterPool.WalWriterTenant.refresh()
        // only calls goActive(), and neither goActive() nor rollback0() clears the field.
        // Without this seed the first reportCommittedTxn() on such a writer hands the ack
        // and durable-upload watermarks a seqTxn this connection never committed, parking
        // a table entry with no work behind it that a demote then waits out. A brand-new
        // writer reports TableSequencer.NO_TXN (Long.MIN_VALUE), and a non-WAL
        // TableWriterAPI reports -1, so fresh-table behaviour is unchanged.
        this.lastReportedSeqTxn = writer.getLastSeqTxn();
    }

    /**
     * Drops the QWP caches with the writer, also when closing the writer throws: a closed
     * entry can stay reachable, for example from a map that does not clear its values, and
     * must not keep them.
     */
    @Override
    public void close() {
        try {
            super.close();
        } finally {
            managedSession = null;
            qwpColumnMapping = null;
            qwpSchemaCacheEntry = null;
            // A closed entry has left the table cache: it holds no commit batch slot.
            qwpCommitBatchSlot = -1;
            seqTxnTracker = null;
        }
    }

    public long getLastReportedSeqTxn() {
        return lastReportedSeqTxn;
    }

    public long getLastStructureCheckSeqTxn() {
        return lastStructureCheckSeqTxn;
    }

    public int getQwpCommitBatchSlot() {
        return qwpCommitBatchSlot;
    }

    /**
     * This table's slot for its last QWP schema parse, created on first use.
     */
    public QwpSchemaCacheEntry getQwpSchemaCacheEntry() {
        if (qwpSchemaCacheEntry == null) {
            qwpSchemaCacheEntry = new QwpSchemaCacheEntry();
        }
        return qwpSchemaCacheEntry;
    }

    public long getReportedSchemaVersion() {
        return reportedSchemaVersion;
    }

    /**
     * The table's sequencer txn tracker, fetched from {@code engine} on first use and kept
     * for the life of this entry.
     */
    public SeqTxnTracker getSeqTxnTracker(CairoEngine engine) {
        if (seqTxnTracker == null) {
            seqTxnTracker = engine.getTableSequencerAPI().getTxnTracker(getTableToken());
        }
        return seqTxnTracker;
    }

    @Override
    public ThreadLocalDetails getThreadLocalDetails(int workerId) {
        return super.getThreadLocalDetails(0);
    }

    /**
     * Whether this entry still holds a QWP cache: its column mapping or its schema slot.
     */
    @TestOnly
    public boolean hasQwpCaches() {
        return qwpColumnMapping != null || qwpSchemaCacheEntry != null;
    }

    /**
     * Whether the table no longer goes by the name this entry caches it under, read from the table name registry
     * now by the rule {@link #isRenamedAtLookup()} records at a lookup: the entry's directory resolves to a token
     * that is not equal to the entry's, or no longer resolves. A table renamed away and back goes by its name again.
     */
    public boolean isRenamed() {
        final TableToken cachedToken = getTableToken();
        return !cachedToken.equals(getEngine().getTableTokenByDirName(cachedToken.getDirName()));
    }

    public boolean isRenamedAtLookup() {
        return isRenamedAtLookup;
    }

    public void setLastReportedSeqTxn(long seqTxn) {
        this.lastReportedSeqTxn = seqTxn;
    }

    public void setLastStructureCheckSeqTxn(long seqTxn) {
        lastStructureCheckSeqTxn = seqTxn;
    }

    public void setManagedSession(@Nullable QwpManagedUpgradeValidator.ManagedQwpSession managedSession) {
        this.managedSession = managedSession;
    }

    public void setQwpCommitBatchSlot(int slot) {
        qwpCommitBatchSlot = slot;
    }

    public void setRenamedAtLookup(boolean isRenamed) {
        isRenamedAtLookup = isRenamed;
    }

    public void setReportedSchemaVersion(long version) {
        reportedSchemaVersion = version;
    }

    @Override
    protected boolean isCommitAdmitted() {
        final QwpManagedUpgradeValidator.ManagedQwpSession session = managedSession;
        return session == null || session.isWriteAdmitted();
    }

    QwpWalAppender.ColumnMapping getQwpColumnMapping() {
        return qwpColumnMapping;
    }

    void setQwpColumnMapping(QwpWalAppender.ColumnMapping mapping) {
        qwpColumnMapping = mapping;
    }
}
