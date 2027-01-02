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

package io.questdb.cairo.pool;

import io.questdb.MessageBus;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.PartitionOverwriteControl;
import io.questdb.cairo.SymbolMapCachePool;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TxnScoreboardPool;
import io.questdb.std.Misc;
import io.questdb.std.str.CharSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public class ReaderPool extends AbstractMultiTenantPool<ReaderPool.R> {

    private final MessageBus messageBus;
    private final PartitionOverwriteControl partitionOverwriteControl;
    private final SymbolMapCachePool symbolMapCachePool;
    private final TxnScoreboardPool txnScoreboardPool;
    private ReaderListener readerListener;

    public ReaderPool(CairoConfiguration configuration, TxnScoreboardPool scoreboardPool, MessageBus messageBus, PartitionOverwriteControl partitionOverwriteControl) {
        this(configuration, scoreboardPool, null, messageBus, partitionOverwriteControl);
    }

    public ReaderPool(CairoConfiguration configuration, TxnScoreboardPool scoreboardPool, @Nullable SymbolMapCachePool symbolMapCachePool, MessageBus messageBus, PartitionOverwriteControl partitionOverwriteControl) {
        super(configuration, configuration.getReaderPoolMaxSegments(), configuration.getInactiveReaderTTL());
        this.txnScoreboardPool = scoreboardPool;
        this.symbolMapCachePool = symbolMapCachePool;
        this.messageBus = messageBus;
        this.partitionOverwriteControl = partitionOverwriteControl;
    }

    public ReaderPool(CairoConfiguration configuration, TxnScoreboardPool scoreboardPool, MessageBus messageBus) {
        this(configuration, scoreboardPool, messageBus, null);
    }

    public void attach(TableReader reader) {
        ReaderPool.R rdr = (ReaderPool.R) reader;
        rdr.attach();
    }

    public void detach(TableReader reader) {
        ReaderPool.R rdr = (ReaderPool.R) reader;
        rdr.detach();
    }

    @Override
    public ReaderPool.R get(TableToken tableToken) {
        // Live views are WAL-backed tables backed by a real on-disk _meta + WAL;
        // queries route through the standard TableReader machinery, and their
        // tokens are not flagged isView(). Regular SQL views remain rejected here.
        checkNotView(tableToken);
        return super.get(tableToken);
    }

    public ReaderPool.R get(TableToken tableToken, @Nullable ResourcePoolSupervisor<TableReader> supervisor) {
        checkNotView(tableToken);
        return getWithSupervisor(tableToken, asReaderSupervisor(supervisor));
    }

    /**
     * Returns a reader fixed at the source reader's current snapshot.
     * The source reader must stay active at that snapshot until the returned reader closes.
     * Do not close, reload, or make the source reader passive while the returned reader remains active.
     */
    public TableReader getCopyOf(TableReader srcReader, @Nullable ResourcePoolSupervisor<TableReader> supervisor) {
        return getCopyOf((ReaderPool.R) srcReader, asReaderSupervisor(supervisor));
    }

    public int getDetachedRefCount(TableReader reader) {
        return ((ReaderPool.R) reader).getDetachedRefCount();
    }

    public void incDetachedRefCount(TableReader reader) {
        ((ReaderPool.R) reader).incrementDetachedRefCount();
    }

    @Override
    public boolean isCopyOfSupported() {
        return true;
    }

    public boolean isDetached(TableReader reader) {
        return ((ReaderPool.R) reader).isDetached();
    }

    @TestOnly
    public void setTableReaderListener(ReaderListener readerListener) {
        this.readerListener = readerListener;
    }

    @Override
    protected byte getListenerSrc() {
        return PoolListener.SRC_READER;
    }

    // The public reader-pool API exposes the supervisor as ResourcePoolSupervisor<TableReader>
    // (so callers never name the internal ReaderPool.R type), while the generic pool machinery
    // is parameterized by R. The cast is safe by contravariance: the pool only ever hands R
    // instances -- which are TableReaders -- to the supervisor, so a TableReader-typed consumer
    // stands in for an R-typed one.
    @SuppressWarnings("unchecked")
    private static ResourcePoolSupervisor<R> asReaderSupervisor(@Nullable ResourcePoolSupervisor<TableReader> supervisor) {
        return (ResourcePoolSupervisor<R>) (ResourcePoolSupervisor<?>) supervisor;
    }

    private static void checkNotView(TableToken tableToken) {
        if (tableToken.isView()) {
            throw CairoException.critical(0).put("cannot get a reader for view [view=").put(tableToken).put(']');
        }
    }

    @Override
    protected R newCopyOfTenant(R srcReader, Entry<R> rootEntry, Entry<R> entry, int index, ResourcePoolSupervisor<R> supervisor) {
        return new R(this, rootEntry, entry, index, srcReader, txnScoreboardPool, symbolMapCachePool, messageBus, readerListener, partitionOverwriteControl, supervisor);
    }

    @Override
    protected R newTenant(TableToken tableToken, Entry<R> rootEntry, Entry<R> entry, int index, ResourcePoolSupervisor<R> supervisor) {
        return new R(this, rootEntry, entry, index, tableToken, txnScoreboardPool, symbolMapCachePool, messageBus, readerListener, partitionOverwriteControl, supervisor);
    }

    @TestOnly
    @FunctionalInterface
    public interface ReaderListener {
        /**
         * Runs on the calling thread each time a pooled reader is asked to open a partition,
         * before it does. A partition the reader has not opened yet gets mapped under the
         * reader's current scan profile.
         */
        void onOpenPartition(TableReader reader, int partitionIndex);
    }

    public static class R extends TableReader implements PoolTenant<R> {
        private final int index;
        private final ReaderListener readerListener;
        private final Entry<R> rootEntry;
        private boolean detached;
        // Reference counter that may be used to track usage of detached readers.
        // A reader may be obtained from the pool and closed on different threads,
        // but that's fine. In that case, there will be synchronization between the threads,
        // so we don't need to make this field volatile/atomic.
        private int detachedRefCount;
        private Entry<R> entry;
        private AbstractMultiTenantPool<R> pool;
        private ResourcePoolSupervisor<R> supervisor;

        public R(
                AbstractMultiTenantPool<R> pool,
                Entry<R> rootEntry,
                Entry<R> entry,
                int index,
                TableToken tableToken,
                TxnScoreboardPool txnScoreboardPool,
                @Nullable SymbolMapCachePool symbolMapCachePool,
                MessageBus messageBus,
                ReaderListener readerListener,
                PartitionOverwriteControl partitionOverwriteControl,
                ResourcePoolSupervisor<R> supervisor
        ) {
            super(entry.getIndex() * pool.getSegmentSize() + index, pool.getConfiguration(), tableToken, txnScoreboardPool, symbolMapCachePool, messageBus, partitionOverwriteControl);
            this.pool = pool;
            this.rootEntry = rootEntry;
            this.entry = entry;
            this.index = index;
            this.readerListener = readerListener;
            this.supervisor = supervisor;
        }

        public R(
                AbstractMultiTenantPool<R> pool,
                Entry<R> rootEntry,
                Entry<R> entry,
                int index,
                R srcReader,
                TxnScoreboardPool txnScoreboardPool,
                @Nullable SymbolMapCachePool symbolMapCachePool,
                MessageBus messageBus,
                ReaderListener readerListener,
                PartitionOverwriteControl partitionOverwriteControl,
                ResourcePoolSupervisor<R> supervisor
        ) {
            super(entry.getIndex() * pool.getSegmentSize() + index, pool.getConfiguration(), srcReader, txnScoreboardPool, symbolMapCachePool, messageBus, partitionOverwriteControl);
            this.pool = pool;
            this.rootEntry = rootEntry;
            this.entry = entry;
            this.index = index;
            this.readerListener = readerListener;
            this.supervisor = supervisor;
        }

        public void attach() {
            assert detachedRefCount == 0;
            detached = false;
        }

        @Override
        public void close() {
            if (isOpen()) {
                if (!detached) {
                    releaseSupervisor();
                    final AbstractMultiTenantPool<R> pool = this.pool;
                    try {
                        goPassive();
                    } catch (Throwable th) {
                        try {
                            closeWithoutGoPassive();
                        } catch (Throwable closeFailure) {
                            Misc.foldCleanupFailure(th, closeFailure);
                        } finally {
                            if (pool != null) {
                                pool.expelFromPool(this);
                            }
                            goodbye();
                        }
                        throw th;
                    }
                    if (pool == null || entry == null || !pool.returnToPool(this)) {
                        closeWithoutGoPassive();
                    }
                } else {
                    try {
                        closeExcessPartitions();
                    } finally {
                        detachedRefCount--;
                    }
                }
            }
        }

        /**
         * Closes this reader permanently and expels it from its pool slot instead of returning it
         * for reuse when it is not detached. Detached readers fall back to {@link #close()} so
         * external owners retain their refcount.
         */
        public void closeAndExpel() {
            if (isOpen()) {
                if (!detached) {
                    expelOpenReader();
                } else {
                    close();
                }
            }
        }

        /**
         * Closes this reader permanently and expels it from its pool slot when it is not detached
         * or when {@code expectedSupervisor} still supervises this query lease. QueryProgress calls
         * this when reclaiming a leaked reader (including batch-engine snapshot readers detached
         * under the query's supervision) without disturbing externally detached readers.
         */
        public void closeAndExpel(@Nullable ResourcePoolSupervisor<? super R> expectedSupervisor) {
            if (isOpen()) {
                if (!detached || (supervisor != null && supervisor == expectedSupervisor)) {
                    detached = false;
                    detachedRefCount = 0;
                    expelOpenReader();
                } else {
                    close();
                }
            }
        }

        private void expelOpenReader() {
            if (supervisor != null) {
                supervisor.onResourceReturned(this);
                supervisor = null;
            }
            final AbstractMultiTenantPool<R> pool = this.pool;
            try {
                super.close();
            } finally {
                if (pool != null) {
                    pool.expelFromPool(this);
                }
                goodbye();
            }
        }

        public void releaseSupervisor() {
            final ResourcePoolSupervisor<R> owner = supervisor;
            if (owner != null) {
                supervisor = null;
                owner.onResourceReturned(this);
            }
        }

        public void detach() {
            detached = true;
            detachedRefCount = 0;
        }

        public int getDetachedRefCount() {
            return detachedRefCount;
        }

        @Override
        public Entry<R> getEntry() {
            return entry;
        }

        @Override
        public int getIndex() {
            return index;
        }

        @Override
        public Entry<R> getRootEntry() {
            return rootEntry;
        }

        public ResourcePoolSupervisor<R> getSupervisor() {
            return supervisor;
        }

        public void goodbye() {
            entry = null;
            pool = null;
        }

        public void incrementDetachedRefCount() {
            assert detached;
            detachedRefCount++;
        }

        public boolean isDetached() {
            return detached;
        }

        @Override
        protected void onPartitionOpened(int partitionIndex) {
            if (readerListener != null) {
                readerListener.onOpenPartition(this, partitionIndex);
            }
        }

        @Override
        protected long openPartitionIfNeeded(int partitionIndex) {
            if (readerListener != null) {
                readerListener.onOpenPartition(this, partitionIndex);
            }
            return super.openPartitionIfNeeded(partitionIndex);
        }

        @Override
        public void refresh(ResourcePoolSupervisor<R> supervisor) {
            this.supervisor = supervisor;
            // Do NOT close() here on failure: get0() owns disposal via goodbye()+close().
            // Closing here returnToPool()'s the reader (slot released, tenant still assigned)
            // before get0() disposes it, letting a concurrent get() acquire a torn-down reader.
            goActive();
        }

        @Override
        public void refreshAt(@Nullable ResourcePoolSupervisor<R> supervisor, R srcReader) {
            this.supervisor = supervisor;
            // See refresh(): get0() owns disposal on failure; closing here re-publishes the reader.
            goActiveAtTxn(srcReader);
        }

        @Override
        public void toSink(@NotNull CharSink<?> sink) {
            sink.put("ReaderPool.R{index=").put(index).put(", detached=").put(detached).put(", detachedRefCount=").put(detachedRefCount).put('}');
        }
    }
}
