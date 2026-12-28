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

package io.questdb.cairo;

import io.questdb.cairo.pool.ReaderPool;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

public final class TableReaderSnapshot implements QuietCloseable {
    private final IntList opened = new IntList();
    private TableReader anchor;
    private CairoEngine detachedFrom;
    private ObjList<PartitionGeometry> geometries;
    private boolean isAllNativeOpen;
    private ObjList<PrivateReader> privateReaders;
    private TableReader reader;
    private int references;

    @Override
    public synchronized void close() {
        assert references > 0;
        if (--references == 0) {
            Throwable failure = null;
            if (privateReaders != null) {
                for (int i = 0; i < privateReaders.size(); i++) {
                    final TableReader minted = privateReaders.getQuick(i).reader;
                    minted.privateSnapshot = null;
                    failure = Misc.freeBestEffort(failure, minted);
                }
                privateReaders.clear();
            }
            if (geometries != null) {
                geometries.clear();
            }
            reader.sharedPartitions = null;
            failure = Misc.freeBestEffort(failure, reader);
            if (detachedFrom != null && anchor.isOpen()) {
                try {
                    detachedFrom.attachReader(anchor);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            failure = Misc.freeBestEffort(failure, anchor);
            anchor = null;
            detachedFrom = null;
            isAllNativeOpen = false;
            reader = null;
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    public QuietCloseable pin() {
        final Pin pin = new Pin(this);
        retain();
        return pin;
    }

    public synchronized void retain() {
        if (references == 0) {
            throw new IllegalStateException("table reader snapshot has been released");
        }
        references++;
    }

    synchronized TableReader acquirePrivateReader(AbstractPartitionFrameCursorFactory source, CairoEngine engine, SqlExecutionContext context, long version) {
        if (privateReaders == null) {
            privateReaders = new ObjList<>();
        }
        for (int i = 0, n = privateReaders.size(); i < n; i++) {
            final PrivateReader entry = privateReaders.getQuick(i);
            if (!entry.isInUse && entry.source == source) {
                entry.isInUse = true;
                retain();
                return entry.reader;
            }
        }
        final TableReader minted = CairoEngine.checkReaderVersion(source.getTableToken(), version, engine.getReaderAtTxn(anchor, context, true));
        try {
            final PrivateReader entry = new PrivateReader(this, source, minted);
            privateReaders.add(entry);
            minted.privateSnapshot = entry;
            retain();
            return minted;
        } catch (Throwable th) {
            Misc.free(minted, th);
            throw th;
        }
    }

    synchronized TableReader acquireReader(TableToken token, long metadataVersion) {
        final int tableId = token.getTableId();
        if ((metadataVersion > -1 && metadataVersion != reader.getMetadataVersion())
                || (tableId > -1 && tableId != reader.getMetadata().getTableId())) {
            throw TableReferenceOutOfDateException.of(
                    token, tableId, reader.getMetadata().getTableId(), metadataVersion, reader.getMetadataVersion()
            );
        }
        retain();
        return reader;
    }

    synchronized PartitionGeometry geometry(int partition) {
        if (geometries == null) {
            geometries = new ObjList<>(reader.getPartitionCount());
        }
        if (geometries.size() == 0) {
            geometries.setPos(reader.getPartitionCount());
        }
        PartitionGeometry geometry = geometries.getQuick(partition);
        if (geometry == null) {
            geometry = reader.getGeometry().snapshot(partition);
            geometries.setQuick(partition, geometry);
        }
        return geometry;
    }

    boolean isAllNativeOpen() {
        return isAllNativeOpen;
    }

    long openPartition(int partition) {
        if (opened.getVolatile(partition) == 0) {
            synchronized (this) {
                if (opened.getVolatile(partition) == 0) {
                    reader.openPartitionIfNeeded(partition);
                    if (reader.getPartitionFormat(partition) == PartitionFormat.PARQUET) {
                        reader.initParquetPartitionDecoder(partition);
                    }
                    opened.setOrdered(partition, 1);
                }
            }
        }
        return reader.getPartitionRowCount(partition);
    }

    synchronized void releaseOwner() {
        if (references > 1) {
            if (detachedFrom != null) {
                ((ReaderPool.R) anchor).releaseSupervisor();
            }
            if (reader != anchor) {
                ((ReaderPool.R) reader).releaseSupervisor();
            }
            if (privateReaders != null) {
                for (int i = 0; i < privateReaders.size(); i++) {
                    ((ReaderPool.R) privateReaders.getQuick(i).reader).releaseSupervisor();
                }
            }
        }
        close();
    }

    /**
     * Opens the snapshot over {@code reader} for its first holder: false while a holder of the execution that opened it
     * before still reads that one.
     */
    synchronized boolean tryOpen(TableReader anchor, @Nullable CairoEngine detachedFrom, TableReader reader, IntList columns) {
        if (references > 0) {
            return false;
        }
        reader.setActiveColumns(columns);
        final boolean isAllNativeOpen = reader.markAllNativePartitionsAndActiveColumnsOpen();
        opened.setAll(reader.getPartitionCount(), isAllNativeOpen ? 1 : 0);
        this.isAllNativeOpen = isAllNativeOpen;
        this.anchor = anchor;
        this.detachedFrom = detachedFrom;
        this.reader = reader;
        reader.sharedPartitions = this;
        references = 1;
        return true;
    }

    static final class PrivateReader {
        private final TableReader reader;
        private final AbstractPartitionFrameCursorFactory source;
        final TableReaderSnapshot snapshot;
        private boolean isInUse = true;

        PrivateReader(TableReaderSnapshot snapshot, AbstractPartitionFrameCursorFactory source, TableReader reader) {
            this.snapshot = snapshot;
            this.source = source;
            this.reader = reader;
        }

        void release() {
            synchronized (snapshot) {
                assert isInUse;
                isInUse = false;
                snapshot.close();
            }
        }
    }

    private static final class Pin implements QuietCloseable {
        private TableReaderSnapshot snapshot;

        private Pin(TableReaderSnapshot snapshot) {
            this.snapshot = snapshot;
        }

        @Override
        public synchronized void close() {
            final TableReaderSnapshot held = snapshot;
            snapshot = null;
            Misc.free(held);
        }
    }
}
