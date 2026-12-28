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

import io.questdb.griffin.SqlException;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.function.Consumer;

/**
 * Shared rows that the execution copies into chunks before any consumer reads them, each through a {@link StoredInput}: a
 * consumer may wait for another one, which reads all rows first. The drivers that produce the rows copy them, each into a
 * lane of its own, or one driver does over a serial producer. The consumers read the rows in parts, the morsels of the
 * producer where one of them reads their order, else single chunks.
 */
public final class StoredRows extends SharedRows implements PipelineSink {
    // the chunks of all lanes once the rows are complete, in the order of the producer's rows where a consumer reads it
    private final ObjList<BatchView> chunks = new ObjList<>();
    private final boolean isOrdered;
    private final ObjList<Lane> lanes;
    // by part, the end of its chunks
    private final IntList partEnds = new IntList();
    private final BatchSource producer;
    // the producer whose drivers fill the lanes, or null for a serial one
    private final @Nullable DriverSegment segment;
    private final BatchOpen.Step deliverLocallyStep = this::deliverLocally;
    private final Consumer<BatchView> serialSink = batch -> push(0, 0, batch);

    /**
     * The rows of {@code producer}, of {@code columnCount} columns, which {@code copier} copies. {@code segment}: the
     * producer, when its drivers fill {@code laneCount} lanes, or null. {@code isOrdered}: a consumer reads the order of
     * the producer's rows. Takes {@code producer}.
     */
    public StoredRows(BatchSource producer, @Nullable DriverSegment segment, BatchCopier copier, int columnCount, int laneCount, boolean isOrdered) {
        this.producer = producer;
        this.segment = segment;
        this.isOrdered = isOrdered;
        lanes = new ObjList<>(laneCount);
        for (int i = 0; i < laneCount; i++) {
            lanes.add(new Lane(isOrdered ? BatchRows.ofMorsels(copier, columnCount) : new BatchRows(copier, columnCount)));
        }
    }

    @Override
    public void push(int driver, int ordinal, BatchView batch) {
        lanes.getQuick(driver).append(batch, isOrdered ? ordinal : 0);
    }

    /**
     * Lists the chunks of the lanes part by part. The chunks of a lane follow the order of its morsels already.
     */
    private void collectChunks() {
        while (true) {
            Lane next = null;
            for (int i = 0, n = lanes.size(); i < n; i++) {
                final Lane lane = lanes.getQuick(i);
                if (lane.hasNext() && (next == null || lane.nextMorsel() < next.nextMorsel())) {
                    next = lane;
                }
            }
            if (next == null) {
                return;
            }
            final int morsel = next.nextMorsel();
            do {
                final BatchView chunk = next.takeChunk();
                for (int i = 0, n = chunk.getColumnCount(); i < n; i++) {
                    chunk.getColumn(i).markLasting();
                }
                if (chunk.hasRowIds()) {
                    chunk.getRowIds().markLasting();
                }
                chunks.add(chunk);
            } while (isOrdered && next.hasNext() && next.nextMorsel() == morsel);
            partEnds.add(chunks.size());
        }
    }

    @Override
    @Nullable Throwable freeRows(@Nullable Throwable failure) {
        for (int i = 0, n = lanes.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, lanes.getQuick(i).rows);
        }
        return super.freeRows(failure);
    }

    /**
     * Chunk {@code index} of the complete rows.
     */
    BatchView getChunk(int index) {
        return chunks.getQuick(index);
    }

    int getPartCount() {
        return partEnds.size();
    }

    /**
     * The end of the chunks of part {@code part}, which begin where those of the part before it end.
     */
    int getPartEnd(int part) {
        return partEnds.getQuick(part);
    }

    @Override
    BatchSource getProducer() {
        return producer;
    }

    /**
     * Whether several drivers compute the rows, rather than the reader that completes them.
     */
    boolean hasDrivers() {
        return segment != null;
    }

    @Override
    void openProducer(BatchOpen open) throws SqlException {
        final MemoryTracker tracker = open.getExecutionContext().getMemoryTracker();
        for (int i = 0, n = lanes.size(); i < n; i++) {
            lanes.getQuick(i).rows.open(tracker);
        }
        super.openProducer(open);
        if (segment != null) {
            open.then(deliverLocallyStep);
        }
    }

    private void deliverLocally(BatchOpen ignored) {
        assert segment != null;
        segment.deliverLocally(this);
    }

    @Override
    void produce() {
        producer.drain(serialSink);
        collectChunks();
    }

    @Override
    @Nullable Throwable releaseRows(@Nullable Throwable failure) {
        chunks.clear();
        partEnds.clear();
        for (int i = 0, n = lanes.size(); i < n; i++) {
            failure = lanes.getQuick(i).release(failure);
        }
        return failure;
    }

    /**
     * The rows that one driver copies.
     */
    private static final class Lane {
        // the morsel each chunk holds rows of
        private final IntList morsels = new IntList();
        private final BatchRows rows;
        private int nextChunk;

        private Lane(BatchRows rows) {
            this.rows = rows;
        }

        private void append(BatchView batch, int morsel) {
            if (morsels.size() > 0 && morsels.getLast() != morsel) {
                rows.endChunk();
            }
            rows.append(batch);
            while (morsels.size() < rows.chunkCount()) {
                morsels.add(morsel);
            }
        }

        private boolean hasNext() {
            return nextChunk < morsels.size();
        }

        private int nextMorsel() {
            return morsels.getQuick(nextChunk);
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            nextChunk = 0;
            morsels.clear();
            return rows.release(failure);
        }

        private BatchView takeChunk() {
            return rows.chunk(nextChunk++);
        }
    }
}
