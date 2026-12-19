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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Unordered set membership shared by drivers. Each lane stages a batch's keys by partition, then applies them to each
 * partition under its lock. Each lane holds the partitions open in an execution, see {@link SharedOpen}.
 */
final class BatchSetDirectory {
    private final int columns;
    private final BatchSetFilter.Layout layout;
    private final SharedOpen<SqlExecutionContext> opens = new SharedOpen<>(this::openPartitions, this::releasePartitions);
    private final SetOperationKind operation;
    private final ObjList<OrderedMap> partitions;

    private BatchSetDirectory(BatchSetFilter.Layout layout, int columns, SetOperationKind operation, int workers) {
        this.layout = layout;
        this.columns = columns;
        this.operation = operation;
        partitions = new ObjList<>(workers);
        final BatchKeyPartitions.Layout keys = layout.keys();
        for (int i = 0; i < workers; i++) {
            partitions.add(BatchKeyPartitions.newPartition(keys.configuration(), keys.keys(), keys.values(), workers));
        }
    }

    private void openPartitions(SqlExecutionContext context) {
        for (int i = 0; i < partitions.size(); i++) {
            partitions.getQuick(i).setMemoryTracker(context.getMemoryTracker());
        }
    }

    private @Nullable Throwable releasePartitions(@Nullable Throwable failure) {
        Misc.freeObjListAndKeepObjects(partitions);
        return failure;
    }

    /**
     * The description of the directory that the lanes of one set operation share, in every segment of the operation:
     * the layout of its tuples, whose sink class the plan defines once. The first lane an execution instantiates builds
     * the execution's directory, with a partition for each driver of the execution, and the others find it under the
     * descriptor's handle, see {@link ExecutionScope#shared}.
     */
    static final class Descriptor {
        private final int columns;
        private final Handle<BatchSetDirectory> handle = new Handle<>("set directory");
        private final BatchSetFilter.Layout layout;
        private final SetOperationKind operation;

        Descriptor(BatchSetFilter.Layout layout, int columns, SetOperationKind operation) {
            this.layout = layout;
            this.columns = columns;
            this.operation = operation;
        }

        /**
         * The lane of a driver, which adds the tuples of its rows to the directory with {@code isBuilding}, and otherwise
         * passes the rows the operation keeps.
         */
        OperatorDescriptor<Lane> lane(boolean isBuilding) {
            return new LaneDescriptor(isBuilding);
        }

        /**
         * The lane declares no traits of its own.
         */
        private final class LaneDescriptor extends OperatorDescriptor<Lane> {
            private final boolean isBuilding;

            private LaneDescriptor(boolean isBuilding) {
                super(BatchTraits.BLOCKING);
                this.isBuilding = isBuilding;
            }

            @Override
            Lane build(ExecutionScope scope, int driver) throws SqlException {
                final BatchSetDirectory directory = scope.shared(handle, () -> new BatchSetDirectory(layout, columns, operation, scope.getDriverCount()));
                return directory.new Lane(isBuilding);
            }
        }
    }

    final class Lane implements BatchOperator {
        private final BatchKeyPartitions.Action action = this::apply;
        private final SharedOpen.Hold<SqlExecutionContext> hold = opens.newHold();
        private final boolean isBuilding;
        private final LongList mappingKeys = new LongList();
        private final BatchRecord record = new BatchRecord();
        private final BatchKeyPartitions.Stage stage = new BatchKeyPartitions.Stage(layout.keys().configuration(), partitions.size(),
                layout.keys().keys(), true);
        private final @Nullable RecordSink sink = stage.isFixed() ? null : layout.sinks().get();
        private SymbolTableSource input;
        private BatchMapping kept;

        private Lane(boolean isBuilding) {
            this.isBuilding = isBuilding;
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(release(null));
            Misc.free(stage);
            record.close();
        }

        @Override
        public Progress execute(BatchView input, BatchView output) {
            stage.stage(input, record, sink, null);
            kept = output.getIntList(0);
            kept.clear();
            for (int i = 0, n = partitions.size(); i < n; i++) {
                if (stage.hasRows(i)) {
                    final OrderedMap map = partitions.getQuick(i);
                    synchronized (map) {
                        if (!map.isOpen()) {
                            map.reopen();
                        }
                        stage.apply(i, map, action, null, null);
                    }
                }
            }
            if (isBuilding) {
                output.setRowCount(0);
            } else {
                BatchFilter.select(input, kept, output, mappingKeys);
            }
            return Progress.NEED_INPUT;
        }

        @Override
        public Progress finish(BatchView output) {
            output.setRowCount(0);
            return Progress.FINISHED;
        }

        @Override
        public int getColumnCount() {
            return columns;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return input.getSymbolTable(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return input.newSymbolTable(columnIndex);
        }

        @Override
        public void beginOpen(SymbolTableSource input, long size, BatchOpen batchOpen) throws SqlException {
            final SqlExecutionContext context = batchOpen.getExecutionContext();
            this.input = input;
            hold.attach(context);
            stage.open(context.getMemoryTracker(), partitions.getQuick(0));
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            try {
                stage.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            kept = null;
            input = null;
            return hold.detach(failure);
        }

        private void apply(int row, MapKey key, long hash) {
            if (isBuilding) {
                final MapValue value = key.createValue(hash);
                if (operation == SetOperationKind.INTERSECT) {
                    value.putBool(0, false);
                }
            } else if (BatchSetFilter.passes(operation, key, hash, true)) {
                kept.add(row);
            }
        }
    }

    static final class ProbeInput implements BatchSource {
        private final BatchSource build;
        private final boolean direct;
        private final BatchSource left;
        // the first left batch, read before the build finishes; null for an empty left input
        private BatchView pending;
        private boolean isLeftRead;
        private boolean ready;

        /**
         * {@code scan}: the segment of the left branch's scan, whose drivers probe the directory once the build
         * finished, or null: the start of the segment opens the scan's first morsel, then finishes the build.
         */
        ProbeInput(BatchSource left, BatchSource build, @Nullable DriverSegment scan) {
            this.left = left;
            this.build = build;
            this.direct = scan != null;
            if (scan != null) {
                final SegmentSpec spec = scan.getSpec();
                spec.prepare(() -> {
                    if (!spec.openFirstMorsel()) {
                        return false;
                    }
                    finishBuild();
                    return true;
                });
            }
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            ready = direct;
            pending = null;
            isLeftRead = false;
            left.beginOpen(open);
            open.then(build::beginOpen);
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, left), build));
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return left.getSymbolTable(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return left.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable BatchView next() {
            if (ready) {
                return left.next();
            }
            if (!isLeftRead) {
                pending = left.next();
                isLeftRead = true;
            }
            // legacy reads the right input whatever the left one holds
            finishBuild();
            ready = true;
            final BatchView batch = pending;
            pending = null;
            return batch;
        }

        private void finishBuild() {
            if (build.next() != null) {
                throw new AssertionError("set build produced rows");
            }
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            pending = null;
            isLeftRead = false;
            return build.release(left.release(failure));
        }

        @Override
        public void stop() {
            build.stop();
            left.stop();
        }
    }
}
