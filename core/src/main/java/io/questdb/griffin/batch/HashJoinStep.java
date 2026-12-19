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
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.join.CrossJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.JoinSymbolTableSource;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * A hash join step that owns its master, master columns first: the source of the probing input's batches, each widened
 * to the join's columns with the build's columns absent, over the {@link HashBuild} that every {@link BatchHashProbe}
 * of the step reads. The step opens both inputs, then chooses the input the execution builds, see
 * {@link HashBuild#orient}, and relays the other once the build completed.
 * <p>
 * An OUTER CROSS join is a LEFT join of the rows of the RIGHT or FULL join it follows, which mark whether they hold a
 * master row in their last column, to its build input by the marks: a marked row joins each build row, another joins
 * the NULL row. It builds before it opens its master, whose master side holds no row when the build input holds none.
 */
final class HashJoinStep implements BatchSource {
    private final HashBuild build;
    private final @Nullable BuildRowsGate buildRowsGate;
    private final BuildSide buildSide;
    private final SharedOpen.Hold<SqlExecutionContext> hold;
    private final boolean hasResidual;
    private final boolean isMasterPreserved;
    private final boolean isOuterNullRead;
    private final boolean isSlavePreserved;
    private final BatchPipeline master;
    private final BatchView relayed;
    // the build's slave, which the build owns
    private final BatchPipeline slave;
    private final JoinSymbolTableSource symbols;
    private @Nullable BatchPipeline probe;

    /**
     * Takes {@code master} and {@code build}, whose master is {@code master}. {@code buildSide}: MASTER, SLAVE, or
     * SMALLER to build the input that reports fewer rows when it opens. {@code buildRowsGate}: the gate of the master
     * side of the RIGHT or FULL join under an OUTER CROSS join, which the OUTER CROSS join sets, null for another kind.
     */
    HashJoinStep(BatchPipeline master, HashBuild build, JoinKind kind, BuildSide buildSide, boolean hasResidual, @Nullable BuildRowsGate buildRowsGate) {
        assert (buildRowsGate != null) == (kind == JoinKind.OUTER_CROSS);
        this.master = master;
        this.build = build;
        this.slave = build.getSlave();
        this.buildSide = buildSide;
        this.hasResidual = hasResidual;
        this.buildRowsGate = buildRowsGate;
        this.isMasterPreserved = HashBuild.isMasterPreserved(kind);
        this.isOuterNullRead = kind.isMasterNullExtensionRead();
        this.isSlavePreserved = HashBuild.isSlavePreserved(kind);
        this.hold = build.newHold();
        this.relayed = new BatchView(build.getMasterColumnCount() + build.getSlaveColumnCount() + (isOuterNullRead ? 1 : 0), 1);
        this.symbols = new JoinSymbolTableSource(build.getMasterColumnCount());
        symbols.of(master, slave);
        if (build.hasKeys() && build.canReadAhead() && !hasResidual) {
            master.preferOwnerForSmallJoinScan();
            slave.preferOwnerForSmallJoinScan();
        }
    }

    static long cartesianSize(long left, long right, boolean preserveLeft, boolean preserveRight, boolean directCount) {
        if (left < 0 || right < 0) {
            return -1;
        }
        if (left == 0) {
            return preserveRight ? right : 0;
        }
        if (right == 0) {
            return preserveLeft ? left : 0;
        }
        if (right <= Long.MAX_VALUE / left) {
            return left * right;
        }
        return directCount && !preserveLeft && !preserveRight
                ? CrossJoinRecordCursorFactory.reportedSize(left, right) : -1;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        if (buildRowsGate == null) {
            master.beginOpen(open);
        }
        open.then(slave::beginOpen);
        open.then(this::openAfterInputs);
    }

    @Override
    public long calculateSize() {
        return calculateSize(false);
    }

    @Override
    public long calculateSizeForCount() {
        return calculateSize(true);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, master);
        failure = Misc.freeBestEffort(failure, build);
        Misc.free(relayed);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * The probing input takes the rows the probe reads, see {@link BatchHashProbe#demand}.
     */
    @Override
    public void demand(long rows) {
        if (probe != null) {
            probe.demand(rows);
        }
    }

    @Override
    public void finishRead() {
        master.finishRead();
        slave.finishRead();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return symbols.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return symbols.newSymbolTable(columnIndex);
    }

    /**
     * The next batch of the probing input, its columns where they sit in the join's output, after the step built.
     */
    @Override
    public @Nullable BatchView next() {
        if (!build.build()) {
            probe.stop();
            return null;
        }
        final BatchView batch = probe.next();
        if (batch == null) {
            return null;
        }
        assert batch.deferredProjection == null;
        final int offset = build.probeOffset();
        for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
            relayed.getColumn(offset + i).copyFrom(batch.getColumn(i));
        }
        relayed.passRows(batch);
        return relayed;
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        build.readEvidence(sink);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        failure = master.release(failure);
        failure = slave.release(failure);
        return hold.detach(failure);
    }

    /**
     * The access to the scan the probing input reads, when a tail of the output reads from its tail.
     */
    @Override
    public @Nullable ScanAccess scanAccess() {
        return build.canReadAhead() && probe != null ? probe.scanAccess() : null;
    }

    @Override
    public void stop() {
        master.stop();
        slave.stop();
    }

    long smallProbeSize() {
        return probe != null && !hasResidual && build.isSmallLocalBuild() ? probe.reportedSize() : -1;
    }

    private long calculateSize(boolean directCount) {
        if (build.hasKeys() || hasResidual || isOuterNullRead || build.getNullKeyMatch() != null) {
            return -1;
        }
        return cartesianSize(master.calculateSize(), slave.calculateSize(), isMasterPreserved, isSlavePreserved,
                directCount && master.reportedSize() >= 0 && slave.reportedSize() >= 0);
    }

    private void openAfterInputs(BatchOpen open) throws SqlException {
        final boolean isMasterBuilt = switch (buildSide) {
            case MASTER -> true;
            case SMALLER -> BuildSide.smaller(master.reportedSize(), slave.reportedSize(), BuildSide.SLAVE) == BuildSide.MASTER;
            default -> false;
        };
        build.orient(isMasterBuilt);
        probe = isMasterBuilt ? slave : master;
        for (int i = 0, n = relayed.getColumnCount(); i < n; i++) {
            relayed.getColumn(i).ofAbsent();
        }
        hold.attach(open.getExecutionContext());
        if (buildRowsGate != null) {
            build.build();
            buildRowsGate.hasRows = build.getBuildRowCount() > 0;
            master.beginOpen(open);
        }
    }

    /**
     * Whether the build input of an OUTER CROSS join holds rows in the current execution, the predicate of the gate of
     * the master side of the RIGHT or FULL join under it.
     */
    static final class BuildRowsGate extends BooleanFunction {
        private boolean hasRows;

        @Override
        public boolean getBool(Record rec) {
            return hasRows;
        }

        @Override
        public boolean isRuntimeConstant() {
            return true;
        }
    }
}
