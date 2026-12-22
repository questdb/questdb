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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.NullKeyMatch;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link HashBuild}, the build of a hash join step: the descriptor of its slave, the layout of its
 * keys, whose sink classes the plan compiled, and the facts of the step its probes read. Each execution builds the
 * slave, the key table, with as many partitions as the execution's drivers when the step's drivers can insert them,
 * and the build, wired to the driver segments of the table scans that feed it directly and to the progress the
 * builds of its segment wait for, and puts the build in its scope under {@link #getHandle()}, where the step's probes
 * find it. The build of a step that owns its master builds with that master, see {@link HashJoinDescriptor}.
 */
final class HashBuildDescriptor extends Described<HashBuild> {
    private final BuildSide buildSide;
    private final CairoConfiguration configuration;
    private final Handle<HashBuild> handle = new Handle<>("hash build");
    private final boolean isCounting;
    private final boolean isMarking;
    private final boolean isMasterMarked;
    private final boolean isNewestFirst;
    // what the build of a SEMI or ANTI step with keys keeps in a key set, or null for a key table
    private final @Nullable KeySetBuild keySet;
    private final @Nullable JoinKeys keys;
    private final JoinKind kind;
    private final @Nullable Handle<DriverSegment> masterBuild;
    private final RecordMetadata masterMetadata;
    private final @Nullable NullKeyMatch nullKeyMatch;
    private final @Nullable Handle<AsyncQueryProgressState> progress;
    private final PipelineDescriptor slave;
    private final @Nullable Handle<DriverSegment> slaveBuild;
    private final RecordMetadata slaveMetadata;
    private final ArrayColumnTypes valueTypes;

    /**
     * The build of {@code slave}, or of the input the execution chooses, see {@link HashBuild}, of a join of the rows of
     * {@code masterMetadata} by {@code keys}, or every pair without keys; {@code valueTypes}: the values of a key. Tasks
     * insert the key table's partitions, one per driver of the execution. {@code masterBuild} and {@code slaveBuild}:
     * the driver segments, by handle, whose drivers feed the build of the master or of the slave directly, or null.
     * {@code progress}: the progress, by handle, that the builds of the build's segment wait for, which the build
     * signals as it collects its first row, see {@link BatchHashBuilds}, or null for the build of a serial step.
     * {@code keySet}: what the build of a SEMI or ANTI step with keys keeps in a key set in place of a key table, see
     * {@link JoinStepRules#keySetBuild}, or null. Takes the descriptor of the slave.
     */
    HashBuildDescriptor(CairoConfiguration configuration, PipelineDescriptor slave, RecordMetadata masterMetadata, RecordMetadata slaveMetadata,
                        JoinKind kind, BuildSide buildSide, @Nullable JoinKeys keys, @Nullable KeySetBuild keySet, ArrayColumnTypes valueTypes,
                        boolean isNewestFirst, boolean isCounting, boolean isMarking, @Nullable NullKeyMatch nullKeyMatch, boolean isMasterMarked,
                        @Nullable Handle<DriverSegment> masterBuild, @Nullable Handle<DriverSegment> slaveBuild,
                        @Nullable Handle<AsyncQueryProgressState> progress) {
        assert (keys != null || masterBuild == null && slaveBuild == null) && (keySet != null) == (keys != null && kind.isFiltering());
        this.configuration = configuration;
        this.slave = slave;
        this.masterMetadata = masterMetadata;
        this.slaveMetadata = slaveMetadata;
        this.kind = kind;
        this.buildSide = buildSide;
        this.keys = keys;
        this.keySet = keySet;
        this.valueTypes = valueTypes;
        this.isNewestFirst = isNewestFirst;
        this.isCounting = isCounting;
        this.isMarking = isMarking;
        this.nullKeyMatch = nullKeyMatch;
        this.isMasterMarked = isMasterMarked;
        this.masterBuild = masterBuild;
        this.slaveBuild = slaveBuild;
        this.progress = progress;
    }

    /**
     * What EXPLAIN shows of the build: its labels over the input it builds.
     */
    ExplainNode explain() {
        return explainOver(slave.explain(), null);
    }

    @Override
    public void close() {
        Misc.free(slave);
    }

    /**
     * Whether the step keeps the order of the probing input, see {@link HashBuild#canReadAhead()}.
     */
    boolean canReadAhead() {
        return HashBuild.canReadAhead(kind, isMasterMarked, nullKeyMatch);
    }

    /**
     * The handle under which the execution finds the build its descriptor built.
     */
    Handle<HashBuild> getHandle() {
        return handle;
    }

    @Override
    HashBuild build(ExecutionScope scope, int driver) throws SqlException {
        return newBuild(scope, null);
    }

    /**
     * The build of the execution of {@code scope}, which the caller owns, over {@code master}, which the caller owns,
     * when its step owns one, or null.
     */
    HashBuild newBuild(ExecutionScope scope, @Nullable BatchPipeline master) throws SqlException {
        assert masterBuild == null || master != null;
        final BatchPipeline slaveInput = slave.instantiate(scope);
        HashKeyTable table = null;
        KeySetTable keySetTable = null;
        HashBuild build = null;
        try {
            if (keySet != null) {
                keySetTable = new KeySetTable(configuration, keys.getKeyTypes(), keySet, scope.getDriverCount());
            } else if (keys != null) {
                table = new HashKeyTable(configuration, keys.getKeyTypes(), valueTypes, scope.getDriverCount(), isNewestFirst, isCounting, isMarking);
            }
            final AsyncQueryProgressState signalled = progress != null ? scope.shared(progress, AsyncQueryProgressState::new) : null;
            build = new HashBuild(master, slaveInput, masterMetadata, slaveMetadata, kind, buildSide, keys, table, keySetTable, nullKeyMatch, isMasterMarked,
                    masterBuild != null ? scope.get(masterBuild) : null, slaveBuild != null ? scope.get(slaveBuild) : null,
                    signalled != null ? signalled::signalProgress : null);
            scope.put(handle, build);
            return build;
        } catch (Throwable th) {
            if (build != null) {
                // the build owns its slave and its table
                Misc.free(build, th);
            } else {
                Misc.free(table, th);
                Misc.free(keySetTable, th);
                Misc.free(slaveInput, th);
            }
            throw th;
        }
    }
}
