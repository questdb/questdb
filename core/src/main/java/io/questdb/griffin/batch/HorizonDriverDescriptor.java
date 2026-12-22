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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The description of a {@link BatchHorizonDriver}, the horizon join of the rows one driver of a parallel horizon join
 * reads: the offsets of its horizons and, for each slave table, its scan and keys. The drivers of an execution share
 * the time frames of each table, by handle: the first driver the execution builds builds each table's frames, from its
 * scan, see {@link ExecutionScope#shared}; the inputs own the frames, and the first to close frees them.
 */
final class HorizonDriverDescriptor extends OperatorDescriptor<BatchHorizonDriver> {
    private final CairoConfiguration configuration;
    // per slave table: its time frames, by handle, and its keys, null for none
    private final ObjList<Handle<FrameTable>> frames;
    private final ObjList<JoinKeys> keys;
    private final RecordMetadata masterMetadata;
    private final int masterTimestampType;
    private final LongList offsets;
    private final ObjList<JoinScan> scans;

    /**
     * The join of the rows of {@code masterMetadata} at each of {@code offsets} to the tables of {@code scans}, by
     * {@code keys}, an entry per table, or by time alone where an entry is null. Takes the scans.
     */
    HorizonDriverDescriptor(CairoConfiguration configuration, RecordMetadata masterMetadata, int masterTimestampType, LongList offsets,
                            ObjList<JoinScan> scans, ObjList<JoinKeys> keys) {
        super(BatchTraits.BLOCKING);
        assert scans.size() == keys.size();
        this.configuration = configuration;
        this.masterMetadata = masterMetadata;
        this.masterTimestampType = masterTimestampType;
        this.offsets = offsets;
        this.scans = scans;
        this.keys = keys;
        this.frames = new ObjList<>(scans.size());
        for (int i = 0, n = scans.size(); i < n; i++) {
            frames.add(new Handle<>("time frames of a horizon join slave table"));
        }
    }

    /**
     * What EXPLAIN shows of the drivers' join: its labels over {@code input}, the master, then the scan of each slave.
     */
    @Override
    ExplainNode explain(ExplainNode input, int workers) {
        final ObjList<ExplainNode> shown = new ObjList<>(scans.size() + 1);
        shown.add(input);
        for (int i = 0, n = scans.size(); i < n; i++) {
            shown.add(scans.getQuick(i).explain());
        }
        return explainOver(shown, workers);
    }

    @Override
    public void close() {
        Misc.freeObjList(scans);
    }

    @Override
    BatchHorizonDriver build(ExecutionScope scope, int driver) throws SqlException {
        final ObjList<BatchHorizonJoin.Input> inputs = new ObjList<>(scans.size());
        try {
            for (int i = 0, n = scans.size(); i < n; i++) {
                final JoinScan scan = scans.getQuick(i);
                final FrameTable table = scope.shared(frames.getQuick(i), () -> new FrameTable(scan.instantiate(scope)));
                final JoinKeys tableKeys = keys.getQuick(i);
                // the input takes the table, which it frees when it fails to build
                inputs.add(new HorizonFrameInput(configuration, table, masterTimestampType, tableKeys != null ? tableKeys.getLayout() : null,
                        JoinKeys.newMasterSink(tableKeys), JoinKeys.newSlaveSink(tableKeys)));
            }
            return new BatchHorizonDriver(masterMetadata, offsets, inputs);
        } catch (Throwable th) {
            Misc.freeObjList(inputs, th);
            throw th;
        }
    }
}
