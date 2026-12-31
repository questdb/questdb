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

package io.questdb.griffin.engine.groupby;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.VirtualRecordNoRowid;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.CommonUtils;

public abstract class AbstractVirtualRecordSampleByCursor extends AbstractNoRecordSampleByCursor {
    protected final VirtualRecord record;

    public AbstractVirtualRecordSampleByCursor(
            CairoConfiguration configuration,
            ObjList<Function> recordFunctions,
            int timestampIndex, // index of timestamp column in base cursor
            int timestampType,
            TimestampSampler timestampSampler,
            ObjList<GroupByFunction> groupByFunctions,
            GroupByFunctionsUpdater groupByFunctionsUpdater,
            Function timezoneNameFunc,
            int timezoneNameFuncPos,
            Function offsetFunc,
            int offsetFuncPos,
            Function sampleFromFunc,
            int sampleFromFuncPos,
            Function sampleToFunc,
            int sampleToFuncPos,
            char samplingIntervalUnit
    ) {
        super(
                configuration,
                recordFunctions,
                timestampIndex,
                timestampType,
                timestampSampler,
                groupByFunctions,
                groupByFunctionsUpdater,
                timezoneNameFunc,
                timezoneNameFuncPos,
                offsetFunc,
                offsetFuncPos,
                sampleFromFunc,
                sampleFromFuncPos,
                sampleToFunc,
                sampleToFuncPos,
                samplingIntervalUnit
        );
        this.record = new VirtualRecordNoRowid(recordFunctions);
        for (int i = 0, n = recordFunctions.size(); i < n; i++) {
            Function f = recordFunctions.getQuick(i);
            if (f == null) {
                recordFunctions.setQuick(i, new TimestampFunc(timestampType));
            }
        }
    }

    @Override
    public Record getRecord() {
        return record;
    }

    /**
     * Returns a record that reads the current row through this cursor's functions or,
     * once active B, through gap-row functions over the same row: per column, the
     * function of column {@code gapColumns[col]}, or {@code gapConstants[col]} where
     * that is -1.
     */
    public SampleByFillRecord newFillRecord(IntList gapColumns, ObjList<Function> gapConstants) {
        final ObjList<Function> gapFunctions = new ObjList<>(gapColumns.size());
        for (int col = 0, n = gapColumns.size(); col < n; col++) {
            final int srcCol = gapColumns.getQuick(col);
            gapFunctions.add(srcCol >= 0 ? recordFunctions.getQuick(srcCol) : gapConstants.getQuick(col));
        }
        final SampleByFillRecord fillRecord = new SampleByFillRecord(recordFunctions, gapFunctions);
        fillRecord.of(record.getBaseRecord());
        return fillRecord;
    }

    public void setGapTimestamp(long timestamp) {
        sampleLocalEpoch = CommonUtils.shiftWithinRange(timestamp, tzOffset);
    }
}
