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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

/**
 * Keeps the greatest row id per key in the only value of a parallel LATEST ON map. A row id grows with the
 * index of its page frame and with the row within the frame, and the frames of a forward scan come in
 * ascending timestamp order, so the greatest row id is the latest row of the key, and among the rows with
 * the same timestamp the last one, the row the backward scan of the serial LATEST ON picks. The workers
 * reduce the frames in any order, so a row only replaces the stored one when it comes later.
 */
public final class LatestByRowIdUpdater implements GroupByFunctionsUpdater {
    public static final LatestByRowIdUpdater INSTANCE = new LatestByRowIdUpdater();
    public static final int ROW_ID_VALUE_INDEX = 0;

    private LatestByRowIdUpdater() {
    }

    @Override
    public void merge(MapValue destValue, MapValue srcValue) {
        final long srcRowId = srcValue.getLong(ROW_ID_VALUE_INDEX);
        if (Long.compareUnsigned(srcRowId, destValue.getLong(ROW_ID_VALUE_INDEX)) > 0) {
            destValue.putLong(ROW_ID_VALUE_INDEX, srcRowId);
        }
    }

    /**
     * Unsupported: the updater keeps the row id itself, so there are no functions to update. Only the generated
     * updaters of {@link io.questdb.griffin.engine.groupby.GroupByFunctionsUpdaterFactory} take functions.
     */
    @Override
    public void setFunctions(ObjList<GroupByFunction> groupByFunctions) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void updateEmpty(MapValue value) {
        value.putLong(ROW_ID_VALUE_INDEX, Numbers.LONG_NULL);
    }

    @Override
    public void updateExisting(MapValue value, Record record, long rowId) {
        if (Long.compareUnsigned(rowId, value.getLong(ROW_ID_VALUE_INDEX)) > 0) {
            value.putLong(ROW_ID_VALUE_INDEX, rowId);
        }
    }

    @Override
    public void updateNew(MapValue value, Record record, long rowId) {
        value.putLong(ROW_ID_VALUE_INDEX, rowId);
    }

    @Override
    public void updateRetained(MapValue value, Record record, long rowId) {
        value.putLong(ROW_ID_VALUE_INDEX, rowId);
    }
}
