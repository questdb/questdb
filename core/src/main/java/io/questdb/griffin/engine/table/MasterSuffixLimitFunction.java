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

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The LIMIT count the master scan of a join applies, which the negative LIMIT over the join controls through
 * {@link MasterSuffixRows}: the negative count of the last joined rows the bounds of the LIMIT read, see
 * {@link LimitBounds.Values#getLastRowCount}, when the LIMIT can hold that many rows, else NULL, all master rows.
 */
public final class MasterSuffixLimitFunction extends LongFunction implements MultiArgFunction {
    private final ObjList<Function> bounds = new ObjList<>(2);
    private final int position;
    private final MasterSuffixRows rows;
    private final LimitBounds.Values values = new LimitBounds.Values();

    /**
     * {@code position}: the position of the LIMIT in the query text, see {@link LimitBounds}.
     */
    public MasterSuffixLimitFunction(Function lo, @Nullable Function hi, int position, MasterSuffixRows rows) {
        this.position = position;
        this.rows = rows;
        bounds.add(lo);
        if (hi != null) {
            bounds.add(hi);
        }
    }

    @Override
    public ObjList<Function> args() {
        return bounds;
    }

    @Override
    public long getLong(Record rec) {
        final long lastRowCount = values.getLastRowCount();
        return rows.isWithinCapacity(lastRowCount) ? -lastRowCount : Numbers.LONG_NULL;
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        MultiArgFunction.super.init(symbolTableSource, executionContext);
        final boolean hasHi = bounds.size() > 1;
        values.of(bounds.getQuick(0).getLong(null), hasHi ? bounds.getQuick(1).getLong(null) : 0, hasHi, position);
    }

    MasterSuffixRows getRows() {
        return rows;
    }
}
