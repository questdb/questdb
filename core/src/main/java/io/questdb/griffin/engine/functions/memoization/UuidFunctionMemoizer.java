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

package io.questdb.griffin.engine.functions.memoization;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.UuidFunction;

public final class UuidFunctionMemoizer extends UuidFunction implements MemoizerFunction {
    private final Function fn;
    private long hi;
    private long lo;
    private Record memoRec;
    private boolean validValue;

    public UuidFunctionMemoizer(Function fn) {
        this.fn = fn;
    }

    @Override
    public void clearMemo() {
        validValue = false;
    }

    @Override
    public Function getArg() {
        return fn;
    }

    @Override
    public long getLong128Hi(Record rec) {
        if (rec != memoRec) {
            clearMemo();
            memoRec = rec;
        }
        if (!validValue) {
            lo = fn.getLong128Lo(rec);
            hi = fn.getLong128Hi(rec);
            validValue = true;
        }
        return hi;
    }

    @Override
    public long getLong128Lo(Record rec) {
        if (rec != memoRec) {
            clearMemo();
            memoRec = rec;
        }
        if (!validValue) {
            lo = fn.getLong128Lo(rec);
            hi = fn.getLong128Hi(rec);
            validValue = true;
        }
        return lo;
    }

    @Override
    public String getName() {
        return "memoize";
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        MemoizerFunction.super.init(symbolTableSource, executionContext);
    }

    @Override
    public boolean isThreadSafe() {
        return false;
    }

    @Override
    public boolean supportsRandomAccess() {
        return fn.supportsRandomAccess();
    }
}
