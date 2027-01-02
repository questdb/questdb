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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.scan.KeySubquery;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.ListedSymbolKeyFunction;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The keys a LATEST ON can find in a table it reads newest first; once it has found that many, no older row can add
 * one. Over SYMBOL keys the count is the product over the keys of their symbols, plus NULL where the symbol table's
 * null flag is set, each capped by the values the residual admits. Requested keys count the listed symbols the
 * snapshot has, a listed NULL only under the null flag and a NULL a sub-query returns always, as legacy counts them;
 * excluded keys leave every other symbol. The count is unbounded for any other key, and when it comes to zero other
 * than for requested keys, so that a symbol table whose null flag is missing still yields its NULL group.
 */
final class LatestByKeys implements QuietCloseable {
    private final @Nullable IntList caps;
    private final IntList columns;
    private final boolean isExcluded;
    private final IntHashSet listedKeys = new IntHashSet();
    private final @Nullable ObjList<Function> listedValues;
    private final @Nullable KeySubquery keySubquery;
    private long count;

    /**
     * {@code caps}: the values the residual admits for each key column of {@code columns}, all SYMBOL, or null.
     * {@code listedValues}: the keys of the single key column that the scan requests, or with {@code isExcluded}
     * excludes, or null.
     */
    LatestByKeys(IntList columns, @Nullable IntList caps, @Nullable ObjList<Function> listedValues, @Nullable KeySubquery keySubquery,
                 boolean isExcluded) {
        assert listedValues == null && keySubquery == null || columns.size() == 1 && caps == null;
        assert keySubquery == null || listedValues == null && !isExcluded;
        this.columns = columns;
        this.caps = caps;
        this.listedValues = listedValues;
        this.keySubquery = keySubquery;
        this.isExcluded = isExcluded;
    }

    @Override
    public void close() {
        Misc.freeObjList(listedValues);
        Misc.free(keySubquery);
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        if (listedValues != null) {
            failure = Function.cursorClosed(failure, listedValues);
        }
        return failure;
    }

    /**
     * The count of keys, or {@link Long#MAX_VALUE} when unbounded.
     */
    long getCount() {
        return count;
    }

    /**
     * The keys of the symbols that the scan requests, or excludes, or null when every row qualifies.
     */
    @Nullable IntHashSet getListedKeys() {
        return listedValues != null || keySubquery != null ? listedKeys : null;
    }

    /**
     * Whether the listed keys are those that the scan excludes.
     */
    boolean isExcluded() {
        return isExcluded;
    }

    void open(SymbolTableSource input, SqlExecutionContext executionContext) throws SqlException {
        count = Long.MAX_VALUE;
        if (listedValues != null || keySubquery != null) {
            // a table's symbol tables are static
            final StaticSymbolTable symbols = (StaticSymbolTable) input.getSymbolTable(columns.getQuick(0));
            listedKeys.clear();
            if (listedValues != null) {
                for (int i = 0, n = listedValues.size(); i < n; i++) {
                    final Function value = listedValues.getQuick(i);
                    value.init(input, executionContext);
                    addListedKey(symbols, value);
                }
            } else {
                addSubqueryKeys(symbols, executionContext);
            }
            if (isExcluded) {
                final int nullCount = symbols.containsNullValue() || listedKeys.contains(SymbolTable.VALUE_IS_NULL) ? 1 : 0;
                setUnlessZero(symbols.getSymbolCount() + nullCount - listedKeys.size());
            } else {
                count = listedKeys.size();
            }
        } else if (caps != null) {
            long product = 1;
            for (int i = 0, n = columns.size(); i < n; i++) {
                final StaticSymbolTable symbols = (StaticSymbolTable) input.getSymbolTable(columns.getQuick(i));
                final int values = Math.min(caps.getQuick(i), symbols.getSymbolCount() + (symbols.containsNullValue() ? 1 : 0));
                try {
                    product = Math.multiplyExact(product, values);
                } catch (ArithmeticException e) {
                    return;
                }
            }
            setUnlessZero(product);
        }
    }

    private void addListedKey(StaticSymbolTable symbols, Function value) {
        final int key = ListedSymbolKeyFunction.keyOf(symbols, value, SymbolTable.VALUE_NOT_FOUND);
        if (key != SymbolTable.VALUE_NOT_FOUND && (isExcluded || key != SymbolTable.VALUE_IS_NULL || symbols.containsNullValue())) {
            listedKeys.add(key);
        }
    }

    private void addSubqueryKey(StaticSymbolTable symbols, @Nullable CharSequence value) {
        final int key = symbols.keyOf(value);
        if (key != SymbolTable.VALUE_NOT_FOUND) {
            listedKeys.add(key);
        }
    }

    private void addSubqueryKeys(StaticSymbolTable symbols, SqlExecutionContext executionContext) throws SqlException {
        assert keySubquery != null;
        keySubquery.open(executionContext);
        try {
            while (keySubquery.next()) {
                addSubqueryKey(symbols, keySubquery.value());
            }
        } finally {
            keySubquery.release();
        }
    }

    private void setUnlessZero(long count) {
        if (count != 0) {
            this.count = count;
        }
    }

    /**
     * Whether the keys come from a sub-query whose open can wait for WAL progress, see {@link KeySubquery#waitsAtOpen}.
     */
    boolean waitsAtOpen() {
        return keySubquery != null && keySubquery.waitsAtOpen();
    }

}
