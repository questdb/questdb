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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.EmptySymbolMapReader;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.cast.CastToSymbolDictionary;
import io.questdb.griffin.engine.functions.cast.CastToSymbolTable;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public abstract class AbstractJoinCursor implements NoRandomAccessRecordCursor {
    protected final int columnSplit;
    protected final @Nullable CoalescedTagSpec tagSpec;
    private final @Nullable ObjList<CastToSymbolDictionary> dynamicSymbolDicts;
    private final @Nullable ObjList<CastToSymbolTable> dynamicSymbolTables;
    protected RecordCursor masterCursor;
    protected RecordCursor slaveCursor;

    public AbstractJoinCursor(int columnSplit) {
        this(columnSplit, null, false);
    }

    public AbstractJoinCursor(int columnSplit, @Nullable CoalescedTagSpec tagSpec) {
        this(columnSplit, tagSpec, false);
    }

    public AbstractJoinCursor(int columnSplit, @Nullable CoalescedTagSpec tagSpec, boolean isFullOuterJoin) {
        this.columnSplit = columnSplit;
        this.tagSpec = tagSpec;
        if (tagSpec != null && (isFullOuterJoin ? tagSpec.hasDynamicSymbolTags() : tagSpec.hasMasterStringTags())) {
            final int tagCount = tagSpec.getTagCount();
            this.dynamicSymbolDicts = new ObjList<>(tagCount);
            this.dynamicSymbolTables = new ObjList<>(tagCount);
            for (int t = 0; t < tagCount; t++) {
                final boolean needsDict = isFullOuterJoin
                        ? tagSpec.isDynamicSymbolTag(t)
                        : tagSpec.isSideString(t, true);
                if (needsDict) {
                    final CastToSymbolDictionary dict = new CastToSymbolDictionary(false);
                    this.dynamicSymbolDicts.add(dict);
                    this.dynamicSymbolTables.add(new CastToSymbolTable(dict));
                } else {
                    this.dynamicSymbolDicts.add(null);
                    this.dynamicSymbolTables.add(null);
                }
            }
        } else {
            this.dynamicSymbolDicts = null;
            this.dynamicSymbolTables = null;
        }
    }

    @Override
    public void close() {
        clearDynamicSymbolDicts();
        final RecordCursor master = masterCursor;
        masterCursor = null;
        final RecordCursor slave = slaveCursor;
        slaveCursor = null;
        Throwable failure = Misc.freeBestEffort(null, master);
        failure = Misc.freeBestEffort(failure, slave);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    @TestOnly
    public void collectFrameMemoryPools(ObjList<PageFrameMemoryPool> out) {
        masterCursor.collectFrameMemoryPools(out);
        slaveCursor.collectFrameMemoryPools(out);
    }

    @Override
    public void expectLimitedIteration() {
        // A join reads its master as it returns rows. A join that drops master rows reads more of them
        // than it returns: the cap limits how far the master's tasks run ahead, never the rows it returns.
        masterCursor.expectLimitedIteration();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        if (tagSpec != null && columnIndex >= tagSpec.getTagBase()) {
            return getCoalescedTagSymbolTable(columnIndex - tagSpec.getTagBase());
        }
        if (columnIndex < columnSplit) {
            return masterCursor.getSymbolTable(columnIndex);
        }
        return slaveCursor.getSymbolTable(columnIndex - columnSplit);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        if (tagSpec != null && columnIndex >= tagSpec.getTagBase()) {
            return newCoalescedTagSymbolTable(columnIndex - tagSpec.getTagBase());
        }
        if (columnIndex < columnSplit) {
            return masterCursor.newSymbolTable(columnIndex);
        }
        return slaveCursor.newSymbolTable(columnIndex - columnSplit);
    }

    private static boolean isEmptySymbolTable(@Nullable SymbolTable st) {
        if (st == null || st == EmptySymbolMapReader.INSTANCE) {
            return true;
        }
        if (st instanceof SymbolFunction sf) {
            return sf.getStaticSymbolTable() == EmptySymbolMapReader.INSTANCE;
        }
        return false;
    }

    protected final void clearDynamicSymbolDicts() {
        if (dynamicSymbolDicts != null) {
            for (int i = 0, n = dynamicSymbolDicts.size(); i < n; i++) {
                final CastToSymbolDictionary dict = dynamicSymbolDicts.getQuick(i);
                if (dict != null) {
                    dict.clear();
                }
            }
        }
    }

    protected final SymbolTable getCoalescedTagSymbolTable(int tagIndex) {
        assert tagSpec != null;
        if (dynamicSymbolTables != null) {
            final CastToSymbolTable dyn = dynamicSymbolTables.getQuick(tagIndex);
            if (dyn != null) {
                return dyn;
            }
        }
        final SymbolTable st = getSymbolTable(tagSpec.getMasterCol(tagIndex));
        return isEmptySymbolTable(st) && !tagSpec.isSideString(tagIndex, false)
                ? getSymbolTable(columnSplit + tagSpec.getSlaveCol(tagIndex))
                : st;
    }

    protected final @Nullable ObjList<CastToSymbolDictionary> getDynamicSymbolDicts() {
        return dynamicSymbolDicts;
    }

    protected final void initDynamicSymbolDicts(SqlExecutionContext executionContext) {
        if (dynamicSymbolDicts != null) {
            for (int i = 0, n = dynamicSymbolDicts.size(); i < n; i++) {
                final CastToSymbolDictionary dict = dynamicSymbolDicts.getQuick(i);
                if (dict != null) {
                    dict.clear();
                    dict.init(executionContext);
                }
            }
        }
    }

    protected final SymbolTable newCoalescedTagSymbolTable(int tagIndex) {
        assert tagSpec != null;
        if (dynamicSymbolDicts != null) {
            final CastToSymbolDictionary dict = dynamicSymbolDicts.getQuick(tagIndex);
            if (dict != null) {
                return new CastToSymbolTable(dict);
            }
        }
        final SymbolTable st = newSymbolTable(tagSpec.getMasterCol(tagIndex));
        if (isEmptySymbolTable(st) && !tagSpec.isSideString(tagIndex, false)) {
            Misc.freeIfCloseable(st);
            return newSymbolTable(columnSplit + tagSpec.getSlaveCol(tagIndex));
        }
        return st;
    }
}
