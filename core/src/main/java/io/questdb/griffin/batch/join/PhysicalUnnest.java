/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.MemoryTurns;
import io.questdb.griffin.batch.expr.InputProjection;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeUnnest;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8String;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchUnnest} step: the columns of its input that have the lists, and what their elements
 * are.
 */
public final class PhysicalUnnest extends PhysicalOperator<BatchOperator> {
    private final int columnCount;
    // the turns of the drivers at the memory for JSON documents, or null for arrays alone
    private final @Nullable Handle<MemoryTurns> documentTurns;
    private final boolean hasOrdinality;
    // by list: the names of the fields of a JSON array as its objects spell them, null for an array
    private final ObjList<@Nullable ObjList<Utf8String>> jsonNames = new ObjList<>();
    private final ObjList<IntList> jsonTypes;
    // by list
    private final IntList listColumns = new IntList();
    private final IntList listTypes = new IntList();
    private final int maxJsonValueSize;
    private final int passedCount;
    private final InputProjection values;

    /**
     * The expansion of rows with {@code passedCount} columns, which it passes on, by the lists of {@code spec}, which
     * {@code values} computes, or finds in the rows. {@code turns}: those of the drivers at the memory for JSON documents.
     */
    public PhysicalUnnest(UnnestSpec spec, InputProjection values, int passedCount, int maxJsonValueSize, Handle<MemoryTurns> turns) {
        super(BatchTraits.expandingRows().evaluation(BatchTraits.Evaluation.FROM_TAIL).demandTransparent());
        this.values = values;
        this.passedCount = passedCount;
        this.columnCount = passedCount + spec.getOutput().getColumnCount();
        this.jsonTypes = spec.getJsonColumnTypes();
        this.hasOrdinality = spec.hasOrdinality();
        this.maxJsonValueSize = maxJsonValueSize;
        boolean hasJson = false;
        for (int i = 0, n = spec.getExpressions().size(); i < n; i++) {
            final BoundExpression expression = spec.getExpressions().getQuick(i);
            final ObjList<CharSequence> names = spec.getJsonColumnNames().getQuick(i);
            final int type = names != null ? ColumnType.VARCHAR : expression.getDataType();
            listColumns.add(values.columnOf(expression, type, "list"));
            listTypes.add(type);
            jsonNames.add(names != null ? toKeys(names) : null);
            hasJson |= names != null;
        }
        if (hasJson) {
            NativeExpressions.linkJson();
        }
        documentTurns = hasJson ? turns : null;
    }

    @Override
    protected BatchUnnest build(ExecutionScope scope, int driver) throws SqlException {
        final MemoryTurns turns = documentTurns != null ? scope.shared(documentTurns, MemoryTurns::new) : null;
        return new BatchUnnest(this, values.getMetadata(), turns, scope.getDriverMemory());
    }

    /**
     * A kernel for one execution of a driver, which takes its memory from {@code allocator}.
     */
    long createKernel(long allocator) {
        return NativeUnnest.create(passedCount, listColumns, listTypes, jsonNames, jsonTypes, maxJsonValueSize, hasOrdinality, allocator);
    }

    int getColumnCount() {
        return columnCount;
    }

    /**
     * The columns of the input that the output has, the first ones.
     */
    int getPassedCount() {
        return passedCount;
    }

    /**
     * The keys of the objects: a name with dots of its own has quotes in the query, which the key has not.
     */
    private static ObjList<Utf8String> toKeys(ObjList<CharSequence> names) {
        final ObjList<Utf8String> keys = new ObjList<>(names.size());
        for (int i = 0, n = names.size(); i < n; i++) {
            keys.add(new Utf8String(SqlUtil.toColumnName(names.getQuick(i))));
        }
        return keys;
    }
}
