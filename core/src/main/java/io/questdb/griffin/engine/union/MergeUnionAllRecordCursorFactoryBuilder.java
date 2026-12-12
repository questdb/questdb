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

package io.questdb.griffin.engine.union;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * Flattens compatible binary merge factories into one N-way owner. When set type widening changes
 * the result metadata, it rebuilds every leaf's cast directly against the final metadata instead of
 * retaining a cast-bearing merge layer.
 */
public final class MergeUnionAllRecordCursorFactoryBuilder {

    private MergeUnionAllRecordCursorFactoryBuilder() {
    }

    /**
     * Builds the N-way merge of the two operands. The builder owns the operands and their cast functions from entry:
     * the result owns them, or the builder frees each of them once before it rethrows.
     */
    public static MergeUnionAllRecordCursorFactory build(
            RecordMetadata metadata,
            RecordCursorFactory factoryA,
            int positionA,
            RecordCursorFactory factoryB,
            int positionB,
            ObjList<Function> castFunctionsA,
            ObjList<Function> castFunctionsB,
            boolean isAscending,
            CastFunctionFactory castFunctionFactory,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final OperandState operandsA;
        try {
            operandsA = take(factoryA, positionA, castFunctionsA, metadata, castFunctionFactory, executionContext);
        } catch (Throwable th) {
            Misc.free(factoryB, th);
            Misc.freeObjList(castFunctionsB, th);
            throw th;
        }
        final OperandState operandsB;
        try {
            operandsB = take(factoryB, positionB, castFunctionsB, metadata, castFunctionFactory, executionContext);
        } catch (Throwable th) {
            close(operandsA, th);
            throw th;
        }
        try {
            // reserve the capacity first, so that moving the operands of B over allocates nothing and cannot fail
            // with each operand in both lists
            final int count = operandsA.factories.size() + operandsB.factories.size();
            operandsA.factories.checkCapacity(count);
            operandsA.positions.checkCapacity(count);
            operandsA.castFunctions.checkCapacity(count);
            operandsA.factories.addAll(operandsB.factories);
            operandsA.positions.addAll(operandsB.positions);
            operandsA.castFunctions.addAll(operandsB.castFunctions);
            operandsB.factories.clear();
            operandsB.positions.clear();
            operandsB.castFunctions.clear();
            return new MergeUnionAllRecordCursorFactory(
                    metadata,
                    operandsA.factories,
                    operandsA.positions,
                    operandsA.castFunctions,
                    metadata.getTimestampIndex(),
                    isAscending
            );
        } catch (Throwable th) {
            close(operandsA, th);
            close(operandsB, th);
            throw th;
        }
    }

    private static void close(OperandState state, Throwable primary) {
        Misc.freeObjList(state.factories, primary);
        for (int i = 0, n = state.castFunctions.size(); i < n; i++) {
            Misc.freeObjList(state.castFunctions.getQuick(i), primary);
        }
    }

    private static boolean hasSameColumnTypes(RecordMetadata a, RecordMetadata b) {
        final int columnCount = a.getColumnCount();
        if (columnCount != b.getColumnCount()) {
            return false;
        }
        for (int i = 0; i < columnCount; i++) {
            if (a.getColumnType(i) != b.getColumnType(i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The operands of {@code factory}: the branches of a merge it flattens, with their casts rebuilt against
     * {@code targetMetadata} when the merge's column types differ from it, or {@code factory} itself with
     * {@code edgeCastFunctions}. take() owns {@code factory} and {@code edgeCastFunctions} from entry: the operand state
     * it returns owns what it keeps, and take() frees the rest, and everything before it rethrows.
     */
    private static OperandState take(
            RecordCursorFactory factory,
            int position,
            ObjList<Function> edgeCastFunctions,
            RecordMetadata targetMetadata,
            CastFunctionFactory castFunctionFactory,
            SqlExecutionContext executionContext
    ) throws SqlException {
        try {
            if (factory instanceof UnionSymbolCastRecordCursorFactory symbolCastFactory
                    && symbolCastFactory.getBaseFactory() instanceof MergeUnionAllRecordCursorFactory) {
                factory = symbolCastFactory.detachBase();
                Misc.free(symbolCastFactory);
            }
            if (factory instanceof MergeUnionAllRecordCursorFactory mergeFactory) {
                final RecordMetadata sourceMetadata = mergeFactory.getMetadata();
                final OperandState state = mergeFactory.detachOperands();
                try {
                    factory = null;
                    Misc.free(mergeFactory);
                    if (!hasSameColumnTypes(sourceMetadata, targetMetadata)) {
                        for (int i = 0, n = state.factories.size(); i < n; i++) {
                            final ObjList<Function> castFunctions = state.castFunctions.getQuick(i);
                            state.castFunctions.setQuick(i, null);
                            Misc.freeObjList(castFunctions);
                            state.castFunctions.setQuick(i, castFunctionFactory.generate(
                                    executionContext,
                                    targetMetadata,
                                    state.factories.getQuick(i).getMetadata(),
                                    state.positions.getQuick(i)
                            ));
                        }
                    }
                    final ObjList<Function> unusedCastFunctions = edgeCastFunctions;
                    edgeCastFunctions = null;
                    Misc.freeObjList(unusedCastFunctions);
                    return state;
                } catch (Throwable th) {
                    close(state, th);
                    throw th;
                }
            }
            final OperandState state = new OperandState();
            state.factories.add(factory);
            state.positions.add(position);
            state.castFunctions.add(edgeCastFunctions);
            return state;
        } catch (Throwable th) {
            Misc.free(factory, th);
            Misc.freeObjList(edgeCastFunctions, th);
            throw th;
        }
    }

    @FunctionalInterface
    public interface CastFunctionFactory {
        ObjList<Function> generate(
                SqlExecutionContext executionContext,
                RecordMetadata toMetadata,
                RecordMetadata fromMetadata,
                int modelPosition
        ) throws SqlException;
    }

    static final class OperandState {
        final ObjList<ObjList<Function>> castFunctions;
        final ObjList<RecordCursorFactory> factories;
        final IntList positions;

        OperandState() {
            this(new ObjList<>(), new IntList(), new ObjList<>());
        }

        OperandState(
                ObjList<RecordCursorFactory> factories,
                IntList positions,
                ObjList<ObjList<Function>> castFunctions
        ) {
            this.factories = factories;
            this.positions = positions;
            this.castFunctions = castFunctions;
        }
    }
}
