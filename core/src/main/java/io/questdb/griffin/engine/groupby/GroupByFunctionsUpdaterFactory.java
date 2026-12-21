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

import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.ObjList;
import io.questdb.std.ex.BytecodeException;
import org.jetbrains.annotations.NotNull;

public class GroupByFunctionsUpdaterFactory {
    private static final int FIELD_POOL_OFFSET = 3;
    private static final Log LOG = LogFactory.getLog(GroupByFunctionsUpdaterFactory.class);

    private GroupByFunctionsUpdaterFactory() {
    }

    /**
     * Always generates anonymous GroupByFunctionsUpdater implementation class. Kept public for benchmarking purposes,
     * otherwise use {@link #getInstanceClass(BytecodeAssembler, int)}.
     */
    public static Class<? extends GroupByFunctionsUpdater> generateInstanceClass(@NotNull BytecodeAssembler asm, int functionCount) {
        asm.init(GroupByFunctionsUpdater.class);
        asm.setupPool();
        final int thisClassIndex = asm.poolClass(asm.poolUtf8("io/questdb/griffin/engine/groupby/GroupByFunctionsUpdaterAsm"));
        final int superclassIndex = asm.poolClass(Object.class);
        int interfaceClassIndex = asm.poolClass(GroupByFunctionsUpdater.class);

        final int superIndex = asm.poolMethod(superclassIndex, "<init>", "()V");
        final int typeIndex = asm.poolUtf8("Lio/questdb/griffin/engine/functions/GroupByFunction;");

        int firstFieldNameIndex = 0;
        int firstFieldIndex = 0;
        for (int i = 0; i < functionCount; i++) {
            // if you change pool calls then you will likely need to change the FIELD_POOL_OFFSET constant
            int fieldNameIndex = asm.poolUtf8().putAscii("f").put(i).$();
            int nameAndType = asm.poolNameAndType(fieldNameIndex, typeIndex);
            int fieldIndex = asm.poolField(thisClassIndex, nameAndType);
            if (i == 0) {
                firstFieldNameIndex = fieldNameIndex;
                firstFieldIndex = fieldIndex;
            }
        }

        final int computeFirstIndex = asm.poolInterfaceMethod(GroupByFunction.class, "computeFirst", "(Lio/questdb/cairo/map/MapValue;Lio/questdb/cairo/sql/Record;J)V");
        final int computeNextIndex = asm.poolInterfaceMethod(GroupByFunction.class, "computeNext", "(Lio/questdb/cairo/map/MapValue;Lio/questdb/cairo/sql/Record;J)V");
        final int recomputeFirstIndex = asm.poolInterfaceMethod(GroupByFunction.class, "recomputeFirst", "(Lio/questdb/cairo/map/MapValue;Lio/questdb/cairo/sql/Record;J)V");
        final int setEmptyIndex = asm.poolInterfaceMethod(GroupByFunction.class, "setEmpty", "(Lio/questdb/cairo/map/MapValue;)V");
        final int mergeFunctionIndex = asm.poolInterfaceMethod(GroupByFunction.class, "merge", "(Lio/questdb/cairo/map/MapValue;Lio/questdb/cairo/map/MapValue;)V");

        final int updateNewIndex = asm.poolUtf8("updateNew");
        final int updateNewSigIndex = asm.poolUtf8("(Lio/questdb/cairo/map/MapValue;Lio/questdb/cairo/sql/Record;J)V");
        final int updateExistingIndex = asm.poolUtf8("updateExisting");
        final int updateExistingSigIndex = asm.poolUtf8("(Lio/questdb/cairo/map/MapValue;Lio/questdb/cairo/sql/Record;J)V");
        final int updateRetainedIndex = asm.poolUtf8("updateRetained");
        final int updateRetainedSigIndex = asm.poolUtf8("(Lio/questdb/cairo/map/MapValue;Lio/questdb/cairo/sql/Record;J)V");
        final int updateEmptyIndex = asm.poolUtf8("updateEmpty");
        final int updateEmptySigIndex = asm.poolUtf8("(Lio/questdb/cairo/map/MapValue;)V");
        final int setFunctionsIndex = asm.poolUtf8("setFunctions");
        final int setFunctionsSigIndex = asm.poolUtf8("(Lio/questdb/std/ObjList;)V");
        final int mergeIndex = asm.poolUtf8("merge");
        final int mergeSigIndex = asm.poolUtf8("(Lio/questdb/cairo/map/MapValue;Lio/questdb/cairo/map/MapValue;)V");

        final int getIndex = asm.poolMethod(ObjList.class, "get", "(I)Ljava/lang/Object;");
        final int stackMapTableIndex = asm.poolUtf8("StackMapTable");
        final int throwableClassIndex = asm.poolClass(Throwable.class);
        final int updateEmptyMethodIndex = asm.poolMethod(thisClassIndex, asm.poolNameAndType(updateEmptyIndex, updateEmptySigIndex));

        asm.finishPool();

        asm.defineClass(thisClassIndex, superclassIndex);
        asm.interfaceCount(1);
        asm.putShort(interfaceClassIndex);
        asm.fieldCount(functionCount);
        for (int i = 0; i < functionCount; i++) {
            asm.defineField(firstFieldNameIndex + (i * FIELD_POOL_OFFSET), typeIndex);
        }
        asm.methodCount(7);
        asm.defineDefaultConstructor(superIndex);

        generateUpdateNew(
                asm,
                functionCount,
                firstFieldIndex,
                computeFirstIndex,
                updateEmptyMethodIndex,
                stackMapTableIndex,
                throwableClassIndex,
                updateNewIndex,
                updateNewSigIndex
        );
        generateUpdateEach(asm, functionCount, firstFieldIndex, computeNextIndex, updateExistingIndex, updateExistingSigIndex);
        generateUpdateEach(asm, functionCount, firstFieldIndex, recomputeFirstIndex, updateRetainedIndex, updateRetainedSigIndex);
        generateUpdateEmpty(asm, functionCount, firstFieldIndex, setEmptyIndex, updateEmptyIndex, updateEmptySigIndex);
        generateSetFunctions(asm, functionCount, firstFieldIndex, setFunctionsIndex, setFunctionsSigIndex, getIndex);
        generateMerge(asm, functionCount, firstFieldIndex, mergeFunctionIndex, mergeIndex, mergeSigIndex);

        // class attribute count
        asm.putShort(0);

        return asm.loadClass();
    }

    /**
     * Creates an instance of a record sink class previously generated via the
     * {@link #getInstanceClass(BytecodeAssembler, int)} method.
     */
    public static GroupByFunctionsUpdater getInstance(
            @NotNull Class<? extends GroupByFunctionsUpdater> clazz,
            @NotNull ObjList<GroupByFunction> groupByFunctions
    ) {
        try {
            final GroupByFunctionsUpdater updater = clazz.getDeclaredConstructor().newInstance();
            updater.setFunctions(groupByFunctions);
            return updater;
        } catch (Exception e) {
            LOG.critical().$("could not create an instance of GroupByFunctionsUpdater, cause: ").$(e).$();
            throw BytecodeException.INSTANCE;
        }
    }

    /**
     * Creates a GroupByFunctionUpdater instance capturing the provided group by functions.
     * The generated class will have fields GroupByFunction f0, GroupByFunction f1, GroupByFunction f2 ... GroupByFunction fn
     * for each group by function from the provided list.
     * <p>
     * The generated class will have the following methods:
     * <ul>
     * <li>updateNew(MapValue value, Record record, long rowId) - calls f0, f1, f2 ... fn.computeFirst(value, record, rowId) for each group by function</li>
     * <li>updateExisting(MapValue value, Record record, long rowId) - calls f0, f1, f2 ... fn.computeNext(value, record, rowId) for each group by function</li>
     * <li>updateRetained(MapValue value, Record record, long rowId) - calls f0, f1, f2 ... fn.recomputeFirst(value, record, rowId) for each group by function</li>
     * <li>updateEmpty(MapValue value) - calls f0, f1, f2 ... fn.setEmpty(value) for each group by function</li>
     * <li>merge(MapValue destValue, MapValue srcValue) - calls fn.merge(destValue, srcValue) for each group by function</li>
     * <li>setFunctions(ObjList&lt;GroupByFunction&gt; groupByFunctions) - sets the group by functions to the fields. This method is called by the factory and should not be called by the caller.</li>
     * </ul>
     *
     * @param asm              BytecodeAssembler instance
     * @param groupByFunctions list of group by functions
     * @return GroupByFunctionUpdater instance
     */
    public static GroupByFunctionsUpdater getInstance(
            @NotNull BytecodeAssembler asm,
            @NotNull ObjList<GroupByFunction> groupByFunctions
    ) {
        final Class<? extends GroupByFunctionsUpdater> clazz = getInstanceClass(asm, groupByFunctions.size());
        return getInstance(clazz, groupByFunctions);
    }

    /**
     * Same as the {@link #getInstance(BytecodeAssembler, ObjList)} method, but returns the generated class instead
     * of its instance. An instance can be later created via the {@link #getInstance(Class, ObjList)} method.
     * <p>
     * Used when creating per-worker updaters for parallel GROUP BY.
     */
    public static Class<? extends GroupByFunctionsUpdater> getInstanceClass(@NotNull BytecodeAssembler asm, int functionCount) {
        // The threshold is chosen based on GroupByFunctionsUpdaterBenchmark.
        if (functionCount > 32) {
            return SimpleGroupByFunctionUpdater.class;
        }
        return generateInstanceClass(asm, functionCount);
    }

    private static void generateMerge(
            BytecodeAssembler asm,
            int fieldCount,
            int firstFieldIndex,
            int mergeFunctionIndex,
            int mergeIndex,
            int mergeSigIndex
    ) {
        asm.startMethod(mergeIndex, mergeSigIndex, 3, 3);
        for (int i = 0; i < fieldCount; i++) {
            asm.aload(0);
            asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
            asm.aload(1); // destValue
            asm.aload(2); // srcValue
            asm.invokeInterface(mergeFunctionIndex, 2);
        }
        asm.return_();
        asm.endMethodCode();
        // exceptions
        asm.putShort(0);
        // attributes
        asm.putShort(0);
        asm.endMethod();
    }

    private static void generateSetFunctions(
            BytecodeAssembler asm,
            int functionSize,
            int firstFieldIndex,
            int setFunctionsIndex,
            int setFunctionsSigIndex,
            int getIndex
    ) {
        asm.startMethod(setFunctionsIndex, setFunctionsSigIndex, 3, 3);
        for (int i = 0; i < functionSize; i++) {
            asm.aload(0);
            asm.aload(1);
            asm.iconst(i);
            asm.invokeVirtual(getIndex);
            asm.putfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
        }
        asm.return_();
        asm.endMethodCode();
        // exceptions
        asm.putShort(0);
        // attributes
        asm.putShort(0);
        asm.endMethod();
    }

    /**
     * Unrolls the function list and calls on each function the method {@code computeIndex} refers to: computeNext for
     * updateExisting, recomputeFirst for updateRetained. Unlike {@link #generateUpdateNew}, it does not empty the map
     * value when a call fails, since the value already holds a group's state, whose storage stays valid.
     */
    private static void generateUpdateEach(
            BytecodeAssembler asm,
            int fieldCount,
            int firstFieldIndex,
            int computeIndex,
            int updateNameIndex,
            int updateSigIndex
    ) {
        asm.startMethod(updateNameIndex, updateSigIndex, 5, 5);
        for (int i = 0; i < fieldCount; i++) {
            asm.aload(0);
            asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
            asm.aload(1); // map value
            asm.aload(2); // record
            asm.lload(3); // row id
            asm.invokeInterface(computeIndex, 4);
        }
        asm.return_();
        asm.endMethodCode();
        // exceptions
        asm.putShort(0);
        // attributes
        asm.putShort(0);
        asm.endMethod();
    }

    private static void generateUpdateEmpty(
            BytecodeAssembler asm,
            int fieldCount,
            int firstFieldIndex,
            int setEmptyIndex,
            int updateNameIndex,
            int updateSigIndex
    ) {
        asm.startMethod(updateNameIndex, updateSigIndex, 3, 3);
        for (int i = 0; i < fieldCount; i++) {
            asm.aload(0);
            asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
            asm.aload(1);
            asm.invokeInterface(setEmptyIndex, 1);
        }
        asm.return_();
        asm.endMethodCode();
        // exceptions
        asm.putShort(0);
        // attributes
        asm.putShort(0);
        asm.endMethod();
    }

    /**
     * Unrolls the function list and calls computeFirst on each of them.
     * Wraps the calls in a catch-all handler that calls {@code updateEmpty(value)} before
     * rethrowing so a failing {@code computeFirst} cannot leave uninitialized pointer slots
     * in a newly allocated map entry.
     * The generated bytecode equals:
     * <code>
     * try {
     * f0.computeFirst(value, record, rowId);
     * f1.computeFirst(value, record, rowId);
     * // ...
     * fn.computeFirst(value, record, rowId);
     * } catch (Throwable th) {
     * this.updateEmpty(value);
     * throw th;
     * }
     * </code>
     */
    private static void generateUpdateNew(
            BytecodeAssembler asm,
            int fieldCount,
            int firstFieldIndex,
            int computeFirstIndex,
            int updateEmptyMethodIndex,
            int stackMapTableIndex,
            int throwableClassIndex,
            int updateNameIndex,
            int updateSigIndex
    ) {
        asm.startMethod(updateNameIndex, updateSigIndex, 5, 5);
        if (fieldCount == 0) {
            asm.return_();
            asm.endMethodCode();
            // exceptions
            asm.putShort(0);
            // attributes
            asm.putShort(0);
            asm.endMethod();
            return;
        }
        final int codeStart = asm.getCodeStart();
        for (int i = 0; i < fieldCount; i++) {
            asm.aload(0);
            asm.getfield(firstFieldIndex + (i * FIELD_POOL_OFFSET));
            asm.aload(1); // map value
            asm.aload(2); // record
            asm.lload(3); // row id
            asm.invokeInterface(computeFirstIndex, 4);
        }
        final int tryEnd = asm.position() - codeStart;
        asm.return_();
        final int handlerPc = asm.position() - codeStart;
        asm.aload(0);
        asm.aload(1);
        asm.invokeVirtual(updateEmptyMethodIndex);
        asm.athrow();
        asm.endMethodCode();

        // exception table: 1 catch-all entry covering [0, tryEnd) -> handlerPc
        asm.putShort(1);
        asm.putShort(0);
        asm.putShort(tryEnd);
        asm.putShort(handlerPc);
        asm.putShort(0);

        // attributes: StackMapTable with 1 frame at handlerPc
        asm.putShort(1);
        asm.startStackMapTables(stackMapTableIndex, 1);
        if (handlerPc < 64) {
            // same_locals_1_stack_item_frame
            asm.putByte(64 + handlerPc);
        } else {
            // same_locals_1_stack_item_frame_extended
            asm.putByte(247);
            asm.putShort(handlerPc);
        }
        asm.putITEM_Object(throwableClassIndex);
        asm.endStackMapTables();
        asm.endMethod();
    }

    /**
     * Used when the number of group by functions is large. Kept public for benchmarking purposes.
     */
    public static class SimpleGroupByFunctionUpdater implements GroupByFunctionsUpdater {
        private ObjList<GroupByFunction> groupByFunctions;

        @Override
        public void merge(MapValue destValue, MapValue srcValue) {
            for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                groupByFunctions.getQuick(i).merge(destValue, srcValue);
            }
        }

        @Override
        public void setFunctions(ObjList<GroupByFunction> groupByFunctions) {
            this.groupByFunctions = groupByFunctions;
        }

        @Override
        public void updateEmpty(MapValue value) {
            for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                groupByFunctions.getQuick(i).setEmpty(value);
            }
        }

        @Override
        public void updateExisting(MapValue value, Record record, long rowId) {
            for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                groupByFunctions.getQuick(i).computeNext(value, record, rowId);
            }
        }

        @Override
        public void updateNew(MapValue value, Record record, long rowId) {
            try {
                for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                    groupByFunctions.getQuick(i).computeFirst(value, record, rowId);
                }
            } catch (Throwable th) {
                updateEmpty(value);
                throw th;
            }
        }

        @Override
        public void updateRetained(MapValue value, Record record, long rowId) {
            for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                groupByFunctions.getQuick(i).recomputeFirst(value, record, rowId);
            }
        }
    }
}
