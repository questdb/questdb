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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.expr.InputProjection;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The keys of a join: for each key a column of the left (master) side and one of the right (slave) side whose values
 * the Rust kernel compares as one type. Where a side has a key in another type, an {@link InputProjection} computes it.
 */
public final class JoinKeyColumns {
    public static final JoinKeyColumns NONE = new JoinKeyColumns();
    private final IntList leftColumns = new IntList();
    private final IntList rightColumns = new IntList();
    private final IntList types = new IntList();

    private JoinKeyColumns() {
    }

    /**
     * The {@code keys} of a hash join of rows of {@code masterOutput} with rows of {@code slaveOutput}, skipping lookup
     * keys, see {@link JoinKey#getLookupKeyIndex}. Adds converted key columns to {@code master} and {@code slave} as
     * needed. {@code isMasterBuilt} and {@code isSlaveBuilt}: whether an execution may keep the rows of the side.
     */
    public static JoinKeyColumns of(ObjList<JoinKey> keys, OutputSchema masterOutput, InputProjection master, OutputSchema slaveOutput, InputProjection slave,
                                    boolean isMasterBuilt, boolean isSlaveBuilt) {
        final JoinKeyColumns result = new JoinKeyColumns();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            if (key.getLookupKeyIndex() != -1) {
                continue;
            }
            final int masterColumn = masterOutput.getColumnIndexById(key.getMasterColumnId());
            final int slaveColumn = slaveOutput.getColumnIndexById(key.getSlaveColumnId());
            assert masterColumn >= 0 && slaveColumn >= 0;
            final int masterType = master.getMetadata().getColumnType(masterColumn);
            final int slaveType = slave.getMetadata().getColumnType(slaveColumn);
            // the kernel finds the keys of the build's dictionary by their texts, which is not to have one twice
            final boolean isSymbol = ColumnType.isSymbol(masterType) && ColumnType.isSymbol(slaveType)
                    && (!isMasterBuilt || master.getMetadata().isSymbolTableStatic(masterColumn))
                    && (!isSlaveBuilt || slave.getMetadata().isSymbolTableStatic(slaveColumn));
            final int type = isSymbol ? masterType : keyType(masterType, slaveType);
            result.types.add(type);
            result.leftColumns.add(columnOf(master, key.getMasterColumnId(), masterColumn, masterType, type, key.getPosition()));
            result.rightColumns.add(columnOf(slave, key.getSlaveColumnId(), slaveColumn, slaveType, type, key.getPosition()));
        }
        return result;
    }

    /**
     * The {@code keys} of a time join of rows of {@code leftOutput}, to which {@code left} adds converted left keys,
     * with rows of {@code rightOutput}, whose columns are those of {@code right} at {@code places} (or in order when
     * null). Takes each key's type from the right side so a table right side stays untouched.
     */
    public static JoinKeyColumns ofTime(ObjList<JoinKey> keys, OutputSchema leftOutput, InputProjection left, OutputSchema rightOutput,
                                        RecordMetadata right, @Nullable IntList places) {
        final JoinKeyColumns result = new JoinKeyColumns();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            if (key.getLookupKeyIndex() != -1) {
                continue;
            }
            result.addTimeKey(key.getMasterColumnId(), key.getSlaveColumnId(), key.getPosition(), leftOutput, left, rightOutput, right, places);
        }
        return result;
    }

    /**
     * The keys of WINDOW JOIN step {@code step}, see {@link WindowJoinStep#getMasterKeyColumnIds}.
     */
    public static JoinKeyColumns ofTime(WindowJoinStep step, InputProjection left, RecordMetadata right, @Nullable IntList places) {
        final JoinKeyColumns result = new JoinKeyColumns();
        final IntList masterColumnIds = step.getMasterKeyColumnIds();
        for (int i = 0, n = masterColumnIds.size(); i < n; i++) {
            result.addTimeKey(masterColumnIds.getQuick(i), step.getSlaveKeyColumnIds().getQuick(i), step.getPosition(), step.getScope(), left,
                    step.getSlave().getOutput(), right, places);
        }
        return result;
    }

    /**
     * The place in {@code rows} of the key of type {@code type} that column {@code column} has as {@code columnType}.
     */
    private static int columnOf(InputProjection rows, int columnId, int column, int columnType, int type, int position) {
        // a key of microseconds reads nanoseconds too
        return columnType == type || ColumnType.isTimestamp(type) ? column
                : rows.addDistinct(new ColumnExpression().of(columnId, columnType, position), type, "key");
    }

    private static int keyType(int masterType, int slaveType) {
        if (ColumnType.isTimestamp(masterType)) {
            return masterType == slaveType ? masterType : ColumnType.TIMESTAMP_MICRO;
        }
        if (ColumnType.isVarchar(masterType) || ColumnType.isVarchar(slaveType)) {
            return ColumnType.VARCHAR;
        }
        if (ColumnType.isSymbol(masterType) || ColumnType.isSymbol(slaveType)) {
            return ColumnType.STRING;
        }
        assert masterType == slaveType;
        return masterType;
    }

    /**
     * Returns the byte size of the native key descriptions written by {@link #write(long)}.
     */
    long byteSize() {
        return NativeColumns.keysSize(types.size());
    }

    public int getLeftColumn(int key) {
        return leftColumns.getQuick(key);
    }

    public int getRightColumn(int key) {
        return rightColumns.getQuick(key);
    }

    int getType(int key) {
        return types.getQuick(key);
    }

    public int size() {
        return types.size();
    }

    /**
     * Writes the native key descriptions to {@code address} with the right side in the build/right slot.
     */
    void write(long address) {
        write(address, false);
    }

    /**
     * Writes the native key descriptions to {@code address}. When {@code isLeftBuilt} is true, puts left columns
     * in the build slot and right columns in the probe slot; otherwise puts right columns in the build/right slot.
     */
    void write(long address, boolean isLeftBuilt) {
        for (int i = 0, n = types.size(); i < n; i++, address += NativeColumns.KEY_SIZE) {
            final int left = leftColumns.getQuick(i);
            final int right = rightColumns.getQuick(i);
            // NULL keys match, as in every join of QuestDB
            NativeColumns.putKey(address, types.getQuick(i), isLeftBuilt ? left : right, isLeftBuilt ? right : left, true);
        }
    }

    private void addTimeKey(int leftColumnId, int rightColumnId, int position, OutputSchema leftOutput, InputProjection left,
                            OutputSchema rightOutput, RecordMetadata right, @Nullable IntList places) {
        final int leftColumn = leftOutput.getColumnIndexById(leftColumnId);
        int rightColumn = rightOutput.getColumnIndexById(rightColumnId);
        assert leftColumn >= 0 && rightColumn >= 0;
        rightColumn = places != null ? places.getQuick(rightColumn) : rightColumn;
        final int leftType = left.getMetadata().getColumnType(leftColumn);
        int type = right.getColumnType(rightColumn);
        if (ColumnType.isTimestamp(type)) {
            // a key of microseconds reads nanoseconds too
            type = leftType == type ? type : ColumnType.TIMESTAMP_MICRO;
        }
        leftColumns.add(columnOf(left, leftColumnId, leftColumn, leftType, type, position));
        rightColumns.add(rightColumn);
        types.add(type);
    }
}
