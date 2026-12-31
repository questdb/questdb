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


package io.questdb.griffin.plan.logical;

import io.questdb.griffin.TemporalReading;
import io.questdb.std.BoolList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8String;

/**
 * The Parquet row-group pushdown conditions operator planning derives from the predicate a scan or a function source
 * reads its rows under: per condition, the column it compares, the comparison, how it reads a temporal value, whether
 * NULL rows also satisfy it, and its values, which the generator instantiates, or the timestamp range it searches.
 * Operator planning records whether the predicate is pushed at all, see {@link #isPushed()}.
 */
public final class ParquetPushdown implements Mutable {
    /**
     * The value count of a condition that searches the range {@link #getRangeLo}, {@link #getRangeHi}
     * instead of bound expressions.
     */
    public static final int RANGE = -1;
    /**
     * The value count of a condition that compares a UTF-8 column with a synthesized {@link Utf8String}
     * bound from {@link #getUtf8Value}, such as the lower/upper bounds of an anchored prefix filter.
     */
    public static final int UTF8_VALUE = -2;
    private final IntList columnIds = new IntList();
    private final BoolList nullMatching = new BoolList();
    private final IntList operations = new IntList();
    private final LongList ranges = new LongList();
    private final ObjList<TemporalReading> readings = new ObjList<>();
    private final ObjList<Utf8String> utf8Values = new ObjList<>();
    private final IntList valueCounts = new IntList();
    private final ObjList<BoundExpression> values = new ObjList<>();
    private boolean isPushed;

    /**
     * Records a condition that compares the column {@code columnId} with the values added since {@code valueMark},
     * see {@link #valueMark()}.
     */
    public void addCondition(int columnId, int operation, TemporalReading reading, boolean isNullMatching, int valueMark) {
        columnIds.add(columnId);
        operations.add(operation);
        readings.add(reading);
        nullMatching.add(isNullMatching);
        valueCounts.add(values.size() - valueMark);
    }

    /**
     * Records a condition that searches the column {@code columnId} for the range from {@code lo} to
     * {@code hi}, both inclusive, at the precision of the column.
     */
    public void addRangeCondition(int columnId, int operation, TemporalReading reading, long lo, long hi) {
        columnIds.add(columnId);
        operations.add(operation);
        readings.add(reading);
        nullMatching.add(false);
        valueCounts.add(RANGE);
        ranges.add(lo, hi);
    }

    /**
     * Records a condition that compares the UTF-8 column {@code columnId} against {@code value}.
     */
    public void addUtf8Condition(int columnId, int operation, Utf8String value) {
        columnIds.add(columnId);
        operations.add(operation);
        readings.add(TemporalReading.EXACT);
        nullMatching.add(false);
        valueCounts.add(UTF8_VALUE);
        utf8Values.add(value);
    }

    public void addValue(BoundExpression value) {
        values.add(value);
    }

    @Override
    public void clear() {
        columnIds.clear();
        nullMatching.clear();
        operations.clear();
        ranges.clear();
        readings.clear();
        utf8Values.clear();
        valueCounts.clear();
        values.clear();
        isPushed = false;
    }

    public int getColumnId(int condition) {
        return columnIds.getQuick(condition);
    }

    public int getConditionCount() {
        return columnIds.size();
    }

    public int getOperation(int condition) {
        return operations.getQuick(condition);
    }

    /**
     * The number of conditions that search a timestamp range, see {@link #RANGE}.
     */
    public int getRangeCount() {
        return ranges.size() / 2;
    }

    /**
     * The upper bound of the timestamp range of the {@code range}-th condition that searches one, see {@link #RANGE}.
     */
    public long getRangeHi(int range) {
        return ranges.getQuick(2 * range + 1);
    }

    /**
     * The lower bound of the timestamp range of the {@code range}-th condition that searches one, see {@link #RANGE}.
     */
    public long getRangeLo(int range) {
        return ranges.getQuick(2 * range);
    }

    public TemporalReading getReading(int condition) {
        return readings.getQuick(condition);
    }

    public Utf8String getUtf8Value(int index) {
        return utf8Values.getQuick(index);
    }

    /**
     * The number of conditions that compare against a synthesized UTF-8 value, see {@link #UTF8_VALUE}.
     */
    public int getUtf8ValueCount() {
        return utf8Values.size();
    }

    public BoundExpression getValue(int index) {
        return values.getQuick(index);
    }

    /**
     * The number of values of the condition, {@link #RANGE} for one that searches a timestamp range; the values of
     * the conditions follow one another in condition order.
     */
    public int getValueCount(int condition) {
        return valueCounts.getQuick(condition);
    }

    /**
     * Whether NULL rows also satisfy the condition, as for a negated range comparison, so it prunes only row groups
     * without NULLs.
     */
    public boolean isNullMatching(int condition) {
        return nullMatching.get(condition);
    }

    /**
     * Whether the generator prunes the Parquet row groups of the rows by the conditions, which operator planning
     * records where the execution context enables row-group pruning and the node reads its rows under a predicate.
     */
    public boolean isPushed() {
        return isPushed;
    }

    public void setPushed(boolean isPushed) {
        this.isPushed = isPushed;
    }

    /**
     * Drops the values added since {@code valueMark}, which no condition records.
     */
    public void truncateValues(int valueMark) {
        values.setPos(valueMark);
    }

    /**
     * The mark of the values added so far, see {@link #addCondition} and {@link #truncateValues}.
     */
    public int valueMark() {
        return values.size();
    }

    void visitFacts(PlanFactRecorder visitor) {
        visitor.fact("isPushdownPushed", isPushed);
        visitor.columnIds("pushdownColumnIds", columnIds);
        visitor.facts("pushdownOperations", operations);
        visitor.facts("pushdownReadings", readings);
        for (int i = 0, n = nullMatching.size(); i < n; i++) {
            visitor.fact("isPushdownNullMatching", nullMatching.get(i));
        }
        visitor.facts("pushdownValueCounts", valueCounts);
        visitor.facts("pushdownRanges", ranges);
        visitor.fact("pushdownUtf8ValueCount", utf8Values.size());
        for (int i = 0, n = utf8Values.size(); i < n; i++) {
            final Utf8String value = utf8Values.getQuick(i);
            visitor.fact("pushdownUtf8ValueLen", value.size());
            for (int k = 0, m = value.size(); k < m; k++) {
                visitor.fact("pushdownUtf8ValueByte", value.byteAt(k));
            }
        }
    }
}
