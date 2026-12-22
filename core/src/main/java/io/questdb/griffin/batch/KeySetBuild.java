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

package io.questdb.griffin.batch;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.batch.kernel.NativeKeySet;
import io.questdb.griffin.plan.logical.ComparisonOperator;
import org.jetbrains.annotations.Nullable;

/**
 * What the hash build of a SEMI or ANTI join step with keys keeps of its rows in qdbr's key-set kernel, see
 * {@link NativeKeySet}, which the planner chooses, see {@link JoinStepRules#keySetBuild}, and every execution follows:
 * <ul>
 * <li>{@link Content#KEYS}: the distinct keys, when a row's key alone decides the probe;</li>
 * <li>{@link Content#SUMMARY}: per distinct key a summary of the values of one build column, when the ON residual is the
 * single comparison {@code build_value OP probe_value} of two columns of one integer type, which the probe then
 * decides from the key's summary alone;</li>
 * <li>{@link Content#ROWS}: each build row's key and a reference of the row, for any other ON residual, which the probe
 * evaluates over the candidate pairs of a batch, deciding each probe row at its first passing pair.</li>
 * </ul>
 */
final class KeySetBuild {
    static final KeySetBuild KEYS = new KeySetBuild(Content.KEYS, null, -1, -1, ColumnType.UNDEFINED);
    static final KeySetBuild ROWS = new KeySetBuild(Content.ROWS, null, -1, -1, ColumnType.UNDEFINED);
    private final int buildValueColumn;
    private final Content content;
    private final ComparisonOperator operator;
    private final int probeValueColumn;
    private final int valueType;

    private KeySetBuild(Content content, ComparisonOperator operator, int buildValueColumn, int probeValueColumn, int valueType) {
        this.content = content;
        this.operator = operator;
        this.buildValueColumn = buildValueColumn;
        this.probeValueColumn = probeValueColumn;
        this.valueType = valueType;
    }

    /**
     * Whether a column of {@code type} can be the value of a summary: a signed integer of 1, 2, 4 or 8 bytes whose
     * comparisons are those of its value, see {@link NativeKeySet#createSummary}. CHAR and IPv4 compare unsigned, and a
     * SYMBOL compares its text.
     */
    static boolean isSummaryValueType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> true;
            default -> false;
        };
    }

    /**
     * The summary of build column {@code buildValueColumn} for the residual {@code build OP probe}, where
     * {@code probeValueColumn} is the probe's column, both of {@code valueType}, which {@link #isSummaryValueType}
     * accepts, and {@code operator} is not EQUAL, which the keys hold.
     */
    static KeySetBuild summary(ComparisonOperator operator, int buildValueColumn, int probeValueColumn, int valueType) {
        assert operator != ComparisonOperator.EQUAL && isSummaryValueType(valueType) && buildValueColumn >= 0 && probeValueColumn >= 0;
        return new KeySetBuild(Content.SUMMARY, operator, buildValueColumn, probeValueColumn, valueType);
    }

    /**
     * The build input's column whose values a SUMMARY build summarizes.
     */
    int getBuildValueColumn() {
        return buildValueColumn;
    }

    Content getContent() {
        return content;
    }

    /**
     * The comparison of a SUMMARY build as the kernel encodes it, see {@link NativeKeySet#OP_NE} and its siblings.
     */
    int getKernelOperator() {
        return switch (operator) {
            case NOT_EQUAL -> NativeKeySet.OP_NE;
            case LESS -> NativeKeySet.OP_LT;
            case LESS_OR_EQUAL -> NativeKeySet.OP_LE;
            case GREATER -> NativeKeySet.OP_GT;
            case GREATER_OR_EQUAL -> NativeKeySet.OP_GE;
            case EQUAL -> throw new AssertionError("equality is a key");
        };
    }

    /**
     * The probing input's column whose values a SUMMARY probe compares.
     */
    int getProbeValueColumn() {
        return probeValueColumn;
    }

    /**
     * The type of the values of a SUMMARY build.
     */
    int getValueType() {
        return valueType;
    }

    /**
     * The bytes of a summary value.
     */
    int getValueWidth() {
        return ColumnType.sizeOf(valueType);
    }

    /**
     * Whether the smallest value of the summary's type is NULL, as for INT, LONG, DATE and TIMESTAMP, where BYTE and
     * SHORT hold no NULL.
     */
    boolean hasValueNull() {
        final short tag = ColumnType.tagOf(valueType);
        return tag != ColumnType.BYTE && tag != ColumnType.SHORT;
    }

    /**
     * Whether the build keeps no row, but keys or their summaries, so a probe row's key decides it alone.
     */
    boolean isCounting() {
        return content != Content.ROWS;
    }

    /**
     * What EXPLAIN notes of the build, or null for a build of rows, which keeps them as every hash build does.
     */
    @Nullable String buildNote() {
        return switch (content) {
            case KEYS -> "keeps the keys of its rows";
            case ROWS -> null;
            case SUMMARY -> "keeps a summary of its rows per key";
        };
    }

    /**
     * What EXPLAIN notes of the step's filter, which a SUMMARY build decides, where {@code buildValueName} names the
     * summarized column; null for any other build, whose probe evaluates the filter.
     */
    @Nullable String filterNote(CharSequence buildValueName) {
        if (content != Content.SUMMARY) {
            return null;
        }
        return switch (operator) {
            case NOT_EQUAL -> "decides the filter from a value of " + buildValueName + " per key and whether another differs";
            case LESS, LESS_OR_EQUAL -> "decides the filter from the minimum of " + buildValueName + " per key";
            default -> "decides the filter from the maximum of " + buildValueName + " per key";
        };
    }

    /**
     * Whether the probe decides the step's ON residual from the summaries of the keys, and evaluates no filter.
     */
    boolean isFilterSummarized() {
        return content == Content.SUMMARY;
    }

    enum Content {
        KEYS, ROWS, SUMMARY
    }
}
