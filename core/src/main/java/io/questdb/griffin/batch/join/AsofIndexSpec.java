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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.IntList;
import org.jetbrains.annotations.Nullable;

/**
 * Plan-time specification for an indexed {@code ASOF} or {@code LT} join in the batch engine
 * ({@code ASOF_INDEX} hint): identifies the indexed right SYMBOL column, left/right timestamp
 * and key coordinates, optional covering sidecar mapping, and whether the right scan has a
 * residual filter predicate (evaluated through {@link FrameReader}).
 */
public final class AsofIndexSpec {
    private final int checkColumn;
    private final boolean hasSlaveFilter;
    private final boolean isCoveringIndex;
    private final boolean isLt;
    private final int leftKeyCol;
    private final int leftTimeCol;
    private final int leftTimeType;
    private final @Nullable int[] outputCoveringMapping;
    private final @Nullable int[] requiredIncludes;
    private final String rightKeyColumnName;
    private final int rightKeyScanCol;
    private final int rightKeyTableCol;
    private final RecordMetadata rightMetadata;
    private final IntList rightOutputColumns;
    private final int rightTimeCol;
    private final int rightTimeType;
    private final long tolerance;
    private final int tsCoverInclude;

    private AsofIndexSpec(
            int rightKeyTableCol,
            int rightKeyScanCol,
            String rightKeyColumnName,
            int rightTimeCol,
            int rightTimeType,
            int leftKeyCol,
            int leftTimeCol,
            int leftTimeType,
            int checkColumn,
            boolean isLt,
            long tolerance,
            RecordMetadata rightMetadata,
            IntList rightOutputColumns,
            boolean isCoveringIndex,
            @Nullable int[] outputCoveringMapping,
            int tsCoverInclude,
            @Nullable int[] requiredIncludes,
            boolean hasSlaveFilter
    ) {
        this.rightKeyTableCol = rightKeyTableCol;
        this.rightKeyScanCol = rightKeyScanCol;
        this.rightKeyColumnName = rightKeyColumnName;
        this.rightTimeCol = rightTimeCol;
        this.rightTimeType = rightTimeType;
        this.leftKeyCol = leftKeyCol;
        this.leftTimeCol = leftTimeCol;
        this.leftTimeType = leftTimeType;
        this.checkColumn = checkColumn;
        this.isCoveringIndex = isCoveringIndex;
        this.isLt = isLt;
        this.tolerance = tolerance;
        this.rightMetadata = rightMetadata;
        this.rightOutputColumns = rightOutputColumns;
        this.outputCoveringMapping = outputCoveringMapping;
        this.tsCoverInclude = tsCoverInclude;
        this.requiredIncludes = requiredIncludes;
        this.hasSlaveFilter = hasSlaveFilter;
    }

    public static AsofIndexSpec of(
            int rightKeyTableCol,
            int rightKeyScanCol,
            String rightKeyColumnName,
            int rightTimeCol,
            int rightTimeType,
            int leftKeyCol,
            int leftTimeCol,
            int leftTimeType,
            int checkColumn,
            boolean isLt,
            long tolerance,
            RecordMetadata rightMetadata,
            IntList rightOutputColumns,
            boolean isCoveringIndex,
            @Nullable int[] outputCoveringMapping,
            int tsCoverInclude,
            @Nullable int[] requiredIncludes,
            boolean hasSlaveFilter
    ) {
        assert rightKeyTableCol >= 0 && rightKeyScanCol >= 0;
        assert rightTimeCol >= 0 && leftKeyCol >= 0 && leftTimeCol >= 0;
        assert ColumnType.isTimestamp(leftTimeType) && ColumnType.isTimestamp(rightTimeType);
        assert ColumnType.isSymbol(rightMetadata.getColumnType(rightKeyScanCol));
        return new AsofIndexSpec(
                rightKeyTableCol,
                rightKeyScanCol,
                rightKeyColumnName,
                rightTimeCol,
                rightTimeType,
                leftKeyCol,
                leftTimeCol,
                leftTimeType,
                checkColumn,
                isLt,
                tolerance,
                rightMetadata,
                rightOutputColumns,
                isCoveringIndex,
                outputCoveringMapping,
                tsCoverInclude,
                requiredIncludes,
                hasSlaveFilter
        );
    }

    public boolean isCoveringIndex() {
        return isCoveringIndex;
    }

    public String rightKeyColumnName() {
        return rightKeyColumnName;
    }

    int checkColumn() {
        return checkColumn;
    }

    boolean hasSlaveFilter() {
        return hasSlaveFilter;
    }

    boolean isLt() {
        return isLt;
    }

    int leftKeyCol() {
        return leftKeyCol;
    }

    int leftTimeCol() {
        return leftTimeCol;
    }

    int leftTimeType() {
        return leftTimeType;
    }

    @Nullable int[] outputCoveringMapping() {
        return outputCoveringMapping;
    }

    @Nullable int[] requiredIncludes() {
        return requiredIncludes;
    }

    int rightKeyScanCol() {
        return rightKeyScanCol;
    }

    int rightKeyTableCol() {
        return rightKeyTableCol;
    }

    RecordMetadata rightMetadata() {
        return rightMetadata;
    }

    IntList rightOutputColumns() {
        return rightOutputColumns;
    }

    int rightTimeCol() {
        return rightTimeCol;
    }

    int rightTimeType() {
        return rightTimeType;
    }

    long tolerance() {
        return tolerance;
    }

    int tsCoverInclude() {
        return tsCoverInclude;
    }
}
