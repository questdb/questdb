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

package io.questdb.griffin.model;

import io.questdb.std.Mutable;
import io.questdb.std.ObjectFactory;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Sinkable;
import org.jetbrains.annotations.NotNull;

/**
 * Execution model for EXPLAIN statement.
 */
public class ExplainModel implements ExecutionModel, Mutable, Sinkable {
    public static final ObjectFactory<ExplainModel> FACTORY = ExplainModel::new;
    public static final int FORMAT_ALL = 4;
    public static final int FORMAT_BASIC = 3;
    public static final int FORMAT_JSON = 2;
    public static final int FORMAT_TEXT = 1;
    // the position of ANALYZE, or -1 for an EXPLAIN that runs nothing
    private int analyzePosition = -1;
    private int format;
    private ExecutionModel model;

    private ExplainModel() {
    }

    @Override
    public void clear() {
        analyzePosition = -1;
        format = 0;
        model = null;
    }

    public int getAnalyzePosition() {
        return analyzePosition;
    }

    public int getFormat() {
        return format;
    }

    public ExecutionModel getInnerExecutionModel() {
        return model;
    }

    @Override
    public int getModelType() {
        return EXPLAIN;
    }

    @Override
    public CharSequence getTableName() {
        return model.getTableName();
    }

    @Override
    public ExpressionNode getTableNameExpr() {
        return model.getTableNameExpr();
    }

    public boolean isAnalyze() {
        return analyzePosition >= 0;
    }

    public void setAnalyzePosition(int analyzePosition) {
        this.analyzePosition = analyzePosition;
    }

    public void setFormat(int format) {
        this.format = format;
    }

    public void setModel(ExecutionModel model) {
        this.model = model;
    }

    @Override
    public void toSink(@NotNull CharSink<?> sink) {
        sink.putAscii(isAnalyze() ? "EXPLAIN ANALYZE" : "EXPLAIN");
        sink.putAscii(" (FORMAT ").putAscii(switch (format) {
            case FORMAT_ALL -> "ALL";
            case FORMAT_BASIC -> "BASIC";
            case FORMAT_JSON -> "JSON";
            default -> "TEXT";
        }).putAscii(") ");
    }
}
