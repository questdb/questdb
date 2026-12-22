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
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import org.jetbrains.annotations.Nullable;

/**
 * The value of a scalar sub-query that an operand of a call reads, a DECIMAL or a BOOLEAN, see
 * {@link PlanRules#isScalarValue}: the value of the one column of its one row, or NULL, which a BOOLEAN reads as false,
 * where it yields no row.
 */
final class BatchScalarValue extends BatchScalarCursor {
    private final Decimal256 decimal = new Decimal256();
    private final Decimal128 scratch = new Decimal128();
    private final int type;
    private long bits;
    // the cursor that holds the value: this one, or the first driver's, which it shares
    private BatchScalarValue value;

    BatchScalarValue(CursorExpression operand, BatchExpressionCompiler owner) {
        super(operand, owner);
        this.type = operand.getDataType();
    }

    @Override
    protected void configure() {
        value = (BatchScalarValue) source();
    }

    @Override
    protected void read(@Nullable Record record) {
        if (type == ColumnType.BOOLEAN) {
            bits = record != null && record.getBool(0) ? 1 : 0;
            return;
        }
        if (record != null) {
            DecimalUtil.load(decimal, scratch, record, 0, type);
        } else {
            decimal.ofNull();
        }
        if (ValueFamily.of(type).isFixedWidth()) {
            bits = BatchDecimalInput.bits(decimal, type);
        }
    }

    /** The reader of a DECIMAL value of any width. */
    DecimalKernel decimal() {
        return (row, sink) -> {
            ensureLoaded();
            sink.copyFrom(value.decimal);
        };
    }

    /** The reader of the bits of a BOOLEAN or of a DECIMAL that fits a long. */
    FixedWidthKernel fixedBits() {
        return row -> {
            ensureLoaded();
            return value.bits;
        };
    }
}
