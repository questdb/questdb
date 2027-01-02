/*******************************************************************************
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

package io.questdb.griffin.engine.functions.lt;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.str.Utf8Sequence;

/**
 * Base of the ordering functions that compare a TIMESTAMP with the instant a scalar sub-query selects, as a TIMESTAMP or
 * as text ({@code ts < (select ...)}, {@code ts > (select ...)} and their negations). It holds the instant in the
 * precision of its driver: a text finer than that rounds up with {@code isCeil}, and down otherwise.
 */
abstract class AbstractTimestampCursorFunction extends AbstractScalarCursorFunction {
    protected final TimestampDriver driver;
    private final ComparedInstant instant = new ComparedInstant();
    private final boolean isCeil;
    private final int valueType;
    protected long epoch;

    protected AbstractTimestampCursorFunction(
            RecordCursorFactory factory,
            Function leftFunc,
            Function rightFunc,
            TimestampDriver driver,
            int rightPos,
            boolean isCeil
    ) {
        super(factory, leftFunc, rightFunc, rightPos);
        this.driver = driver;
        this.isCeil = isCeil;
        this.valueType = factory.getMetadata().getColumnType(0);
    }

    private void ofText(ComparedInstant value) {
        epoch = isCeil ? value.getCeil(driver) : value.getFloor(driver);
    }

    @Override
    protected void donateValueTo(AbstractScalarCursorFunction that) {
        ((AbstractTimestampCursorFunction) that).epoch = epoch;
    }

    @Override
    protected void readValue(Record record) throws SqlException {
        switch (ColumnType.tagOf(valueType)) {
            case ColumnType.STRING -> {
                final CharSequence value = record.getStrA(0);
                try {
                    ofText(instant.ofText(driver, value));
                } catch (NumericException e) {
                    throw SqlException.$(getScalarPosition(0), "the cursor selected invalid timestamp value: ").put(value);
                }
            }
            case ColumnType.VARCHAR -> {
                final Utf8Sequence value = record.getVarcharA(0);
                try {
                    ofText(instant.ofText(driver, value));
                } catch (NumericException e) {
                    throw SqlException.$(getScalarPosition(0), "the cursor selected invalid timestamp value: ").put(value);
                }
            }
            default -> epoch = driver.from(record.getTimestamp(0), ColumnType.getTimestampType(valueType));
        }
    }

    @Override
    protected void setNullValue() {
        epoch = Numbers.LONG_NULL;
    }
}
