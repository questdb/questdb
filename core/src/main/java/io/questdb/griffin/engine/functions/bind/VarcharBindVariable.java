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

package io.questdb.griffin.engine.functions.bind;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;

public class VarcharBindVariable extends VarcharFunction implements Mutable {
    private final StringSink utf16Sink = new StringSink();
    private final Utf8StringSink utf8Sink = new Utf8StringSink();
    private boolean isNull = true;
    // The value as UTF-16, which every setter computes before execution starts. The getters
    // only read it, so parallel workers can share this instance, which every clone of a query
    // function does: the bind variable service owns it. NULL for a NULL or malformed value.
    private CharSequence strValue;

    @Override
    public void clear() {
        isNull = true;
        utf8Sink.clear();
        updateStrValue();
    }

    @Override
    public CharSequence getStrA(Record rec) {
        return strValue;
    }

    @Override
    public CharSequence getStrB(Record rec) {
        return strValue;
    }

    @Override
    public int getStrLen(Record rec) {
        return TableUtils.lengthOf(strValue);
    }

    @Override
    public Utf8Sequence getVarcharA(Record rec) {
        return isNull ? null : utf8Sink;
    }

    @Override
    public Utf8Sequence getVarcharB(Record rec) {
        return isNull ? null : utf8Sink;
    }

    @Override
    public int getVarcharSize(Record rec) {
        if (isNull) {
            return -1;
        }
        return utf8Sink.size();
    }

    @Override
    public boolean isNonDeterministic() {
        return true;
    }

    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    @Override
    public boolean isStableWithinExecution() {
        // the bound value is set before execution starts and is immutable while it runs
        return true;
    }

    @Override
    public boolean isThreadSafe() {
        return true;
    }

    public void setTimestamp(long value, int timestampType) {
        isNull = value == Numbers.LONG_NULL;
        if (!isNull) {
            utf8Sink.clear();
            ColumnType.getTimestampDriver(timestampType).append(utf8Sink, value);
        }
        updateStrValue();
    }

    public void setUuidValue(long lo, long hi) {
        utf8Sink.clear();
        isNull = !SqlUtil.implicitCastUuidAsStr(lo, hi, utf8Sink);
        updateStrValue();
    }

    public void setValue(boolean value) {
        isNull = false;
        utf8Sink.clear();
        utf8Sink.put(value);
        updateStrValue();
    }

    public void setValue(char value) {
        isNull = false;
        utf8Sink.clear();
        utf8Sink.put(value);
        updateStrValue();
    }

    public void setValue(long l0, long l1, long l2, long l3) {
        isNull = false;
        utf8Sink.clear();
        Numbers.appendLong256(l0, l1, l2, l3, utf8Sink);
        updateStrValue();
    }

    public void setValue(short value) {
        isNull = false;
        utf8Sink.clear();
        utf8Sink.put(value);
        updateStrValue();
    }

    public void setValue(byte value) {
        isNull = false;
        utf8Sink.clear();
        utf8Sink.put((int) value);
        updateStrValue();
    }

    public void setValue(long value) {
        isNull = value == Numbers.LONG_NULL;
        if (!isNull) {
            utf8Sink.clear();
            utf8Sink.put(value);
        }
        updateStrValue();
    }

    public void setValue(int value) {
        isNull = value == Numbers.INT_NULL;
        if (!isNull) {
            utf8Sink.clear();
            utf8Sink.put(value);
        }
        updateStrValue();
    }

    public void setValue(double value) {
        isNull = Numbers.isNull(value);
        if (!isNull) {
            utf8Sink.clear();
            utf8Sink.put(value);
        }
        updateStrValue();
    }

    public void setValue(float value) {
        isNull = Numbers.isNull(value);
        if (!isNull) {
            utf8Sink.clear();
            utf8Sink.put(value);
        }
        updateStrValue();
    }

    public void setValue(CharSequence value) {
        if (value == null) {
            isNull = true;
        } else {
            isNull = false;
            utf8Sink.clear();
            utf8Sink.put(value);
        }
        updateStrValue();
    }

    public void setValue(Utf8Sequence value) {
        if (value == null) {
            isNull = true;
        } else {
            isNull = false;
            utf8Sink.clear();
            utf8Sink.put(value);
        }
        updateStrValue();
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val("?::varchar");
    }

    private void updateStrValue() {
        strValue = isNull ? null : Utf8s.utf8ToUtf16OrView(utf8Sink, utf16Sink);
    }
}
