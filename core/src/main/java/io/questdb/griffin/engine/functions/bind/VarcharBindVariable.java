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
    // Parallel workers share this instance: the bind variable service owns it, so every clone
    // of a query function reads it. The first reader of the UTF-16 form decodes it under a lock
    // and publishes it through this flag. The setters only reset the flag, because most
    // statements, such as INSERT, never read a VARCHAR value as UTF-16.
    private volatile boolean isStrDecoded;
    // The value as UTF-16. NULL for a NULL or malformed value. Valid while isStrDecoded is true.
    private CharSequence strValue;

    @Override
    public void clear() {
        isNull = true;
        utf8Sink.clear();
        isStrDecoded = false;
    }

    @Override
    public CharSequence getStrA(Record rec) {
        return getStr();
    }

    @Override
    public CharSequence getStrB(Record rec) {
        return getStr();
    }

    @Override
    public int getStrLen(Record rec) {
        return TableUtils.lengthOf(getStr());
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
        isStrDecoded = false;
    }

    public void setUuidValue(long lo, long hi) {
        utf8Sink.clear();
        isNull = !SqlUtil.implicitCastUuidAsStr(lo, hi, utf8Sink);
        isStrDecoded = false;
    }

    public void setValue(boolean value) {
        isNull = false;
        utf8Sink.clear();
        utf8Sink.put(value);
        isStrDecoded = false;
    }

    public void setValue(char value) {
        isNull = false;
        utf8Sink.clear();
        utf8Sink.put(value);
        isStrDecoded = false;
    }

    public void setValue(long l0, long l1, long l2, long l3) {
        isNull = false;
        utf8Sink.clear();
        Numbers.appendLong256(l0, l1, l2, l3, utf8Sink);
        isStrDecoded = false;
    }

    public void setValue(short value) {
        isNull = false;
        utf8Sink.clear();
        utf8Sink.put(value);
        isStrDecoded = false;
    }

    public void setValue(byte value) {
        isNull = false;
        utf8Sink.clear();
        utf8Sink.put((int) value);
        isStrDecoded = false;
    }

    public void setValue(long value) {
        isNull = value == Numbers.LONG_NULL;
        if (!isNull) {
            utf8Sink.clear();
            utf8Sink.put(value);
        }
        isStrDecoded = false;
    }

    public void setValue(int value) {
        isNull = value == Numbers.INT_NULL;
        if (!isNull) {
            utf8Sink.clear();
            utf8Sink.put(value);
        }
        isStrDecoded = false;
    }

    public void setValue(double value) {
        isNull = Numbers.isNull(value);
        if (!isNull) {
            utf8Sink.clear();
            utf8Sink.put(value);
        }
        isStrDecoded = false;
    }

    public void setValue(float value) {
        isNull = Numbers.isNull(value);
        if (!isNull) {
            utf8Sink.clear();
            utf8Sink.put(value);
        }
        isStrDecoded = false;
    }

    public void setValue(CharSequence value) {
        if (value == null) {
            isNull = true;
        } else {
            isNull = false;
            utf8Sink.clear();
            utf8Sink.put(value);
        }
        isStrDecoded = false;
    }

    public void setValue(Utf8Sequence value) {
        if (value == null) {
            isNull = true;
        } else {
            isNull = false;
            utf8Sink.clear();
            utf8Sink.put(value);
        }
        isStrDecoded = false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val("?::varchar");
    }

    private synchronized void decodeStr() {
        if (!isStrDecoded) {
            strValue = isNull ? null : Utf8s.utf8ToUtf16OrView(utf8Sink, utf16Sink);
            isStrDecoded = true;
        }
    }

    private CharSequence getStr() {
        if (!isStrDecoded) {
            decodeStr();
        }
        return strValue;
    }
}
