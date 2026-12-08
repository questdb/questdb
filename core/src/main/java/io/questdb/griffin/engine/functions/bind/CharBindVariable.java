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

import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.engine.functions.CharFunction;
import io.questdb.std.Mutable;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;

class CharBindVariable extends CharFunction implements Mutable {
    // setValue() fills the sinks before execution starts. The getters only read them, so
    // parallel workers can share this instance, which every clone of a query function does:
    // the bind variable service owns it.
    private final StringSink utf16Sink = new StringSink();
    private final Utf8StringSink utf8Sink = new Utf8StringSink();
    private char value;

    @Override
    public void clear() {
        setValue((char) 0);
    }

    @Override
    public char getChar(Record rec) {
        return value;
    }

    @Override
    public CharSequence getStrA(Record rec) {
        return value != 0 ? utf16Sink : null;
    }

    @Override
    public CharSequence getStrB(Record rec) {
        return value != 0 ? utf16Sink : null;
    }

    @Override
    public Utf8Sequence getVarcharA(Record rec) {
        return value != 0 ? utf8Sink : null;
    }

    @Override
    public Utf8Sequence getVarcharB(Record rec) {
        return value != 0 ? utf8Sink : null;
    }

    @Override
    public int getVarcharSize(Record rec) {
        return value != 0 ? utf8Sink.size() : TableUtils.NULL_LEN;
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

    @Override
    public void toPlan(PlanSink sink) {
        sink.val("?::char");
    }

    void setValue(char value) {
        this.value = value;
        utf16Sink.clear();
        utf8Sink.clear();
        if (value != 0) {
            utf16Sink.put(value);
            utf8Sink.put(value);
        }
    }
}
