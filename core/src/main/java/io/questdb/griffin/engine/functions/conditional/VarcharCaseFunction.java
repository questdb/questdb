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

package io.questdb.griffin.engine.functions.conditional;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8Sequence;

/**
 * A CASE only picks a branch and returns its value. Every getter, including those that read the
 * value in another type, asks the picked branch, so a conversion runs in the branch and this
 * function holds no state of its own. It is thread-safe when its arguments are.
 */
@SuppressWarnings("resource")
public final class VarcharCaseFunction extends VarcharFunction implements CaseFunction {
    private final ObjList<Function> args;
    private final CaseFunctionPicker picker;

    public VarcharCaseFunction(CaseFunctionPicker picker, ObjList<Function> args) {
        this.picker = picker;
        this.args = args;
    }

    @Override
    public ObjList<Function> args() {
        return args;
    }

    @Override
    public CharSequence getStrA(Record rec) {
        return picker.pick(rec).getStrA(rec);
    }

    @Override
    public CharSequence getStrB(Record rec) {
        return picker.pick(rec).getStrB(rec);
    }

    @Override
    public int getStrLen(Record rec) {
        return picker.pick(rec).getStrLen(rec);
    }

    @Override
    public Utf8Sequence getVarcharA(Record rec) {
        return picker.pick(rec).getVarcharA(rec);
    }

    @Override
    public Utf8Sequence getVarcharB(Record rec) {
        return picker.pick(rec).getVarcharB(rec);
    }

    @Override
    public int getVarcharSize(Record rec) {
        return picker.pick(rec).getVarcharSize(rec);
    }

    @Override
    public boolean isThreadSafe() {
        return CaseFunction.super.isThreadSafe();
    }
}
