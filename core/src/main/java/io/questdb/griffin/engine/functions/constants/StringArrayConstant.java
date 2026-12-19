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

package io.questdb.griffin.engine.functions.constants;

import io.questdb.cairo.sql.FunctionExtension;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.functions.StrArrayFunction;

public abstract class StringArrayConstant extends StrArrayFunction implements ConstantFunction, FunctionExtension {
    @Override
    public FunctionExtension extendedOps() {
        return this;
    }

    @Override
    public int getArrayLength() {
        return size();
    }

    @Override
    public Record getRecord(Record record) {
        throw new UnsupportedOperationException();
    }

    @Override
    public CharSequence getStrA(Record record) {
        return text();
    }

    @Override
    public CharSequence getStrA(Record record, int index) {
        return item(index);
    }

    @Override
    public CharSequence getStrB(Record record) {
        return text();
    }

    @Override
    public CharSequence getStrB(Record record, int index) {
        return item(index);
    }

    @Override
    public int getStrLen(Record record) {
        return text().length();
    }

    @Override
    public int getStrLen(Record record, int index) {
        return item(index).length();
    }

    public abstract CharSequence item(int index);

    public abstract int size();

    public abstract CharSequence text();
}
