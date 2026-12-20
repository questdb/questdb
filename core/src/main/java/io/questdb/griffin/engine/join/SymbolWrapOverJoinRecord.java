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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.ColumnFilter;
import io.questdb.cairo.sql.Record;

/**
 * Reads the SYMBOL join key columns of the slave from the master record.
 * <p>
 * The LT and ASOF joins copy the slave key columns to a map, which holds a SYMBOL key as text, STRING or VARCHAR, as
 * the symbol keys of the two symbol tables differ. A matched master row holds the same text in the master column of
 * the key, so the symbol and the symbol key of the slave column are read from that column, and its symbol table
 * resolves them.
 */
public final class SymbolWrapOverJoinRecord extends OuterJoinRecord {
    private final ColumnFilter keyColumnsToMaster;
    private final int slaveValuesKeysSplit;

    public SymbolWrapOverJoinRecord(int masterSlaveSplit, Record nullRecord, int slaveValuesKeysSplit, ColumnFilter keyColumnsToMaster) {
        super(masterSlaveSplit, nullRecord);
        this.keyColumnsToMaster = keyColumnsToMaster;
        this.slaveValuesKeysSplit = slaveValuesKeysSplit;
    }

    @Override
    public int getInt(int col) {
        if (col < split) {
            return master.getInt(col);
        }
        final int slaveCol = col - split;
        return isReadFromMaster(slaveCol) ? master.getInt(masterColumn(slaveCol)) : slave.getInt(slaveCol);
    }

    @Override
    public CharSequence getSymA(int col) {
        if (col < split) {
            return master.getSymA(col);
        }
        final int slaveCol = col - split;
        return isReadFromMaster(slaveCol) ? master.getSymA(masterColumn(slaveCol)) : slave.getSymA(slaveCol);
    }

    @Override
    public CharSequence getSymB(int col) {
        if (col < split) {
            return master.getSymB(col);
        }
        final int slaveCol = col - split;
        return isReadFromMaster(slaveCol) ? master.getSymB(masterColumn(slaveCol)) : slave.getSymB(slaveCol);
    }

    private boolean isReadFromMaster(int slaveCol) {
        return slaveCol >= slaveValuesKeysSplit && slave != nullRecord;
    }

    private int masterColumn(int slaveCol) {
        return keyColumnsToMaster.getColumnIndexFactored(slaveCol - slaveValuesKeysSplit);
    }
}
