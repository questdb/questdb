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

import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;

public class RightOuterJoinRecord extends JoinRecord {
    protected final Record nullRecord;
    private Record flappingMaster;

    public RightOuterJoinRecord(int split, Record nullRecord) {
        super(split);
        this.nullRecord = nullRecord;
    }

    /**
     * The record of a cursor over a RIGHT or FULL join, read directly or through a filter.
     */
    static RightOuterJoinRecord ofCursor(RecordCursor cursor) {
        final Record record = cursor.getRecord();
        assert record instanceof RightOuterJoinRecord : "the cursor reads no RIGHT or FULL join";
        return (RightOuterJoinRecord) record;
    }

    public void of(Record master, Record slave) {
        super.of(master, slave);
        this.flappingMaster = master;
    }

    void hasMaster(boolean value) {
        if (value) {
            master = flappingMaster;
        } else {
            master = nullRecord;
        }
    }

    boolean hasMaster() {
        return master != nullRecord;
    }
}
