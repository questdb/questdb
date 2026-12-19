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

package io.questdb.legacy.griffin.engine.join;

import io.questdb.cairo.sql.Record;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The RIGHT and FULL joins with join keys that a nested loop LEFT join without join keys runs after,
 * although the query writes them after it. For a right row without a match, such an outer join returns
 * one row with NULL in every column of the tables written before it, the columns of the LEFT join
 * included. Run first, the LEFT join never sees that row. Run after the outer join, it must return the
 * row once with NULL in its own columns instead of evaluating its ON clause, which may be true for NULL,
 * as <code>NULL &gt;= NULL</code> is.
 * <p>
 * The LEFT join consults the records of the outer joins for each master row. Every join between an outer
 * join and the LEFT join reads its master row by row, so the record of the outer join describes the row
 * that the LEFT join reads: SqlOptimiser lets only INNER, CROSS and LEFT joins and keyed RIGHT and FULL
 * joins be written after such a LEFT join, and none of them moves a master that is a join to the side it
 * hashes, as a join cannot return its rows by row id. A later outer join that NULL-extends its own left
 * side is in the list too.
 * <p>
 * When a strict {@link MaterializedRecordCursorFactory} wraps the master between an outer join and the
 * LEFT join (for example, a post-outer CROSS JOIN carrying a non-copyable column over a stream GROUP BY),
 * replaying copied rows after a rewind leaves the underlying outer join cursor at EOF with
 * {@code hasMaster() == false}. The materialization boundary therefore captures the highest written
 * join-model index of any outer join that NULL-extended each copied row ({@link #maxNullExtendedIndex()})
 * and replays it per row: a moved LEFT join at {@code leftJoinIndex} sees a row as NULL-extended iff the
 * captured index exceeds {@code leftJoinIndex}.
 * <p>
 * A WHERE or INNER join filter that is a runtime constant gates the joins below it, see
 * RuntimeConstGateRecordCursorFactory. A false gate returns no row and opens none of the joins below it, so an
 * outer join below it has no cursor in that execution, or the one of an earlier execution. The LEFT join then
 * reads only the rows that a RIGHT or FULL join above the gate returns without a master row. Such an outer join
 * runs after the one below the gate, so the query writes it after that one, and after the LEFT join, which puts
 * it in the list. As it NULL-extends each of those rows, the check returns true for them whatever the outer
 * join below the gate holds, and leaves that join out while it has no record.
 */
public final class OuterJoinNullCheck {
    private final int leftJoinIndex;
    private final @Nullable MaterializedRecordCursorFactory materializedSource;
    private final IntList recordIndexes = new IntList();
    private final ObjList<Record> records = new ObjList<>();
    private final IntList sourceIndexes = new IntList();
    private final ObjList<OuterJoinRecordSource> sources = new ObjList<>();

    public OuterJoinNullCheck(int leftJoinIndex, @Nullable MaterializedRecordCursorFactory materializedSource) {
        this.leftJoinIndex = leftJoinIndex;
        this.materializedSource = materializedSource;
    }

    public void add(OuterJoinRecordSource source, int joinIndex) {
        sources.add(source);
        sourceIndexes.add(joinIndex);
    }

    // Returns true when an outer join NULL-extended the tables written before it in the current master row.
    boolean isNullExtended() {
        if (materializedSource != null && materializedSource.maxNullExtendedOuterJoinIndex() > leftJoinIndex) {
            return true;
        }
        for (int i = 0, n = records.size(); i < n; i++) {
            if (isRecordNullExtended(records.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    // Returns the highest written join-model index among outer joins that NULL-extended the current row,
    // or -1 when no tracked outer join NULL-extended it.
    int maxNullExtendedIndex() {
        int maxIndex = materializedSource != null ? materializedSource.maxNullExtendedOuterJoinIndex() : -1;
        for (int i = 0, n = records.size(); i < n; i++) {
            final int joinIndex = recordIndexes.getQuick(i);
            if (joinIndex > maxIndex && isRecordNullExtended(records.getQuick(i))) {
                maxIndex = joinIndex;
            }
        }
        return maxIndex;
    }

    // Reads the records of the outer joins. The LEFT join (or MaterializedRecordCursor) calls this once its
    // master/base cursor is open, which opens the cursors of the outer joins, except those below a false gate:
    // an outer join that never opened a cursor has no record, and the check leaves it out, see the class comment.
    void of() {
        records.clear();
        recordIndexes.clear();
        for (int i = 0, n = sources.size(); i < n; i++) {
            final Record record = sources.getQuick(i).getOuterJoinRecord();
            if (record != null) {
                assert record instanceof RightOuterJoinRecord || record instanceof FullOuterJoinRecord;
                records.add(record);
                recordIndexes.add(sourceIndexes.getQuick(i));
            }
        }
    }

    private static boolean isRecordNullExtended(Record record) {
        if (record instanceof RightOuterJoinRecord rightJoinRecord) {
            return !rightJoinRecord.hasMaster();
        }
        return !((FullOuterJoinRecord) record).hasMaster();
    }
}
