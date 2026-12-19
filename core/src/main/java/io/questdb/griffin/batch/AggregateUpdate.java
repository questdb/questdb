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

import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.std.ObjList;

/**
 * The update of a group's aggregates with one row, one function after another, which a wait in an argument of a
 * function interrupts: the same call made again resumes at that function, the functions before it updated and the
 * values its arguments computed before the wait memoized. A completed update clears the memoized values of
 * {@code arguments}, for the next row to compute its own. An {@link AggregateState} with saved arguments and a
 * {@link BatchWindowJoin} whose aggregates can wait update their groups this way.
 */
final class AggregateUpdate {
    private final ObjList<MemoizerFunction> arguments;
    private final ObjList<GroupByFunction> functions;
    // the function an interrupted update resumes at, -1 between updates
    private int function = -1;

    AggregateUpdate(ObjList<GroupByFunction> functions, ObjList<MemoizerFunction> arguments) {
        this.functions = functions;
        this.arguments = arguments;
    }

    /**
     * Drops the values the arguments memoized, which a caller does after evaluating them for anything but an update.
     */
    void clearArguments() {
        for (int i = 0, n = arguments.size(); i < n; i++) {
            arguments.getQuick(i).clearMemo();
        }
    }

    /**
     * Whether a wait interrupted the last update, which the next call with the same row resumes.
     */
    boolean isInterrupted() {
        return function >= 0;
    }

    /**
     * Forgets an interrupted update, as an execution ends.
     */
    void reset() {
        function = -1;
    }

    /**
     * Updates the aggregates of {@code value} with the row of {@code record}. {@link Mode#FIRST} starts a new group,
     * {@link Mode#RETAINED} a new group in a value that holds an earlier one, see
     * {@link GroupByFunction#recomputeFirst}, and {@link Mode#NEXT} adds the row to the group.
     */
    void update(MapValue value, Record record, long rowId, Mode mode) {
        if (function < 0) {
            function = 0;
        }
        for (int n = functions.size(); function < n; function++) {
            final GroupByFunction aggregate = functions.getQuick(function);
            switch (mode) {
                case FIRST -> aggregate.computeFirst(value, record, rowId);
                case RETAINED -> aggregate.recomputeFirst(value, record, rowId);
                case NEXT -> aggregate.computeNext(value, record, rowId);
            }
        }
        function = -1;
        clearArguments();
    }

    void updateGroup(MapValue value, Record record, long rowId) {
        update(value, record, rowId, value.isNew() ? Mode.FIRST : Mode.NEXT);
    }

    enum Mode {FIRST, RETAINED, NEXT}
}
