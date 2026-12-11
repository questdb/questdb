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


package io.questdb.griffin;

import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.LowerCaseCharSequenceHashSet;

/**
 * The validation of a materialized view's SQL that RESUME runs, see {@link io.questdb.cairo.mv.MatViewResume}. The
 * planner that compiles the RESUME statement brings its own, so that the view's SQL validates as that planner
 * refreshes the view: {@link MatViewSqlValidator} for the logical-plan planner.
 */
public interface MatViewSqlValidation {

    /**
     * Returns the bare select-list names of the view's SQL, once the SQL parsed, for a validation that reads bare
     * names as columns of a view that is not passthrough; empty otherwise. Names compare without regard to case.
     */
    LowerCaseCharSequenceHashSet getBareSelectNames();

    /**
     * Returns the error of the parse or the compile that failed.
     */
    CharSequence getError();

    /**
     * Returns the columns the view's query produces, once {@link #isCompiled()}.
     */
    RecordMetadata getQueryMetadata();

    /**
     * Returns true when the view's SQL relies on generated column names, once the SQL parsed.
     */
    boolean hasGeneratedColumnNames();

    boolean isCompiled();

    /**
     * Validates the SQL of the view, compiling it only when {@code isCompiling} is set; otherwise only parses it.
     * With {@code isReadingBareNamesAsColumns} set, as for RESUME, the compile reads every bare name as a column.
     *
     * @throws io.questdb.cairo.CairoException an authorization error, a cancellation or a timeout
     */
    void validate(
            MatViewDefinition viewDefinition,
            boolean isCompiling,
            boolean isReadingBareNamesAsColumns,
            SqlExecutionContext executionContext
    ) throws SqlException;
}
