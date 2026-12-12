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

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.plan.logical.LogicalPlan;

/**
 * Checks the SQL of a materialized view while {@link SqlCompiler#compileMatViewSql} compiles it, as ALTER
 * MATERIALIZED VIEW ... AS checks its new SQL against the view: once on the bound query, then on the columns the
 * query produces.
 */
public interface MatViewQueryValidator {

    /**
     * Checks the columns the compiled query produces.
     *
     * @param queryMetadata           the query's columns
     * @param hasGeneratedColumnNames true when the SQL relies on generated column names, so that refresh copies its
     *                                columns by position
     */
    void validateMetadata(RecordMetadata queryMetadata, boolean hasGeneratedColumnNames) throws SqlException;

    /**
     * Checks the bound query, before the compiler optimises it and generates its factory.
     *
     * @param root             the plan the binder built for the query
     * @param executionContext the context the query compiles under
     */
    void validatePlan(LogicalPlan root, SqlExecutionContext executionContext) throws SqlException;
}
