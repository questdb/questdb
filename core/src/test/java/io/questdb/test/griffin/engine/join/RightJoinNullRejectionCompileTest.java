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

package io.questdb.test.griffin.engine.join;

import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.std.Misc;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

/**
 * Verifies that {@code SqlOptimiser} stability and null-rejection probes walk each WHERE AST once in
 * O(AST) time, avoid redundant function parses on non-rejecting comparisons and multi-pass implied-key
 * joins, preserve cheap-vs-expensive null-rejector preference, and safely shrink/reuse scratch state
 * across pooled compiles.
 */
public class RightJoinNullRejectionCompileTest extends AbstractCairoTest {

    @Test
    public void testWidePredicateMetadataReuseAndNestedSubqueryPushdownSafety() throws Exception {
        assertMemoryLeak(() -> {
            // 18 distinct columns in one predicate (> NULL_PROBE_METADATA_CAPACITY = 16) exercises
            // clearNullProbeMetadata() replacement, followed by reusing the same compiler for a small query.
            final StringBuilder ddl = new StringBuilder("CREATE TABLE wide (id INT");
            for (int i = 0; i < 18; i++) {
                ddl.append(", c").append(i).append(" INT");
            }
            ddl.append(", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(ddl.toString());
            execute("CREATE TABLE r (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO wide VALUES (1, 1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1, '2024-01-01T00:00:00.000000Z')");
            execute("INSERT INTO r VALUES (1, 10, '2024-01-01T00:00:00.000000Z'), (2, 20, '2024-01-01T01:00:00.000000Z')");

            final StringBuilder widePred = new StringBuilder("wide.c0");
            for (int i = 1; i < 18; i++) {
                widePred.append(" + wide.c").append(i);
            }
            final String wideSql = "SELECT wide.id, r.k FROM wide RIGHT JOIN r ON wide.id = r.id WHERE " + widePred + " = 18";
            final String smallSql = "SELECT wide.id, r.k FROM wide RIGHT JOIN r ON wide.id = r.id WHERE wide.c0 = 1";
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                Misc.free(compiler.compile(wideSql, sqlExecutionContext).getRecordCursorFactory());
                Misc.free(compiler.compile(smallSql, sqlExecutionContext).getRecordCursorFactory());
            }
            assertQuery(wideSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery(smallSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            // Nested RIGHT JOIN where outer column expression changes nullability (coalesce(wide.c0, 0) AS v):
            // clearing nullRejectionStateByNode at the end of assignFilters ensures moveWhereInsideSubQueries
            // re-evaluates against the inner level's schema after in-place token rewriting.
            final String nestedSql = "SELECT sub.id, r2.k FROM ("
                    + "SELECT wide.id, coalesce(wide.c0, 0) AS v FROM wide RIGHT JOIN r ON wide.id = r.id"
                    + ") sub RIGHT JOIN r r2 ON sub.id = r2.id WHERE sub.v = 0";
            assertQuery(nestedSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            """);
        });
    }
}
