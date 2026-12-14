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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlParser;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.griffin.model.IQueryModel;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Sinkable;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Ignore;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.test.tools.TestUtils.getSystemTablesCount;

@SuppressWarnings("ForLoopReplaceableByForEach")
public class SqlParserTest extends AbstractSqlParserTest {
    private static final List<String> frameTypes = Arrays.asList("rows  ", "groups", "range ");
    private static final List<String> outerJoinTypes = Arrays.asList("left", "right", "full");

    @Test
    public void test2Between() throws Exception {
        assertQuery(
                "select-choose t from (select [t, tt] from x where t between ('2020-01-01', '2021-01-02') and tt between ('2021-01-02', '2021-01-31'))",
                "select t from x where t between '2020-01-01' and '2021-01-02' and tt between '2021-01-02' and '2021-01-31'",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testACBetweenOrClause() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between 12 preceding or 23 following) from xyz",
                78,
                "'and' expected"
        );
    }

    @Test
    public void testACCurrentCurrentClause() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between current row and current row exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between current row and current row) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACCurrentExprFollowingClause() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between current row and 4 + 3 following exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between current row and 4+3 following) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACCurrentExprPrecedingClause() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between current row and 4+3 preceding) from xyz",
                85,
                "frame starting from CURRENT ROW must end with CURRENT ROW or FOLLOWING"
        );
    }

    @Test
    public void testACCurrentRowsUnboundedFollowingClause() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between current rows and unbounded following) from xyz",
                73,
                "'row' expected"
        );
    }

    @Test
    public void testACCurrentUnboundedFollowingClause() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between current row and unbounded following exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between current row and unbounded following) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACCurrentUnboundedPrecedingClause() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between current row and unbounded preceding) from xyz",
                91,
                "frame end cannot be UNBOUNDED PRECEDING, use UNBOUNDED FOLLOWING"
        );
    }

    @Test
    public void testACExprFollowingExprFollowingClause() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between 12 following and 23 following exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between 12 following and 23 following) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprFollowingExprFollowingClauseValid() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between 22 following and 3 following exclude no others) from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between 22 following and 3 following) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprFrameEndUnboundedProceeding() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between 2 following and unbounded preceding) from xyz",
                91,
                "frame end cannot be UNBOUNDED PRECEDING, use UNBOUNDED FOLLOWING",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprFrameStartCurrentRowWithProceeding() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between current row and 2 preceding) from xyz",
                83,
                "frame starting from CURRENT ROW must end with CURRENT ROW or FOLLOWING",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprFrameStartFollowingWithProceeding() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between 2 following and 2 preceding) from xyz",
                83,
                "frame starting from FOLLOWING must end with FOLLOWING",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprFrameStartUnboundedFollowing() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between unbounded following and 3 preceding) from xyz",
                75,
                "frame start cannot be UNBOUNDED FOLLOWING, use UNBOUNDED PRECEDING",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprInvalidExprFollowingClause() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between 12 something and 23 following) from xyz",
                68,
                "'preceding' or 'following' expected"
        );
    }

    @Test
    public void testACExprPrecedingCurrentClause() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between 1 preceding and current row exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between 1 preceding and current row) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprPrecedingCurrentInvalidClause() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between 12 preceding and current rows) from xyz",
                90,
                "'row' expected"
        );
    }

    @Test
    public void testACExprPrecedingExprFollowingClause() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between 10 preceding and 10 following exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between 10 preceding and 10 following) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprPrecedingExprFollowingClausePos() throws Exception {
        createModelsAndRun(
                () -> {
                    sink.clear();
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        for (String frameType : frameTypes) {
                            ExecutionModel model = compiler.generateExecutionModel(
                                    "select a,b, f(c) over (partition by b order by ts #FRAME between 10 preceding and 10 following) from xyz".replace("#FRAME", frameType),
                                    sqlExecutionContext
                            );
                            ObjList<QueryColumn> columns = model.getQueryModel().getBottomUpColumns();
                            Assert.assertEquals(3, columns.size());

                            QueryColumn ac = columns.getQuick(2);
                            Assert.assertTrue(ac.isWindowExpression());
                            WindowExpression ac2 = (WindowExpression) ac;

                            // start of window expr position
                            Assert.assertEquals(65, ac2.getRowsLoExprPos());
                            Assert.assertEquals(68, ac2.getRowsLoKindPos());

                            // end of window expr position
                            Assert.assertEquals(82, ac2.getRowsHiExprPos());
                            Assert.assertEquals(85, ac2.getRowsHiKindPos());
                        }
                    }
                },
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );

    }

    @Test
    public void testACExprPrecedingExprInvalidClause() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between 12 preceding and 23 something1) from xyz",
                85,
                "'preceding' or 'following' expected"
        );
    }

    @Test
    public void testACExprPrecedingExprPrecedingClause() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between 28 preceding and 12 preceding exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between 28 preceding and 12 preceding) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprPrecedingExprPrecedingClauseValid1() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between 20 preceding and 10 preceding exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between 20 preceding and 10 preceding) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprPrecedingExprPrecedingClauseValid2() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between 10 preceding and 20 preceding exclude no others) from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between 10 preceding and 20 preceding) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprPrecedingExprPrecedingClauseValidUnion() throws Exception {
        assertWindowQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz timestamp (ts)) union all select-window a, b, f(c) f over (partition by b order by ts #FRAME between 10 preceding and 20 preceding exclude no others) from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a, b, c from xyz" +
                        " union all " +
                        "select a,b, f(c) over (partition by b order by ts #FRAME between 10 preceding and 20 preceding) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprPrecedingUnboundedFollowingClause() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between 1 / 1 preceding and unbounded following exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between 1/1 preceding and unbounded following) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprPrecedingUnboundedFollowingExcludeCurrentRowClause() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between 0 + 1 preceding and unbounded following exclude current row) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between 0+1 preceding and unbounded following exclude current row) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprPrecedingUnboundedFollowingExcludeCurrentRowInvalid() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between -1 preceding and unbounded following exclude current table) from xyz",
                118,
                "'row' expected"
        );
    }

    @Test
    public void testACExprPrecedingUnboundedFollowingExcludeGroupClause() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between 1 + 0 preceding and unbounded following exclude group) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between 1+0 preceding and unbounded following exclude group) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprPrecedingUnboundedFollowingExcludeInvalid() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between -1 preceding and unbounded following exclude other) from xyz",
                110,
                "'current row', 'group', 'ties' or 'no others' expected after 'exclude'"
        );
    }

    @Test
    public void testACExprPrecedingUnboundedFollowingExcludeMissing() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between -1 preceding and unbounded following exclude) from xyz",
                109,
                "'current row', 'group', 'ties' or 'no others' expected after 'exclude'"
        );
    }

    @Test
    public void testACExprPrecedingUnboundedFollowingExcludeNoOthersClause() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between 1 + 1 preceding and unbounded following exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between 1+1 preceding and unbounded following exclude no others) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprPrecedingUnboundedFollowingExcludeNoOthersInvalid() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between -1 preceding and unbounded following exclude no prisoners) from xyz",
                113,
                "'others' expected"
        );
    }

    @Test
    public void testACExprPrecedingUnboundedFollowingExcludeTiesClause() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between 1 / 1 preceding and unbounded following exclude ties) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between 1/1 preceding and unbounded following exclude ties) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACExprPrecedingUnboundedPrecedingClause() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between -1 preceding and unbounded preceding) from xyz",
                92,
                "frame end cannot be UNBOUNDED PRECEDING, use UNBOUNDED FOLLOWING"
        );
    }

    @Test
    public void testACGroupFrameRejectsTimeUnits() throws Exception {
        assertSyntaxError(
                "select a,b, f(c) over (partition by b order by a groups 10 day preceding) from xyz",
                59,
                "time units are only valid with RANGE frames, not ROWS or GROUPS"
        );

        assertSyntaxError(
                "select a,b, f(c) over (partition by b order by a groups between unbounded preceding and 10 day following) from xyz",
                91,
                "time units are only valid with RANGE frames, not ROWS or GROUPS"
        );
    }

    @Test
    public void testACGroupsWithMissingOrderBy() throws Exception {
        assertSyntaxError(
                "select a,b, f(c) over (partition by b groups) from xyz",
                38,
                "GROUPS mode requires an ORDER BY clause"
        );
    }

    @Test
    public void testACRangeFrameAcceptsTimeUnits() throws Exception {
        String[] unitsAndValues = new String[]{
                "microsecond",
                "microseconds",
                "millisecond",
                "milliseconds",
                "second",
                "seconds",
                "minute",
                "minutes",
                "hour",
                "hours",
                "day",
                "days"
        };
        for (int i = 0; i < unitsAndValues.length; i++) {
            String expectedUnit = unitsAndValues[i].replaceAll("s$", "");
            assertQuery(
                    ("select-window a, b, f(c) f over (partition by b order by ts range between 10 #unit preceding and current row exclude no others) " +
                            "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))")
                            .replace("#unit", expectedUnit),
                    "select a,b, f(c) over (partition by b order by ts range 10 #unit preceding) from xyz"
                            .replace("#unit", expectedUnit),
                    modelOf("xyz")
                            .col("a", ColumnType.INT)
                            .col("b", ColumnType.INT)
                            .col("c", ColumnType.INT)
                            .timestamp("ts")
            );

            assertQuery(
                    ("select-window a, b, f(c) f over (partition by b order by ts range between 10 #unit preceding and 1 #unit following exclude no others) " +
                            "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))")
                            .replace("#unit", expectedUnit),
                    "select a,b, f(c) over (partition by b order by ts range between 10 #unit preceding and 1 #unit following) from xyz"
                            .replace("#unit", expectedUnit),
                    modelOf("xyz")
                            .col("a", ColumnType.INT)
                            .col("b", ColumnType.INT)
                            .col("c", ColumnType.INT)
                            .timestamp("ts")
            );
        }
    }

    @Test
    public void testACRangeRequiredOrderByOnNonDefaultFrameBoundaries() throws Exception {
        assertSyntaxError(
                "select a,b, f(c) over (partition by b range 1 preceding ) from xyz",
                38,
                "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column"
        );

        assertSyntaxError(
                "select a,b, f(c) over (partition by b range between 1 preceding and 1 following ) from xyz",
                38,
                "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column"
        );

        assertSyntaxError(
                "select a,b, f(c) over (partition by b range between unbounded preceding and 1 following ) from xyz",
                38,
                "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column"
        );
    }

    @Test
    public void testACRejectsWrongExclusionMode() throws Exception {
        assertWindowSyntaxError(
                "select a,b, avg(c) over (partition by b order by ts #FRAME UNBOUNDED PRECEDING EXCLUDE WHAT) from xyz",
                87,
                "'current row', 'group', 'ties' or 'no others' expected after 'exclude'",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACRequiredNonNegativePrecedingAndFollowingValues() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME -1 preceding) from xyz",
                57,
                "non-negative integer expression expected",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );

        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between -1 preceding and 1 following) from xyz",
                65,
                "non-negative integer expression expected",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );

        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between 1 preceding and -1 following) from xyz",
                81,
                "non-negative integer expression expected",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACRowsFrameRejectsTimeUnits() throws Exception {
        assertSyntaxError(
                "select a,b, f(c) over (partition by b rows 10 day preceding) from xyz",
                46,
                "time units are only valid with RANGE frames, not ROWS or GROUPS"
        );

        assertSyntaxError(
                "select a,b, f(c) over (partition by b rows between unbounded preceding and 10 day following) from xyz",
                78,
                "time units are only valid with RANGE frames, not ROWS or GROUPS"
        );
    }

    @Test
    public void testACShorthandCurrentRow() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between current row and current row exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME current row) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACShorthandExprFollowing() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME 12 following) from xyz",
                60,
                "single-bound frame specification requires PRECEDING, use BETWEEN for FOLLOWING",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACShorthandExprPreceding() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between 12 preceding and current row exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME 12 preceding) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACShorthandUnboundedFollowing() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME unbounded following) from xyz",
                67,
                "frame start cannot be UNBOUNDED FOLLOWING, use UNBOUNDED PRECEDING"
        );
    }

    @Test
    public void testACShorthandUnboundedPreceding() throws Exception {
        assertQuery(
                "select-window a, b, f(c) f over (partition by b order by ts groups between unbounded preceding and current row exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts GROUPS unbounded preceding) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );

        assertQuery(
                "select-window a, b, f(c) f over (partition by b order by ts rows between unbounded preceding and current row exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts ROWS unbounded preceding) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );

        assertQuery(
                "select-window a, b, f(c) f over (partition by b order by ts) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts RANGE unbounded preceding) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACUnboundedFollowingUnboundedPrecedingClause() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between unbounded following and unbounded preceding) from xyz",
                75,
                "frame start cannot be UNBOUNDED FOLLOWING, use UNBOUNDED PRECEDING"
        );
    }

    @Test
    public void testACUnboundedPrecedingCurrentClause() throws Exception {
        assertQuery(
                "select-window a, b, f(c) f over (partition by b order by ts groups between unbounded preceding and current row exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts GROUPS between unbounded preceding and current row) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );

        assertQuery(
                "select-window a, b, f(c) f over (partition by b order by ts rows between unbounded preceding and current row exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts ROWS between unbounded preceding and current row) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );

        assertQuery(
                "select-window a, b, f(c) f over (partition by b order by ts) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts RANGE between unbounded preceding and current row) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACUnboundedPrecedingExprFollowingClause() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between unbounded preceding and 10 following exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between unbounded preceding and 10 following) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACUnboundedPrecedingUnboundedFollowingClause() throws Exception {
        assertWindowQuery(
                "select-window a, b, f(c) f over (partition by b order by ts #FRAME between unbounded preceding and unbounded following exclude no others) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts #FRAME between unbounded preceding and unbounded following) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testACUnboundedPrecedingUnboundedPrecedingClause() throws Exception {
        assertWindowSyntaxError(
                "select a,b, f(c) over (partition by b order by ts #FRAME between unbounded preceding and unbounded preceding) from xyz",
                99,
                "frame end cannot be UNBOUNDED PRECEDING, use UNBOUNDED FOLLOWING"
        );
    }

    @Test
    public void testACWrongFrameTypeUsed() throws Exception {
        assertSyntaxError(
                "select a,b, f(c) over (partition by b order by ts rangez ) from xyz",
                50,
                "'rows', 'range', 'groups', 'cumulative' or ')' expected"
        );
    }

    @Test
    public void testAggregateFunctionExpr() throws SqlException {
        assertQuery(
                "select-group-by sum(max(x) + 2) sum, f(x) f from (select [x] from long_sequence(10))",
                "select sum(max(x) + 2), f(x) from long_sequence(10)"
        );
    }

    @Test
    public void testAggregateOperationExpr() throws SqlException {
        assertQuery(
                "select-group-by sum(max(x) + 2) sum, x + 1 column from (select [x] from long_sequence(10))",
                "select sum(max(x) + 2), x + 1 from long_sequence(10)"
        );
    }

    @Test
    public void testAliasInExplicitGroupByFormula() throws SqlException {
        // table alias in group-by formula should be replaced to align with "choose" model
        assertQuery(
                "select-virtual count from (select-group-by [count(event1) count, event1 + event column] event1 + event column, count(event1) count from (select-choose [a.event event1, b.event event] b.event event, a.event event1 from (select [event, created] from telemetry a timestamp (created) join (select [event, created] from telemetry b timestamp (created) where event < 1) b on b.created = a.created where event > 0) a) a) a",
                """
                        select
                            count(a.event)
                            from
                            telemetry as a
                            inner join telemetry as b on a.created = b.created
                                    where
                            a.event > 0
                            and b.event < 1
                            group by
                            a.event + b.event""",
                modelOf("telemetry").timestamp("created").col("event", ColumnType.SHORT)
        );
    }

    @Test
    public void testAliasInImplicitGroupByFormula() throws SqlException {
        // table alias in group-by formula should be replaced to align with "choose" model
        assertQuery(
                "select-group-by event1 + event column, count(event1) count from (select-choose [b.event event, a.event event1] b.event event, a.event event1 from (select [event, created] from telemetry a timestamp (created) join (select [event, created] from telemetry b timestamp (created) where event < 1) b on b.created = a.created where event > 0) a) a",
                """
                        select\s
                          a.event + b.event,
                          count(a.event)
                        from
                          telemetry as a
                          inner join telemetry as b on a.created = b.created
                        where
                          a.event > 0
                          and b.event < 1
                        """,
                modelOf("telemetry").timestamp("created").col("event", ColumnType.SHORT)
        );
    }

    @Test
    public void testAliasSecondJoinTable() throws SqlException {
        final String expectedLeftFull = "select-choose tx.a a, tx.b b from (select [a, b, xid] from x tx #OUTER_JOIN_TYPE join select [yid, a, b] from y ty on yid = xid post-join-where ty.a = 1 or ty.b = 2) tx";
        assertQueryWithOuterJoinType(
                expectedLeftFull,
                "select-choose tx.a a, tx.b b from (select [a, b, xid] from x tx right join (select [yid, a, b] from y ty where a = 1 or b = 2) ty on yid = xid) tx",
                expectedLeftFull,
                "select tx.a, tx.b from x as tx #OUTER_JOIN_TYPE join y as ty on xid = yid where ty.a = 1 or ty.b=2",
                modelOf("x").col("xid", ColumnType.INT).col("a", ColumnType.INT).col("b", ColumnType.INT),
                modelOf("y").col("yid", ColumnType.INT).col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testAliasTopJoinTable() throws SqlException {
        assertQueryWithOuterJoinType(
                "select-choose tx.a a, tx.b b from (select [a, b, xid] from x tx #OUTER_JOIN_TYPE join select [yid] from y ty on yid = xid where a = 1 or b = 2) tx",
                "select-choose tx.a a, tx.b b from (select [a, b, xid] from x tx #OUTER_JOIN_TYPE join select [yid] from y ty on yid = xid post-join-where tx.a = 1 or tx.b = 2) tx",
                "select tx.a, tx.b from x as tx #OUTER_JOIN_TYPE join y as ty on xid = yid where tx.a = 1 or tx.b=2",
                modelOf("x").col("xid", ColumnType.INT).col("a", ColumnType.INT).col("b", ColumnType.INT),
                modelOf("y").col("yid", ColumnType.INT).col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testAliasWithKeyword() throws Exception {
        assertQuery(
                "select-choose x from (select [x] from x as where x > 1) as",
                "x \"as\" where x > 1",
                modelOf("x").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testAliasWithSpaceDoubleQuote() throws Exception {
        assertQuery(
                "select-choose x from (select [x] from x 'b a' where x > 1) 'b a'",
                "x \"b a\" where x > 1",
                modelOf("x").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testAliasWithSpaceX() throws Exception {
        assertSyntaxError("x 'a b' where x > 1", 0, "impossible type cast, invalid type");
    }

    @Test
    public void testAliasWithWildcard1() throws SqlException {
        assertQuery(
                "select-choose a a1, a, b from (select [a, b] from x)",
                "select a as a1, * from x",
                modelOf("x").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testAliasWithWildcard2() throws SqlException {
        assertQuery(
                "select-virtual a::long a1, a, b from (select [a, b] from x)",
                "select a::long as a1, * from x",
                modelOf("x").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testAliasWithWildcard3() throws SqlException {
        assertQuery(
                "select-virtual a::long a1, a, b from (select [a, b] from x)",
                "select cast(a as long) a1, * from x",
                modelOf("x").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testAliasWithWildcard4() throws SqlException {
        assertQuery(
                "select-virtual a, b, a::long a1 from (select [a, b] from x)",
                "select *, cast(a as long) a1 from x",
                modelOf("x").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testAlterViewSyntax() throws Exception {
        assertMemoryLeak(() -> {
            engine.execute("create view v1 as select 42");
            drainWalAndViewQueues();

            assertQuery("alter")
                    .noLeakCheck()
                    .fails(5, "'table' or 'materialized' or 'live' or 'view' expected");

            assertQuery("alter view")
                    .noLeakCheck()
                    .fails(10, "view name expected");

            assertQuery("alter view v1")
                    .noLeakCheck()
                    .fails(13, "'as' expected");

            assertQuery("alter view v1 as")
                    .noLeakCheck()
                    .fails(16, "'(' or 'with' or 'select' expected");

            assertQuery("alter view v1 as (")
                    .noLeakCheck()
                    .fails(18, "'with' or 'select' expected");

            assertQuery("alter view v1 as select")
                    .noLeakCheck()
                    .fails(23, "[distinct] column expected");

            assertQuery("alter view v1 as (select")
                    .noLeakCheck()
                    .fails(24, "[distinct] column expected");

            assertQuery("alter view v1 as (select 42")
                    .noLeakCheck()
                    .fails(27, "')' expected");

            assertQuery("alter view v1 as bla")
                    .noLeakCheck()
                    .fails(17, "table does not exist [table=bla]");

            assertQuery("alter view v1 as select * from bla")
                    .noLeakCheck()
                    .fails(31, "table does not exist [table=bla]");
        });
    }

    @Test
    public void testAmbiguousColumn() throws Exception {
        assertSyntaxError(
                "orders join customers on customerId = customerId", 25, "Ambiguous",
                modelOf("orders").col("customerId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testAsOfJoin() throws SqlException {
        assertQuery(
                "select-choose t.timestamp timestamp, t.tag tag, q.timestamp timestamp1 from (select [timestamp, tag] from trades t timestamp (timestamp) asof join select [timestamp] from quotes q timestamp (timestamp) where tag = null) t",
                "trades t ASOF JOIN quotes q WHERE tag = null",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL),
                modelOf("quotes").timestamp()
        );
    }

    @Test
    public void testAsOfJoinColumnAliasNull() throws SqlException {
        assertQuery(
                "select-choose customerId, kk, count from (select-group-by [customerId, kk, count() count] customerId, kk, count() count from (select-choose [c.customerId customerId, o.customerId kk] c.customerId customerId, o.customerId kk from (select [customerId] from customers c asof join select [customerId] from orders o on o.customerId = c.customerId post-join-where o.customerId = null) c) c) limit 10",
                "(select c.customerId, o.customerId kk, count() from customers c" +
                        " asof join orders o on c.customerId = o.customerId) " +
                        " where kk = null limit 10",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testAsOfJoinOrder() throws Exception {
        assertQuery(
                "select-choose c.customerId customerId, e.employeeId employeeId, o.customerId customerId1 from (select [customerId] from customers c asof join select [employeeId] from employees e on e.employeeId = c.customerId join select [customerId] from orders o on o.customerId = c.customerId) c",
                "customers c" +
                        " asof join employees e on c.customerId = e.employeeId" +
                        " join orders o on c.customerId = o.customerId",
                modelOf("customers").col("customerId", ColumnType.SYMBOL),
                modelOf("employees").col("employeeId", ColumnType.STRING),
                modelOf("orders").col("customerId", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testAsOfJoinOuterWhereClause() throws Exception {
        assertQuery(
                "select-choose trade_time, quote_time, trade_price, trade_size, quote_price, quote_size from (select-choose [trade.ts trade_time, book.ts quote_time, trade.price trade_price, trade.size trade_size, book.price quote_price, book.size quote_size] trade.ts trade_time, book.ts quote_time, trade.price trade_price, trade.size trade_size, book.price quote_price, book.size quote_size from (select [ts, price, size, sym] from trade asof join select [ts, price, size, sym] from book post-join-where trade.sym = book.sym and book.price != NaN))",
                """
                        select * from\s
                        (
                        select\s
                        trade.ts as trade_time,
                        book.ts as quote_time,
                        trade.price as trade_price,
                        trade.size as trade_size,
                        book.price as quote_price,
                        book.size as quote_size
                        from trade
                        asof join book
                        where trade.sym = book.sym
                        )
                        where quote_price != NaN;""",
                modelOf("trade")
                        .col("ts", ColumnType.TIMESTAMP)
                        .col("sym", ColumnType.SYMBOL)
                        .col("price", ColumnType.DOUBLE)
                        .col("size", ColumnType.LONG),
                modelOf("book")
                        .col("ts", ColumnType.TIMESTAMP)
                        .col("sym", ColumnType.SYMBOL)
                        .col("price", ColumnType.DOUBLE)
                        .col("size", ColumnType.LONG)
        );
    }

    @Test
    public void testAsOfJoinSubQuery() throws Exception {
        // execution order must be (src: SQL Server)
        //        1. FROM
        //        2. ON
        //        3. JOIN
        //        4. WHERE
        //        5. GROUP BY
        //        6. WITH CUBE or WITH ROLLUP
        //        7. HAVING
        //        8. SELECT
        //        9. DISTINCT
        //        10. ORDER BY
        //        11. TOP
        //
        // which means "where" clause for "e" table has to be explicitly as post-join-where
        assertQuery(
                "select-choose c.customerId customerId, e.blah blah, e.lastName lastName, e.employeeId employeeId, e.timestamp timestamp, o.customerId customerId1 from (select [customerId] from customers c asof join select [blah, lastName, employeeId, timestamp] from (select-virtual ['1' blah, lastName, employeeId, timestamp] '1' blah, lastName, employeeId, timestamp from (select [lastName, employeeId, timestamp] from employees) order by lastName) e on e.employeeId = c.customerId post-join-where e.lastName = 'x' and e.blah = 'y' join select [customerId] from orders o on o.customerId = c.customerId) c",
                "customers c" +
                        " asof join (select '1' blah, lastName, employeeId, timestamp from employees order by lastName) e on c.customerId = e.employeeId" +
                        " join orders o on c.customerId = o.customerId where e.lastName = 'x' and e.blah = 'y'",
                modelOf("customers")
                        .col("customerId", ColumnType.SYMBOL),
                modelOf("employees")
                        .col("employeeId", ColumnType.STRING)
                        .col("lastName", ColumnType.STRING)
                        .col("timestamp", ColumnType.TIMESTAMP),
                modelOf("orders")
                        .col("customerId", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testAsOfJoinSubQueryInnerPredicates() throws Exception {
        // which means "where" clause for "e" table has to be explicitly as post-join-where
        assertQuery(
                "select-choose c.customerId customerId, e.blah blah, e.lastName lastName, e.employeeId employeeId, e.timestamp timestamp, o.customerId customerId1 from " +
                        "(select [customerId] from customers c " +
                        "asof join select [blah, lastName, employeeId, timestamp] from " +
                        "(select-virtual ['1' blah, lastName, employeeId, timestamp] '1' blah, lastName, employeeId, timestamp from " +
                        "(select [lastName, employeeId, timestamp] from employees) " +
                        "order by lastName) e on e.employeeId = c.customerId post-join-where e.lastName = 'x' and e.blah = 'y' join select [customerId] from orders o on o.customerId = c.customerId) c",
                "customers c" +
                        " asof join (select '1' blah, lastName, employeeId, timestamp from employees order by lastName) e on c.customerId = e.employeeId" +
                        " join orders o on c.customerId = o.customerId and e.lastName = 'x' and e.blah = 'y'",
                modelOf("customers")
                        .col("customerId", ColumnType.SYMBOL),
                modelOf("employees")
                        .col("employeeId", ColumnType.STRING)
                        .col("lastName", ColumnType.STRING)
                        .col("timestamp", ColumnType.TIMESTAMP),
                modelOf("orders")
                        .col("customerId", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testAsOfJoinSubQuerySimpleAlias() throws Exception {
        assertQuery(
                "select-choose c.customerId customerId, a.blah blah, a.lastName lastName, a.customerId customerId1, a.timestamp timestamp from (select [customerId] from customers c asof join select [blah, lastName, customerId, timestamp] from (select-virtual ['1' blah, lastName, customerId, timestamp] '1' blah, lastName, customerId, timestamp from (select-choose [lastName, employeeId customerId, timestamp] lastName, employeeId customerId, timestamp from (select [lastName, employeeId, timestamp] from employees)) order by lastName) a on a.customerId = c.customerId) c",
                "customers c" +
                        " asof join (select '1' blah, lastName, employeeId customerId, timestamp from employees order by lastName) a on (customerId)",
                modelOf("customers")
                        .col("customerId", ColumnType.SYMBOL),
                modelOf("employees")
                        .col("employeeId", ColumnType.STRING)
                        .col("lastName", ColumnType.STRING)
                        .col("timestamp", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testAsOfJoinSubQuerySimpleNoAlias() throws Exception {
        assertQuery(
                "select-choose c.customerId customerId, _xQdbA0.blah blah, _xQdbA0.lastName lastName, _xQdbA0.customerId customerId1, _xQdbA0.timestamp timestamp from (select [customerId] from customers c asof join select [blah, lastName, customerId, timestamp] from (select-virtual ['1' blah, lastName, customerId, timestamp] '1' blah, lastName, customerId, timestamp from (select-choose [lastName, employeeId customerId, timestamp] lastName, employeeId customerId, timestamp from (select [lastName, employeeId, timestamp] from employees)) order by lastName) _xQdbA0 on _xQdbA0.customerId = c.customerId) c",
                "customers c" +
                        " asof join (select '1' blah, lastName, employeeId customerId, timestamp from employees order by lastName) on (customerId)",
                modelOf("customers").col("customerId", ColumnType.SYMBOL),
                modelOf("employees")
                        .col("employeeId", ColumnType.STRING)
                        .col("lastName", ColumnType.STRING)
                        .col("timestamp", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testAsOfJoinTolerance() throws Exception {
        assertQuery(
                "select-choose t.timestamp timestamp, t.tag tag, q.timestamp timestamp1, q.tag tag1 from (select [timestamp, tag] from trades t timestamp (timestamp) asof join select [timestamp, tag] from quotes q timestamp (timestamp) on q.tag = t.tag tolerance 10m post-join-where q.tag = null) t",
                "select * from trades t ASOF JOIN quotes q on tag TOLERANCE 10m WHERE q.tag is null",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL),
                modelOf("quotes").timestamp().col("tag", ColumnType.SYMBOL)
        );


        execute("create table trades (timestamp timestamp, tag symbol) timestamp(timestamp)");
        execute("create table quotes (timestamp timestamp, tag symbol) timestamp(timestamp)");
        assertQuery("select * from trades t ASOF JOIN quotes q on tag TOLERANCE 10")
                .fails(61, "expected interval qualifier");

        assertQuery("select * from trades t ASOF JOIN quotes q on tag TOLERANCE 10X")
                .fails(59, "unsupported TOLERANCE unit [unit=X]");

        assertQuery("select * from trades t JOIN quotes q on tag TOLERANCE 10s")
                .fails(44, "TOLERANCE is only supported for ASOF and LT joins");

        assertQuery("select * from trades t ASOF JOIN quotes q on tag TOLERANCE")
                .fails(49, "ASOF JOIN TOLERANCE period expected");

        assertQuery("select * from trades t ASOF JOIN quotes q on tag TOLERANCE -5m")
                .fails(60, "ASOF JOIN TOLERANCE must be positive");

        assertQuery("select * from trades t ASOF JOIN quotes q on tag TOLERANCE $1")
                .fails(59, "ASOF JOIN TOLERANCE must be a constant");
    }

    @Test
    public void testAsOfToleranceMaximum() throws Exception {
        assertSyntaxError("select * from tab t1 asof join tab t2 tolerance " + (Integer.MAX_VALUE + 1L) + "U",
                48,
                "invalid tolerance value [value=2147483648U, maximum=2147483647U]",
                modelOf("tab").col("sym", ColumnType.SYMBOL).timestamp("ts")
        );

        // millis
        assertSyntaxError("select * from tab t1 asof join tab t2 tolerance " + (Integer.MAX_VALUE + 1L) + "T",
                48,
                "invalid tolerance value [value=2147483648T, maximum=2147483647T]",
                modelOf("tab").col("sym", ColumnType.SYMBOL).timestamp("ts")
        );

        // seconds
        assertSyntaxError("select * from tab t1 asof join tab t2 tolerance " + (Integer.MAX_VALUE + 1L) + "s",
                48,
                "invalid tolerance value [value=2147483648s, maximum=2147483647s]",
                modelOf("tab").col("sym", ColumnType.SYMBOL).timestamp("ts")
        );

        // minutes
        assertSyntaxError("select * from tab t1 asof join tab t2 tolerance " + (Integer.MAX_VALUE + 1L) + "m",
                48,
                "invalid tolerance value [value=2147483648m, maximum=2147483647m]",
                modelOf("tab").col("sym", ColumnType.SYMBOL).timestamp("ts")
        );

        // hours
        assertSyntaxError("select * from tab t1 asof join tab t2 tolerance " + (Integer.MAX_VALUE + 1L) + "h",
                48,
                "invalid tolerance value [value=2147483648h, maximum=2147483647h]",
                modelOf("tab").col("sym", ColumnType.SYMBOL).timestamp("ts")
        );

        // days - int overflow
        assertSyntaxError("select * from tab t1 asof join tab t2 tolerance " + (Integer.MAX_VALUE + 1L) + "d",
                48,
                "invalid tolerance value [value=2147483648d, maximum=106751991d]",
                modelOf("tab").col("sym", ColumnType.SYMBOL).timestamp("ts")
        );

        // days - overflow in micros
        assertSyntaxError("select * from tab t1 asof join tab t2 tolerance 106751992d",
                48,
                "tolerance value too high for given units [value=106751992d, maximum=106751991d]",
                modelOf("tab").col("sym", ColumnType.SYMBOL).timestamp("ts")
        );

        // weeks - int overflow
        assertSyntaxError("select * from tab t1 asof join tab t2 tolerance " + (Integer.MAX_VALUE + 1L) + "w",
                48,
                "invalid tolerance value [value=2147483648w, maximum=15250284w]",
                modelOf("tab").col("sym", ColumnType.SYMBOL).timestamp("ts")
        );

        // weeks - overflow in micros
        assertSyntaxError("select * from tab t1 asof join tab t2 tolerance 15250285w",
                48,
                "tolerance value too high for given units [value=15250285w, maximum=15250284w]",
                modelOf("tab").col("sym", ColumnType.SYMBOL).timestamp("ts")
        );
    }

    @Test
    public void testAtAsColumnAlias() throws Exception {
        assertQuery(
                "select-choose l at from (select [l] from testat timestamp (ts))",
                "select l at from testat",
                modelOf("testat").col("l", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testAtAsColumnName() throws Exception {
        assertQuery(
                "select-choose at from (select [at] from testat timestamp (ts))",
                "select at from testat",
                modelOf("testat").col("at", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testAtAsTableAlias() throws Exception {
        assertQuery(
                "select-choose l, ts from (select [l, ts] from testat at timestamp (ts)) at",
                "select at.l, at.ts from testat at",
                modelOf("testat").col("l", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testAtAsTableAliasInJoin() throws Exception {
        assertQuery(
                "select-choose at.l l, at.ts ts, at2.l l1, at2.ts ts1 from (select [l, ts] from testat at timestamp (ts) join select [l, ts] from testat at2 timestamp (ts) on at2.l = at.l) at",
                "select * from testat at join testat at2 on at.l = at2.l",
                modelOf("testat").col("l", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testAtAsTableAliasSingleColumn() throws Exception {
        assertQuery(
                "select-choose l from (select [l] from testat at timestamp (ts)) at",
                "select at.l from testat as at",
                modelOf("testat").col("l", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testAtAsTableAliasStar() throws Exception {
        assertQuery(
                "select-choose l, ts from (select [l, ts] from testat at timestamp (ts)) at",
                "select at.* from testat at",
                modelOf("testat").col("l", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testAtAsTableName() throws Exception {
        assertQuery(
                "select-choose at from (select [at] from at timestamp (ts))",
                "select at.at from at",
                modelOf("at").col("at", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testAtAsTableNameAndExpr() throws Exception {
        assertQuery(
                "select-virtual at + at column from (select [at] from at timestamp (ts))",
                "select (at.at + at) from at",
                modelOf("at").col("at", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testAtAsWithAlias() throws Exception {
        assertQuery(
                "select-choose l, ts from (select-choose [l, ts] l, ts from (select [l, ts] from testat timestamp (ts))) at",
                "with at as (select * from testat )  selecT * from at",
                modelOf("testat").col("l", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testBadAlias() throws Exception {
        assertIdentifierError("select 'a' ! ");
        assertIdentifierError("select 'a' } ");
        assertIdentifierError("select 'a' { ");
        assertIdentifierError("select 'a' ] ");
        assertIdentifierError("select 'a' ? ");
        assertIdentifierError("select 'a' @ ");
        assertSyntaxError("select 'a' ) ", 11, "unexpected token [)]");
        assertIdentifierError("select 'a' $ ");
        assertIdentifierError("select 'a' 0 ");
        assertIdentifierError("select 'a' 12 ");
        assertIdentifierError("select 'a' \"\" ");
        assertIdentifierError("select 'a' ''' ");
        assertIdentifierError("select 'a' '' ");
        assertIdentifierError("select 'a' ' ");
        assertIdentifierError("select 'a' ``` ");
        assertIdentifierError("select 'a' `` ");
        assertIdentifierError("select 'a' ` ");
    }

    @Test
    public void testBadTableExpression() throws Exception {
        assertSyntaxError(")", 0, "table name expected");
    }

    @Test
    public void testBaseTableNameInQuotes() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ts timestamp, v long) timestamp(ts) partition by day WAL;");
            execute("create materialized view x_view with base 'x' as (select ts, max(v) as max from x sample by 1d) partition by day;");
            execute("create materialized view x_view2 with base \"x\" as (select ts, max(v) as max from x sample by 1d) partition by day;");
        });
    }

    @Test
    public void testBaseTableNameWithPublicSchema() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ts timestamp, v long) timestamp(ts) partition by day WAL;");

            execute("create materialized view x_view with base public.x as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertTableExistence(true, engine.verifyTableName("x_view"));

            execute("create materialized view x_view2 with base \"public\".\"x\" as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertTableExistence(true, engine.verifyTableName("x_view2"));

            execute("create materialized view public.x_view3 with base \"public\".\"x\" as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertTableExistence(true, engine.verifyTableName("x_view3"));

            execute("create materialized view \"public\".\"x_view4\" with base \"public\".\"x\" as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertTableExistence(true, engine.verifyTableName("x_view4"));

            execute("create materialized view \"public.x_view5\" with base \"public\".\"x\" as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertTableExistence(true, engine.verifyTableName("public.x_view5"));

            execute("create materialized view \"public\" with base \"public\".\"x\" as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertTableExistence(true, engine.verifyTableName("public"));

            assertSyntaxError(
                    "create materialized view x_view5 with base 'dfc.x' as (select ts, max(v) as max from dfc.x sample by 1d) partition by day",
                    85,
                    "table does not exist [table=dfc.x]"
            );
            assertSyntaxError(
                    "create materialized view x_view5 with base public.",
                    50,
                    "table name expected"
            );
        });
    }

    @Test
    public void testBetween() throws Exception {
        assertQuery(
                "select-choose t from (select [t] from x where t between ('2020-01-01', '2021-01-02'))",
                "x where t between '2020-01-01' and '2021-01-02'",
                modelOf("x").col("t", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testBetweenInsideCast() throws Exception {
        assertQuery(
                "select-virtual (t between ('2020-01-01'::TIMESTAMP, '2021-01-02'))::INT + 1 column from (select [t] from x)",
                "select CAST(t between CAST('2020-01-01' AS TIMESTAMP) and '2021-01-02' AS INT) + 1 from x",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testBetweenUnfinished() throws Exception {
        assertSyntaxError(
                "select tt from x where t between '2020-01-01'",
                25,
                "too few arguments for 'between' [found=2,expected=3]",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testBetweenWithCase() throws Exception {
        assertQuery(
                "select-virtual case when t between ('2020-01-01'::TIMESTAMP, '2021-01-02') then 'a' else 'b' end case from (select [t] from x)",
                "select case when t between CAST('2020-01-01' AS TIMESTAMP) and '2021-01-02' then 'a' else 'b' end from x",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testBetweenWithCast() throws Exception {
        assertQuery(
                "select-choose t from (select [t] from x where t between ('2020-01-01'::TIMESTAMP, '2021-01-02'))",
                "select t from x where t between CAST('2020-01-01' AS TIMESTAMP) and '2021-01-02'",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testBetweenWithCastAndSum() throws Exception {
        assertQuery(
                "select-choose tt from (select [tt, t] from x where t between ('2020-01-01', now() + NULL::LONG))",
                "select tt from x where t between '2020-01-01' and (now() + CAST(NULL AS LONG))",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testBetweenWithCastAndSum2() throws Exception {
        assertQuery(
                "select-choose tt from (select [tt, t] from x where t between (now() + NULL::LONG, '2020-01-01'))",
                "select tt from x where t between (now() + CAST(NULL AS LONG)) and '2020-01-01'",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testBetweenWithNegativeBounds() throws Exception {
        assertQuery(
                "select-virtual -(5) between (-(10), -(1)) column from (long_sequence(1))",
                "SELECT -5 BETWEEN -10 AND -1"
        );
        assertQuery(
                "select-virtual -(5) between (-(10), -(1)) column from (long_sequence(1))",
                "SELECT -5 BETWEEN -10 AND (-1)"
        );
        assertQuery(
                "select-virtual -(5) between (-(10), -(1)) column from (long_sequence(1))",
                "SELECT -5 BETWEEN (-10) AND -1"
        );
    }

    @Test
    public void testBlockCommentAtMiddle() throws Exception {
        assertQuery(
                "select-choose x, a from (select-choose [x, a] x, a from (select [x, a] from x where a > 1 and x > 1)) 'b a'",
                "(x where /*this is a random comment */a > 1) 'b a' where x > 1",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .col("a", ColumnType.INT)
        );
    }

    @Test
    public void testBlockCommentNested() throws Exception {
        assertQuery(
                "select-choose x, a from (select-choose [x, a] x, a from (select [x, a] from x where a > 1 and x > 1)) 'b a'",
                "(x where a > 1) /* comment /* ok */  whatever */'b a' where x > 1",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .col("a", ColumnType.INT)
        );
    }

    @Test
    public void testBlockCommentUnclosed() throws Exception {
        assertQuery(
                "select-choose x, a from (select-choose [x, a] x, a from (select [x, a] from x where a > 1 and x > 1)) 'b a'",
                "(x where a > 1) 'b a' where x > 1 /* this block comment",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .col("a", ColumnType.INT)
        );
    }

    @Test
    public void testBracedArithmeticsInsideCast() throws SqlException {
        assertQuery(
                "select-virtual (500000000000L + case when x > 400 then x - 1 else x end)::timestamp ts from (select [x] from long_sequence(1000))",
                "select cast((500000000000L + case when x > 400 then x - 1 else x end) as timestamp) ts from long_sequence(1000)",
                modelOf("ts").col("ts", ColumnType.TIMESTAMP)
        );
        assertQuery(
                "select-virtual (500000000000L + case when x > 400 then (x - 1) / 4 * 1000L + (4 - (x - 1) % 4) * 89 else x end)::timestamp ts from (select [x] from long_sequence(1000))",
                "select cast(" +
                        "(500000000000L + " +
                        "  case when x > 400 " +
                        "    then ((x - 1) / 4) * 1000L + (4 - (x - 1) % 4) * 89 " +
                        "  else x end) " +
                        "as timestamp) ts from long_sequence(1000)",
                modelOf("ts").col("ts", ColumnType.TIMESTAMP)
        );
        assertQuery(
                "select-virtual x - (1 - x) t1 from (select [x] from long_sequence(1000))",
                "select (x - (1 - x)) as t1 from long_sequence(1000)",
                modelOf("t1").col("t1", ColumnType.LONG)
        );
    }

    @Test
    public void testCTEWithTimestampClause() throws Exception {
        assertQuery(
                "select-choose ts from (" +
                        "select-choose [ts] ts from (" +
                        "select-choose [ts] ts from (" +
                        "select-choose [ts] ts from (select [ts] from tango)) samba timestamp (ts)" +
                        ") rhumba" +
                        ") chacha",
                "WITH samba AS (tango), rhumba AS (samba TIMESTAMP(ts)), chacha AS (rhumba), unused AS (chacha) SELECT * FROM chacha",
                modelOf("tango").col("ts", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testCaseDanglingDotAfterEnd() throws Exception {
        // A dot right after 'end' has no literal to attach to: the CASE result sits on the
        // operand stack rather than as a gluable token. It must produce a clean syntax error,
        // not an NPE from dereferencing an empty operator stack.
        assertSyntaxError(
                "select case when true then 1 else 0 end.foo",
                39,
                "'.' is unexpected here"
        );
    }

    @Test
    public void testCaseDanglingOperatorAfterEnd() throws Exception {
        // A binary operator with a missing right operand right after 'end' must produce
        // a clean syntax error, not an NPE from a malformed expression node.
        assertSyntaxError(
                "select sum(case when true then 1 else 0 end & )",
                44,
                "too few arguments for '&'"
        );
    }

    @Test
    public void testCaseImpossibleRewrite1() throws SqlException {
        // referenced columns in 'when' clauses are different
        assertQuery(
                "select-virtual case when a = 1 then 'A' when 2 = b then 'B' else 'C' end + 1 column, b from (select [a, b] from tab)",
                "select case when a = 1 then 'A' when 2 = b then 'B' else 'C' end+1, b from tab",
                modelOf("tab").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testCaseImpossibleRewrite2() throws SqlException {
        // 'when' is non-constant
        assertQuery(
                "select-virtual case when a = 1 then 'A' when 2 + b = a then 'B' else 'C' end + 1 column, b from (select [a, b] from tab)",
                "select case when a = 1 then 'A' when 2 + b = a then 'B' else 'C' end+1, b from tab",
                modelOf("tab").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testCaseNoElseClause() throws SqlException {
        // referenced columns in 'when' clauses are different
        assertQuery(
                "select-virtual case when a = 1 then 'A' when 2 = b then 'B' end + 1 column, b from (select [a, b] from tab)",
                "select case when a = 1 then 'A' when 2 = b then 'B' end+1, b from tab",
                modelOf("tab").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testCaseToSwitchExpression() throws SqlException {
        assertQuery(
                "select-virtual switch(a, 1, 'A', 2, 'B', 'C') + 1 column, b from (select [a, b] from tab)",
                "select case when a = 1 then 'A' when a = 2 then 'B' else 'C' end+1, b from tab",
                modelOf("tab").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testCaseToSwitchExpression2() throws SqlException {
        // this test has inverted '=' arguments but should still be rewritten to 'switch'
        assertQuery(
                "select-virtual switch(a, 1, 'A', 2, 'B', 'C') + 1 column, b from (select [a, b] from tab)",
                "select case when a = 1 then 'A' when 2 = a then 'B' else 'C' end+1, b from tab",
                modelOf("tab").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testCaseToSwitchRewriteNoElse() throws Exception {
        assertQuery(
                "select-virtual switch(a, 10, '2', 20, '3', null) k from (select [a] from x)",
                "select case when a = 10 then '2' when a = 20 then '3' end k from x",
                modelOf("x").col("a", ColumnType.INT)
        );
    }

    @Test
    public void testColumnAliasDoubleQuoted() throws Exception {
        assertQuery(
                "select-choose x aaaasssss from (select [x] from x where x > 1)",
                "select x \"aaaasssss\" from x where x > 1",
                modelOf("x").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testColumnTopToBottom() throws SqlException {
        assertQuery(
                "select-choose x.i i, x.sym sym, x.amt amt, price, x.timestamp timestamp, y.timestamp timestamp1 from (select [i, sym, amt, timestamp] from x timestamp (timestamp) splice join select [price, timestamp, sym2, trader] from y timestamp (timestamp) on y.sym2 = x.sym post-join-where trader = 'ABC')",
                "select x.i, x.sym, x.amt, price, x.timestamp, y.timestamp from x splice join y on y.sym2 = x.sym where trader = 'ABC'",
                modelOf("x")
                        .col("i", ColumnType.INT)
                        .col("sym", ColumnType.SYMBOL)
                        .col("amt", ColumnType.DOUBLE)
                        .col("comment", ColumnType.STRING)
                        .col("venue", ColumnType.SYMBOL)
                        .timestamp(),
                modelOf("y")
                        .col("price", ColumnType.DOUBLE)
                        .col("sym2", ColumnType.SYMBOL)
                        .col("trader", ColumnType.SYMBOL)
                        .timestamp()
        );
    }

    @Test
    public void testColumnsOfSimpleSelectWithSemicolon() throws SqlException {
        assertColumnNames("select 1;", "1");
        assertColumnNames("select 1, 1, 1;", "1", "column", "column1");
    }

    @Test
    public void testConcat3Args() throws SqlException {
        assertQuery(
                "select-virtual 1 1, x, concat('2', x, '3') concat from (select [x] from tab)",
                "select 1, x, concat('2', x, '3') from tab",
                modelOf("tab").col("x", ColumnType.STRING)
        );
    }

    @Test
    public void testConcatSimple() throws SqlException {
        assertQuery(
                "select-virtual 1 1, x, concat('2', x) concat from (select [x] from tab)",
                "select 1, x, '2' || x from tab",
                modelOf("tab").col("x", ColumnType.STRING)
        );
    }

    @Test
    public void testConsecutiveWindowJoins() throws Exception {
        assertQuery(
                "select-window-join sum(t.price + q.price) sum, sum(t.price + q1.price) sum1 from (select [price, tag] from trades t timestamp (timestamp) window join select [price, tag] from quotes q timestamp (timestamp) between 2 preceding and current row include prevailing outer-join-expression t.tag = q.tag window join select [price, tag] from quotes q1 timestamp (timestamp) between 2 preceding and current row include prevailing outer-join-expression t.tag = q1.tag) t",
                "select sum(t.price + q.price), sum(t.price + q1.price) from trades t WINDOW JOIN quotes q on tag range between 2 preceding and current row window join quotes q1 on tag range between 2 preceding and current row",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE),
                modelOf("quotes").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE)
        );

        assertQuery(
                "select-window-join sum(t.price + q.price) sum from (select [price, tag] from trades t timestamp (timestamp) asof join select [price, tag] from quotes q timestamp (timestamp) on q.tag = t.tag window join select [tag] from quotes q1 timestamp (timestamp) between 2 preceding and current row include prevailing outer-join-expression t.tag = q1.tag) t",
                "select sum(t.price + q.price) from trades t asof JOIN quotes q on tag window join quotes q1 on tag range between 2 preceding and current row",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE),
                modelOf("quotes").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE)
        );

        assertQuery("select sum(t.price + q.price) from trades t WINDOW JOIN quotes q on tag range between 2 preceding and current row inner join quotes q1 on tag")
                .fails(114, "no other join types allowed after window join");
    }

    @Test
    public void testConsistentColumnOrder() throws SqlException {
        assertQuery(
                "select-choose rnd_int, rnd_int1, rnd_boolean, rnd_str, rnd_double, rnd_float, rnd_short, rnd_short1, rnd_date, rnd_timestamp, rnd_symbol, rnd_long, rnd_long1, ts, rnd_byte, rnd_bin from (select-virtual [rnd_int() rnd_int, rnd_int(0, 30, 2) rnd_int1, rnd_boolean() rnd_boolean, rnd_str(3, 3, 2) rnd_str, rnd_double(2) rnd_double, rnd_float(2) rnd_float, rnd_short(10, 1024) rnd_short, rnd_short() rnd_short1, rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) rnd_date, rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2) rnd_timestamp, rnd_symbol(4, 4, 4, 2) rnd_symbol, rnd_long(100, 200, 2) rnd_long, rnd_long() rnd_long1, timestamp_sequence(0, 1000000000) ts, rnd_byte(2, 50) rnd_byte, rnd_bin(10, 20, 2) rnd_bin] rnd_int() rnd_int, rnd_int(0, 30, 2) rnd_int1, rnd_boolean() rnd_boolean, rnd_str(3, 3, 2) rnd_str, rnd_double(2) rnd_double, rnd_float(2) rnd_float, rnd_short(10, 1024) rnd_short, rnd_short() rnd_short1, rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) rnd_date, rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2) rnd_timestamp, rnd_symbol(4, 4, 4, 2) rnd_symbol, rnd_long(100, 200, 2) rnd_long, rnd_long() rnd_long1, timestamp_sequence(0, 1000000000) ts, rnd_byte(2, 50) rnd_byte, rnd_bin(10, 20, 2) rnd_bin from (long_sequence(20)))",
                "select * from (select" +
                        " rnd_int()," +
                        " rnd_int(0, 30, 2)," +
                        " rnd_boolean()," +
                        " rnd_str(3,3,2)," +
                        " rnd_double(2)," +
                        " rnd_float(2)," +
                        " rnd_short(10,1024)," +
                        " rnd_short()," +
                        " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2)," +
                        " rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2)," +
                        " rnd_symbol(4,4,4,2)," +
                        " rnd_long(100,200,2)," +
                        " rnd_long()," +
                        " timestamp_sequence(0, 1000000000) ts," +
                        " rnd_byte(2,50)," +
                        " rnd_bin(10, 20, 2)" +
                        " from long_sequence(20))"
        );
    }

    @Test
    public void testConstantFunctionAsArg() throws Exception {
        assertQuery(
                "select-choose customerId from (select [customerId] from customers where f(1.2) > 1)",
                "select * from customers where f(1.2) > 1",
                modelOf("customers").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testConstantIsNotNull() throws Exception {
        assertQuery(
                "select-choose tab1.ts ts, tab1.x x, tab2.y y from (select [ts, x] from tab1 timestamp (ts) join select [y] from tab2 on tab2.y = tab1.x const-where null != null)",
                "tab1 join tab2 on tab1.x = tab2.y where null is not null",
                modelOf("tab1").timestamp("ts").col("x", ColumnType.INT),
                modelOf("tab2").col("y", ColumnType.INT)
        );

        assertQuery(
                "select-choose tab1.ts ts, tab1.x x, tab2.y y from (select [ts, x] from tab1 timestamp (ts) join select [y] from tab2 on tab2.y = tab1.x const-where 'null' != null)",
                "tab1 join tab2 on tab1.x = tab2.y where 'null' is not null",
                modelOf("tab1").timestamp("ts").col("x", ColumnType.INT),
                modelOf("tab2").col("y", ColumnType.INT)
        );
    }

    @Test
    public void testConstantIsNull() throws Exception {
        assertQuery(
                "select-choose tab1.ts ts, tab1.x x, tab2.y y from (select [ts, x] from tab1 timestamp (ts) join select [y] from tab2 on tab2.y = tab1.x const-where null = null)",
                "tab1 join tab2 on tab1.x = tab2.y where null is null",
                modelOf("tab1").timestamp("ts").col("x", ColumnType.INT),
                modelOf("tab2").col("y", ColumnType.INT)
        );

        assertQuery(
                "select-choose tab1.ts ts, tab1.x x, tab2.y y from (select [ts, x] from tab1 timestamp (ts) join select [y] from tab2 on tab2.y = tab1.x const-where 'null' = null)",
                "tab1 join tab2 on tab1.x = tab2.y where 'null' is null",
                modelOf("tab1").timestamp("ts").col("x", ColumnType.INT),
                modelOf("tab2").col("y", ColumnType.INT)
        );
    }

    @Test
    @Ignore
    // not yet implemented, taking the non-correlated sub-query out as a join
    // will duplicate column X that optimiser needs to deal with
    public void testCorrelatedSubQueryCross() throws Exception {
        assertQuery(
                "select-virtual (select-choose x from (select [x] from a)) y, x from (select [x] from a)",
                "select (select x from a) y, x from a",
                modelOf("a").col("x", ColumnType.INT).col("y", ColumnType.INT)
        );
    }

    @Test
    public void testCount() throws Exception {
        final String expectedLeftFull = "select-group-by customerId, count() count from (select-choose [c.customerId customerId] c.customerId customerId from (select [customerId] from customers c #OUTER_JOIN_TYPE join select [customerId] from orders o on o.customerId = c.customerId post-join-where o.customerId = NaN) c) c";
        assertQueryWithOuterJoinType(
                expectedLeftFull,
                "select-group-by customerId, count() count from (select-choose [c.customerId customerId] c.customerId customerId from (select [customerId] from customers c right join (select [customerId] from orders o where customerId = NaN) o on o.customerId = c.customerId) c) c",
                expectedLeftFull,
                "select c.customerId, count() from customers c" +
                        " #OUTER_JOIN_TYPE join orders o on c.customerId = o.customerId " +
                        " where o.customerId = NaN",
                modelOf("customers").col("customerId", ColumnType.INT).col("customerName", ColumnType.STRING),
                modelOf("orders").col("customerId", ColumnType.INT).col("product", ColumnType.STRING)
        );
    }

    @Test
    public void testCountStarRewrite() throws SqlException {
        assertQuery(
                "select-group-by count() count, x from (select [x] from long_sequence(10))",
                "select count(*), x from long_sequence(10)"
        );
    }

    @Test
    public void testCountStarRewriteLeaveArgs() throws SqlException {
        assertQuery(
                "select-group-by x, count(2 * x) count from (select [x] from long_sequence(10))",
                "select x, count(2*x) from long_sequence(10)"
        );
    }

    @Test
    public void testCreateAsSelectAtomicMissingTableKeyword() throws Exception {
        assertSyntaxError(
                "create atomic tab as",
                14,
                "'table' expected",
                modelOf("table").col("ts", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testCreateAsSelectDuplicateColumn0() throws Exception {
        assertSyntaxError(
                "create table tab as (select rnd_byte() b, rnd_boolean() b from long_sequence(1))",
                56,
                "Duplicate column [name=b]",
                modelOf("tab")
                        .col("b", ColumnType.BYTE)
                        .col("b", ColumnType.BOOLEAN)
        );
    }

    @Test
    public void testCreateAsSelectDuplicateColumn1() throws Exception {
        assertSyntaxError(
                "create table tab as (select rnd_byte() b, rnd_boolean() \"B\" from long_sequence(1))",
                56,
                "Duplicate column [name=B]",
                modelOf("tab")
                        .col("b", ColumnType.BYTE)
                        .col("b", ColumnType.BOOLEAN)
        );
    }

    @Test
    public void testCreateAsSelectDuplicateColumnNonAscii() throws Exception {
        assertSyntaxError(
                "create table tab as (select rnd_byte() \"गाजर का हलवा\", rnd_boolean() as \"गाजर का हलवा\" from long_sequence(1))",
                69,
                "Duplicate column [name=गाजर का हलवा]",
                modelOf("tab")
                        .col("b", ColumnType.BYTE)
                        .col("b", ColumnType.BOOLEAN)
        );
    }

    @Test
    public void testCreateAsSelectErrorPosition() throws Exception {
        assertSyntaxError(
                "create table tmp as (select rnd_symbol(10) sym from long_sequence(10));",
                39,
                "STRING constant expected"
        );
    }

    @Test
    public void testCreateAsSelectInvalidIndex() throws Exception {
        assertSyntaxError(
                "create table X as ( select a, b, c from tab ), index(x)",
                53,
                "INDEX column doesn't exist",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.DOUBLE)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateAsSelectMissingTimestamp() throws Exception {
        assertSyntaxError(
                "create table tst as (select * from (select rnd_int() a, rnd_double() b, timestamp_sequence(0, 100000000000l) t from long_sequence(100000))) partition by DAY",
                153,
                "partitioning is possible only on tables with designated timestamps"
        );
    }

    @Test
    public void testCreateAsSelectTimestampNotRequired() throws SqlException {
        assertCreateTable(
                "create batch 1000000 table tst as (select-choose * from ((select-choose rnd_int() a, rnd_double() b, timestamp_sequence(0, 100000000000l) t from (long_sequence(100000)))))",
                "create table tst as (select * from (select rnd_int() a, rnd_double() b, timestamp_sequence(0, 100000000000l) t from long_sequence(100000)))"
        );
    }

    @Test
    public void testCreateAsSelectWithBatching() throws Exception {
        assertCreateTable(
                "create batch 10000 table tst as (select-choose * from ((select-choose rnd_int() a, rnd_double() b, timestamp_sequence(0, 100000000000l) t from (long_sequence(100000)))))",
                "create batch 10000 table tst as (select * from (select rnd_int() a, rnd_double() b, timestamp_sequence(0, 100000000000l) t from long_sequence(100000)))"
        );
    }

    @Test
    public void testCreateAsSelectWithBatchingAndLag() throws Exception {
        assertCreateTable(
                "create batch 10000 o3MaxLag 1000000 table tst as (select-choose * from ((select-choose rnd_int() a, rnd_double() b, timestamp_sequence(0, 100000000000l) t from (long_sequence(100000)))))",
                "create batch 10000 o3MaxLag 1s table tst as (select * from (select rnd_int() a, rnd_double() b, timestamp_sequence(0, 100000000000l) t from long_sequence(100000)))"
        );
    }

    @Test
    public void testCreateLikeTableInvalidSyntax() throws Exception {
        assertSyntaxError(
                "create table x (like y), index(s1)",
                23,
                "unexpected token [,]"
        );
    }

    @Test
    public void testCreateLikeTableNameAsDot() throws Exception {
        assertSyntaxError(
                "create table newtab ( like . )",
                27,
                "'.' is an invalid table name"
        );
    }

    @Test
    public void testCreateLikeTableNameFullOfHacks() throws Exception {
        assertSyntaxError(
                "create table x (like '../../../')",
                21,
                "'.' is not allowed"
        );
    }

    @Test
    public void testCreateLikeTableNameWithDot() throws Exception {
        assertSyntaxError(
                "create table x (like Y.z)",
                22,
                "unexpected token [.]"
        );
    }

    @Test
    public void testCreateMatView0() throws Exception {
        assertSyntaxError(
                "create",
                6,
                "'atomic' or 'table' or 'batch' or 'materialized' or 'view' or 'or replace' expected"
        );
    }

    @Test
    public void testCreateMatView1() throws Exception {
        assertSyntaxError(
                "create foobar",
                7,
                "'atomic' or 'table' or 'batch' expected"
        );
    }

    @Test
    public void testCreateMatView10() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW 'myview' WITH BASE 'mytable' REFRESH INCREMENTAL",
                73,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView11() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW 'myview' REFRESH INCREMENTAL refresh",
                54,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView12() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW 'myview' with base 'mytable1' with base 'mytable2'",
                55,
                "'refresh' or 'as' expected"
        );
    }

    @Test
    public void testCreateMatView13() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW 'myview' with base 'mytable1' refresh incremental",
                74,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView14() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW 'myview' with base 'mytable1' refresh incremental foobar",
                75,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView15() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW 'myview' with base 'mytable1' refresh immediate start",
                73,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView16() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW 'myview' with base 'mytable1' refresh manual start",
                70,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView17() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW 'myview' with base 'mytable1' refresh every",
                68,
                "interval expected"
        );
    }

    @Test
    public void testCreateMatView18() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW 'myview' with base 'mytable1' refresh every;",
                68,
                "Invalid unit: ;"
        );
    }

    @Test
    public void testCreateMatView19() throws Exception {
        assertSyntaxError(
                "create materialized view myview WITH BASE mytable1 REFRESH EVERY 4f",
                65,
                "Invalid unit: 4f"
        );
    }

    @Test
    public void testCreateMatView2() throws Exception {
        assertSyntaxError(
                "create materialized",
                19,
                "'view' expected"
        );
    }

    @Test
    public void testCreateMatView20() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW myview REFRESH EVERY 42U START '2010-01-01'",
                46,
                "unsupported interval unit: U, supported units are 'm', 'h', 'd', 'w', 'y', 'M'"
        );
    }

    @Test
    public void testCreateMatView21() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW myview REFRESH EVERY 2T START '2010-01-01';",
                46,
                "unsupported interval unit: T, supported units are 'm', 'h', 'd', 'w', 'y', 'M'"
        );
    }

    @Test
    public void testCreateMatView22() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW myview REFRESH EVERY 2T START '2010-01-01' AS SELECT 42 FROM long_sequence(1);",
                46,
                "unsupported interval unit: T, supported units are 'm', 'h', 'd', 'w', 'y', 'M'"
        );
    }

    @Test
    public void testCreateMatView23() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW myview REFRESH EVERY 2T AS SELECT 42 FROM long_sequence(1);",
                46,
                "unsupported interval unit: T, supported units are 'm', 'h', 'd', 'w', 'y', 'M'"
        );
    }

    @Test
    public void testCreateMatView24() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW myview REFRESH EVERY 1s START '2010-01-01' AS SELECT 42 FROM long_sequence(1)",
                46,
                "unsupported interval unit: s, supported units are 'm', 'h', 'd', 'w', 'y', 'M'"
        );
    }

    @Test
    public void testCreateMatView25() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW myview REFRESH EVERY 1s AS SELECT 42 FROM long_sequence(1)",
                46,
                "unsupported interval unit: s, supported units are 'm', 'h', 'd', 'w', 'y', 'M'"
        );
    }

    @Test
    public void testCreateMatView26() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW myview REFRESH EVERY 1s;",
                46,
                "unsupported interval unit: s, supported units are 'm', 'h', 'd', 'w', 'y', 'M'"
        );
    }

    @Test
    public void testCreateMatView27() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW myview REFRESH",
                39,
                "'immediate' or 'manual' or 'period' or 'every' or 'as' expected"
        );
    }

    @Test
    public void testCreateMatView28() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period",
                46,
                "'(' expected"
        );
    }

    @Test
    public void testCreateMatView29() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period foobar",
                47,
                "'(' expected"
        );
    }

    @Test
    public void testCreateMatView3() throws Exception {
        assertSyntaxError(
                "create materialized foobar",
                20,
                "'view' expected"
        );
    }

    @Test
    public void testCreateMatView30() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh manual period length",
                54,
                "'(' expected"
        );
    }

    @Test
    public void testCreateMatView31() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh every 2h period (start)",
                57,
                "'length' or 'sample' expected"
        );
    }

    @Test
    public void testCreateMatView32() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period( length",
                54,
                "LENGTH interval expected"
        );
    }

    @Test
    public void testCreateMatView33() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period ( length 1d )",
                60,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView34() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period ( length 2h time foobar )",
                64,
                "'zone' expected"
        );
    }

    @Test
    public void testCreateMatView35() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period(length 30m time zone)",
                67,
                "TIME ZONE name expected"
        );
    }

    @Test
    public void testCreateMatView36() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period (length 1h time zone 'Europe/Sofia')",
                83,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView37() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period (length 1h time zone delay)",
                68,
                "TIME ZONE name expected"
        );
    }

    @Test
    public void testCreateMatView38() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period (length 1h time zone 'Europe/Sofia' foobar)",
                83,
                "')' expected"
        );
    }

    @Test
    public void testCreateMatView39() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period (length 1h time zone 'Europe/Berlin' delay)",
                89,
                "Invalid unit: )"
        );
    }

    @Test
    public void testCreateMatView4() throws Exception {
        assertSyntaxError(
                "create materialized view 'myview' foobar",
                34,
                "'refresh' or 'as' expected"
        );
    }

    @Test
    public void testCreateMatView40() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period (length 1y)",
                55,
                "unsupported length unit: 1y, supported units are 's', 'm', 'h', 'd'"
        );
        assertSyntaxError(
                "create materialized view myview refresh period (length 1w)",
                55,
                "unsupported length unit: 1w, supported units are 's', 'm', 'h', 'd'"
        );
        assertSyntaxError(
                "create materialized view myview refresh period (length 1M)",
                55,
                "unsupported length unit: 1M, supported units are 's', 'm', 'h', 'd'"
        );
    }

    @Test
    public void testCreateMatView41() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period (length 2d time zone 'Europe/Sofia')",
                55,
                "maximum supported length interval is 24 hours: 2d"
        );
        assertSyntaxError(
                "create materialized view myview refresh period (length 25h time zone 'Europe/Sofia')",
                55,
                "maximum supported length interval is 24 hours: 25h"
        );
        assertSyntaxError(
                "create materialized view myview refresh period (length 1441m time zone 'Europe/Sofia')",
                55,
                "maximum supported length interval is 24 hours: 1441m"
        );
    }

    @Test
    public void testCreateMatView42() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period (length 1d time zone 'Europe/Sofia'",
                82,
                "'delay' or ')' expected"
        );
    }

    @Test
    public void testCreateMatView43() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period (length 1d time zone 'Europe/Sofia' delay 1h)",
                92,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView44() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period (length 1d time zone 'Europe/Sofia' delay 1y)",
                89,
                "unsupported delay unit: 1y, supported units are 's', 'm', 'h', 'd'"
        );
        assertSyntaxError(
                "create materialized view myview refresh period (length 1d delay 1w)",
                64,
                "unsupported delay unit: 1w, supported units are 's', 'm', 'h', 'd'"
        );
        assertSyntaxError(
                "create materialized view myview refresh period (length 1d delay 1M)",
                64,
                "unsupported delay unit: 1M, supported units are 's', 'm', 'h', 'd'"
        );
    }

    @Test
    public void testCreateMatView45() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period (length 1d delay 24h)",
                64,
                "delay cannot be equal to or greater than length"
        );
        assertSyntaxError(
                "create materialized view myview refresh period (length 24h time zone 'Europe/Sofia' delay 2d)",
                90,
                "delay cannot be equal to or greater than length"
        );
    }

    @Test
    public void testCreateMatView46() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh immediate period (length 8h time zone 'Europe/Sofia' delay 2h) foobar",
                103,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView47() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh immediate period (length 8h time zone 'foobar' delay 2h)",
                78,
                "invalid timezone: foobar"
        );
    }

    @Test
    public void testCreateMatView48() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh every 1h start",
                54,
                "START timestamp expected"
        );
    }

    @Test
    public void testCreateMatView49() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh every 1h start foobar",
                55,
                "invalid START timestamp value"
        );
    }

    @Test
    public void testCreateMatView5() throws Exception {
        assertSyntaxError(
                "create materialized view 'myview' refresh with",
                42,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView50() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh every 1h start '2020-09-10T20:00:00.000000'",
                83,
                "'time zone' or 'as' expected"
        );
    }

    @Test
    public void testCreateMatView51() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh every 1h start '2020-09-10T20:00:00.000000' time",
                88,
                "'zone' expected"
        );
    }

    @Test
    public void testCreateMatView52() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh every 1h start '2020-09-10T20:00:00.000000' time zone",
                93,
                "TIME ZONE name expected"
        );
    }

    @Test
    public void testCreateMatView53() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh every 1h start '2020-09-10T20:00:00.000000' time zone 'Europe/Paris'",
                108,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView54() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh immediate start '2020-09-10T20:00:00.000000' time zone 'Europe/Paris'",
                50,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView55() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh every 3d",
                48,
                "'start' or 'period' or 'as' expected"
        );
    }

    @Test
    public void testCreateMatView56() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh every 3d deferred",
                57,
                "'start' or 'period' or 'as' expected"
        );
        assertSyntaxError(
                "create materialized view myview refresh immediate deferred",
                58,
                "'period' or 'as' expected"
        );
        assertSyntaxError(
                "create materialized view myview refresh deferred",
                48,
                "'period' or 'as' expected"
        );
        assertSyntaxError(
                "create materialized view myview refresh manual deferred",
                55,
                "'period' or 'as' expected"
        );
    }

    @Test
    public void testCreateMatView57() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW myview REFRESH EVERY -1s;",
                46,
                "positive number expected: -"
        );
    }

    @Test
    public void testCreateMatView58() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW myview REFRESH EVERY 0s;",
                46,
                "positive number expected: 0s"
        );
    }

    @Test
    public void testCreateMatView59() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW myview REFRESH MANUAL PERIOD (LENGTH -1d);",
                62,
                "positive number expected: -"
        );
    }

    @Test
    public void testCreateMatView6() throws Exception {
        assertSyntaxError(
                "create materialized view 'myview' with refresh",
                39,
                "'base' expected"
        );
    }

    @Test
    public void testCreateMatView60() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW myview REFRESH MANUAL PERIOD (LENGTH 0d);",
                62,
                "positive number expected: 0d"
        );
    }

    @Test
    public void testCreateMatView61() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW myview REFRESH MANUAL PERIOD (LENGTH 1d DELAY -1h);",
                71,
                "positive number expected: -"
        );
    }

    @Test
    public void testCreateMatView62() throws Exception {
        assertSyntaxError(
                "CREATE MATERIALIZED VIEW myview REFRESH MANUAL PERIOD (LENGTH 1d DELAY 0h);",
                71,
                "positive number expected: 0h"
        );
    }

    @Test
    public void testCreateMatView63() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period (sample)",
                54,
                "'by' expected"
        );
    }

    @Test
    public void testCreateMatView64() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period (sample foo)",
                55,
                "'by' expected"
        );
    }

    @Test
    public void testCreateMatView65() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period (sample by)",
                57,
                "'interval' expected"
        );
    }

    @Test
    public void testCreateMatView66() throws Exception {
        assertSyntaxError(
                "create materialized view myview refresh period (sample by foo)",
                58,
                "'interval' expected"
        );
    }

    @Test
    public void testCreateMatView7() throws Exception {
        assertSyntaxError(
                "create materialized view 'myview' refresh manual",
                48,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView8() throws Exception {
        assertSyntaxError(
                "create materialized view 'myview' refresh incremental",
                53,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatView9() throws Exception {
        assertSyntaxError(
                "create materialized view 'myview' refresh immediate",
                51,
                "'as' expected"
        );
    }

    @Test
    public void testCreateMatViewsWithInvalidColumnNameShouldFail() throws Exception {
        TableModel model = new TableModel(configuration, "tab", PartitionBy.DAY)
                .timestamp()
                .col("a", ColumnType.DOUBLE)
                .wal();

        setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");
        assertSyntaxError("create materialized view x as select timestamp, sum(a) from tab sample by 1h",
                48,
                "column 'sum(a)' requires an explicit alias. Use: sum(a) AS your_column_name",
                model
        );
        assertSyntaxError("create materialized view x as select timestamp, sum(a) \"a,b\" from tab sample by 1h",
                55,
                "column alias 'a,b' contains unsupported characters",
                model
        );
    }

    @Test
    public void testCreateOrAlterMatViewUnaliasedColumnAtEndOfInput() throws Exception {
        final String[][] shapes = {
                {"SELECT ts, ts", "ts", "column 'ts' requires an explicit alias. Use: ts AS your_column_name"},
                {"SELECT ts, 1", "1", "column '1' requires an explicit alias. Use: 1 AS your_column_name"},
                {"SELECT ts, x + 1", "x + 1", "column 'x + 1' requires an explicit alias. Use: x + 1 AS your_column_name"},
                {"SELECT ts, max(x)", "max(x)", "column 'max(x)' requires an explicit alias. Use: max(x) AS your_column_name"},
        };
        final String[] prefixes = {
                "CREATE MATERIALIZED VIEW v2 AS SELECT ts, x FROM t UNION ALL ",
                "ALTER MATERIALIZED VIEW v AS SELECT ts, x FROM t UNION ALL ",
        };
        final String[] suffixes = {
                "",
                "   ",
                " -- trailing comment",
                ";",
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW v AS (SELECT ts, max(x) AS x FROM t SAMPLE BY 1h) PARTITION BY DAY");
            for (String prefix : prefixes) {
                for (String[] shape : shapes) {
                    for (String suffix : suffixes) {
                        final String sql = prefix + shape[0] + suffix;
                        final int pos = prefix.length() + shape[0].lastIndexOf(shape[1]);
                        assertExceptionNoLeakCheck(sql, pos, shape[2]);
                    }
                }
            }
        });
    }

    @Test
    public void testCreateNameDot() throws Exception {
        assertSyntaxError(
                "create table . as ( select a, b, c from tab )",
                13,
                "'.' is an invalid table name",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.DOUBLE)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateNameFullOfHacks() throws Exception {
        assertSyntaxError(
                "create table '../../../' as ( select a, b, c from tab )",
                13,
                "'.' is not allowed",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.DOUBLE)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateNameWithDot() throws Exception {
        assertSyntaxError(
                "create table X.y as ( select a, b, c from tab )",
                14,
                "unexpected token [.]",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.DOUBLE)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTable() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT," +
                        " b BYTE," +
                        " c SHORT," +
                        " d LONG," +
                        " e FLOAT," +
                        " f DOUBLE," +
                        " g DATE," +
                        " h BINARY," +
                        " t TIMESTAMP," +
                        " x SYMBOL capacity 128 cache," +
                        " z STRING," +
                        " y BOOLEAN," +
                        " da DOUBLE[]," +
                        " dpa DOUBLE[]) timestamp(t) partition by MONTH",
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP, " +
                        "x SYMBOL, " +
                        "z STRING, " +
                        "y BOOLEAN, " +
                        "da DOUBLE[], " +
                        "dpa DOUBLE PRECISION[]) " +
                        "timestamp(t) " +
                        "partition by MONTH"
        );
    }

    @Test
    public void testCreateTableAsSelect() throws SqlException {
        assertCreateTable(
                "create batch 1000000 table X as (select-choose a, b, c from (tab))",
                "create table X as ( select a, b, c from tab )",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.DOUBLE)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableAsSelectIndex() throws SqlException {
        assertCreateTable(
                "create batch 1000000 table X as (select-choose a, b, c from (tab)), index(b capacity 256)",
                "create table X as ( select a, b, c from tab ), index(b)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.DOUBLE)
                        .col("c", ColumnType.STRING)

        );
    }

    @Test
    public void testCreateTableAsSelectIndexCapacity() throws SqlException {
        assertCreateTable(
                "create batch 1000000 table X as (select-choose a, b, c from (tab)), index(b capacity 64)",
                "create table X as ( select a, b, c from tab ), index(b capacity 64)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.DOUBLE)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableAsSelectTimestamp() throws SqlException {
        assertCreateTable(
                "create batch 1000000 table X as (select-choose a, b, c from (tab)) timestamp(b)",
                "create table X as ( select a, b, c from tab ) timestamp(b)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.DOUBLE)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableBadColumnDef() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP blah, " +
                        "x SYMBOL index, " +
                        "z STRING, " +
                        "bool BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by YEAR index",
                61,
                "',' or ')' expected"
        );
    }

    @Test
    public void testCreateTableCacheCapacity() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT," +
                        " b BYTE," +
                        " c SHORT," +
                        " d LONG," +
                        " e FLOAT," +
                        " f DOUBLE," +
                        " g DATE," +
                        " h BINARY," +
                        " t TIMESTAMP," +
                        " x SYMBOL capacity 64 cache," +
                        " z STRING," +
                        " y BOOLEAN)" +
                        " timestamp(t)" +
                        " partition by YEAR",
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP, " +
                        "x SYMBOL CAPACITY 64 CACHE, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        "TIMESTAMP(t) " +
                        "PARTITION BY YEAR"
        );
    }

    @Test
    public void testCreateTableCastCapacityDef() throws SqlException {
        assertCreateTable(
                "create batch 1000000 table x as (select-choose * from (tab)), cast(a as DOUBLE:35), cast(c as SYMBOL:54 capacity 16 cache)",
                "create table x as (tab), cast(a as double), cast(c as symbol capacity 16)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableCastDef() throws SqlException {
        // these numbers in expected string are position of type keyword
        assertCreateTable(
                "create batch 1000000 table x as (select-choose * from (tab)), cast(a as DOUBLE:35), cast(c as SYMBOL:54 capacity 128 cache)",
                "create table x as (tab), cast(a as double), cast(c as symbol)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableCastDefSymbolCapacityHigh() throws Exception {
        assertSyntaxError(
                "create table x as (tab), cast(a as double), cast(c as symbol capacity 1100000000)",
                70,
                "max symbol capacity is",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableCastDefSymbolCapacityLow() throws Exception {
        assertSyntaxError(
                "create table x as (tab), cast(a as double), cast(c as symbol capacity -10)",
                70,
                "min symbol capacity is",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableCastIndexCapacityHigh() throws Exception {
        assertSyntaxError(
                "create table x as (tab), cast(a as double), cast(c as symbol capacity 20 nocache), index(c capacity 100000000)",
                100,
                "max index block capacity is",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableCastIndexCapacityLow() throws Exception {
        assertSyntaxError(
                "create table x as (tab), cast(a as double), cast(c as symbol capacity 20 nocache), index(c capacity 1)",
                100,
                "min index block capacity is",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableCastIndexDef() throws SqlException {
        assertCreateTable(
                "create batch 1000000 table x as (select-choose * from (tab)), cast(a as DOUBLE:35), cast(c as SYMBOL:54 capacity 32 nocache index capacity 512)",
                "create table x as (tab), cast(a as double), cast(c as symbol capacity 20 nocache), index(c capacity 300)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableCastIndexInvalidCapacity() throws Exception {
        assertSyntaxError(
                "create table x as (tab), cast(a as double), cast(c as symbol capacity 20 nocache), index(c capacity -)",
                101,
                "bad integer",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableCastIndexNegativeCapacity() throws Exception {
        assertSyntaxError(
                "create table x as (tab), cast(a as double), cast(c as symbol capacity 20 nocache), index(c capacity -3)",
                100,
                "min index block capacity is",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableCastMultiSpaceMultiNewlineAndComment() throws SqlException {
        assertCreateTable(
                "create batch 1000000 table x as (select-choose * from (tab)), cast(a as DOUBLE:38), cast(c as SYMBOL:83 capacity 16 cache)",
                "create table x as (tab), cast   (a as double  ), cast\n--- this is a comment\n\n(c as symbol capacity 16\n)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableCastRoundedSymbolCapacityDef() throws SqlException {
        // 20 is rounded to next power of 2, which is 32
        assertCreateTable(
                "create batch 1000000 table x as (select-choose * from (tab)), cast(a as DOUBLE:35), cast(c as SYMBOL:54 capacity 32 cache)",
                "create table x as (tab), cast(a as double), cast(c as symbol capacity 20)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableCastUnsupportedType() throws Exception {
        assertSyntaxError(
                "create table x as (tab), cast(b as invalidType)",
                35,
                "unsupported column type",
                modelOf("tab")
                        .col("b", ColumnType.LONG)
        );
    }

    @Test
    public void testCreateTableDuplicateCast() throws Exception {
        assertSyntaxError(
                "create table x as (tab), cast(b as double), cast(b as long)",
                49,
                "duplicate cast",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableDuplicateColumn() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP, " +
                        "x SYMBOL index, " +
                        "z STRING, " +
                        "T BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by YEAR",
                124,
                "Duplicate column [name=T]"
        );
    }

    @Test
    public void testCreateTableDuplicateColumnNonAscii() throws Exception {
        assertSyntaxError(
                "create table x (侘寂 INT, 侘寂 BOOLEAN)",
                24,
                "Duplicate column [name=侘寂]"
        );
    }

    @Test
    public void testCreateTableForKafka() throws SqlException {
        assertCreateTable(
                "create atomic table quickstart-events4 (" +
                        "flag BOOLEAN, " +
                        "id8 SHORT, " +
                        "id16 SHORT, " +
                        "id32 INT, " +
                        "id64 LONG, " +
                        "idFloat FLOAT, " +
                        "idDouble DOUBLE, " +
                        "idBytes STRING, " +
                        "msg STRING)",
                """
                        CREATE TABLE "quickstart-events4" (
                        "flag" BOOLEAN NOT NULL,
                        "id8" SMALLINT NOT NULL,
                        "id16" SMALLINT NOT NULL,
                        "id32" INT NOT NULL,
                        "id64" BIGINT NOT NULL,
                        "idFloat" REAL NOT NULL,
                        "idDouble" DOUBLE PRECISION NOT NULL,
                        "idBytes" BYTEA NOT NULL,
                        "msg" TEXT NULL)"""
        );
    }

    @Test
    public void testCreateTableIf() throws Exception {
        assertSyntaxError("create table if", 15, "'not' expected");
    }

    @Test
    public void testCreateTableIfNot() throws Exception {
        assertSyntaxError("create table if not", 19, "'exists' expected");
    }

    @Test
    public void testCreateTableIfNotExistsTableNameIsQuotedKeyword() throws SqlException {
        assertModel("create atomic table from (a INT)", "create table if not exists \"from\" (a int)", ExecutionModel.CREATE_TABLE);
    }

    @Test
    public void testCreateTableIfNotExistsTableNameIsUnquotedKeyword() throws Exception {
        assertQuery("create table if not exists from (a int)")
                .fails(27, "table and column names that are SQL keywords have to be enclosed in double quotes, such as \"from\"");
    }

    @Test
    public void testCreateTableIfNotTable() throws Exception {
        assertSyntaxError("create table if not x", 20, "'if not exists' expected");
    }

    @Test
    public void testCreateTableIfTable() throws Exception {
        assertSyntaxError("create table if x", 16, "'if not exists' expected");
    }

    @Test
    public void testCreateTableInPlaceIndex() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT," +
                        " b BYTE," +
                        " c SHORT," +
                        " d LONG," +
                        " e FLOAT," +
                        " f DOUBLE," +
                        " g DATE," +
                        " h BINARY," +
                        " t TIMESTAMP," +
                        " x SYMBOL capacity 128 cache index capacity 256," +
                        " z STRING," +
                        " y BOOLEAN)" +
                        " timestamp(t)" +
                        " partition by YEAR",
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP, " +
                        "x SYMBOL index, " + // <-- index here
                        "z STRING, " +
                        "y BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by YEAR"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexAndBlockSize() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT," +
                        " b BYTE," +
                        " c SHORT," +
                        " t TIMESTAMP," +
                        " d LONG," +
                        " e FLOAT," +
                        " f DOUBLE," +
                        " g DATE," +
                        " h BINARY," +
                        " x SYMBOL capacity 128 cache index capacity 128," +
                        " z STRING," +
                        " y BOOLEAN) timestamp(t) partition by MONTH",
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "t TIMESTAMP, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "x SYMBOL index capacity 128, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by MONTH"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexTypePosting() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "t TIMESTAMP," +
                        " x SYMBOL capacity 128 cache index type POSTING) timestamp(t)",
                "create table x (" +
                        "t TIMESTAMP, " +
                        "x SYMBOL index type posting) " +
                        "timestamp(t)"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexTypeBitmap() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "t TIMESTAMP," +
                        " x SYMBOL capacity 128 cache index capacity 256) timestamp(t)",
                "create table x (" +
                        "t TIMESTAMP, " +
                        "x SYMBOL index type bitmap) " +
                        "timestamp(t)"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexTypeBitmapWithCapacity() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "t TIMESTAMP," +
                        " x SYMBOL capacity 128 cache index capacity 64) timestamp(t)",
                "create table x (" +
                        "t TIMESTAMP, " +
                        "x SYMBOL index type bitmap capacity 64) " +
                        "timestamp(t)"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexTypePostingWithCapacityFails() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "t TIMESTAMP, " +
                        "x SYMBOL index type posting capacity 64) " +
                        "timestamp(t)",
                57,
                "CAPACITY is only supported for BITMAP index type"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexTypeUnknown() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "t TIMESTAMP, " +
                        "x SYMBOL index type foo) " +
                        "timestamp(t)",
                49,
                "unknown index type: foo"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexTypePostingDelta() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "t TIMESTAMP," +
                        " x SYMBOL capacity 128 cache index type POSTING DELTA) timestamp(t)",
                "create table x (" +
                        "t TIMESTAMP, " +
                        "x SYMBOL index type posting delta) " +
                        "timestamp(t)"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexTypePostingEf() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "t TIMESTAMP," +
                        " x SYMBOL capacity 128 cache index type POSTING EF) timestamp(t)",
                "create table x (" +
                        "t TIMESTAMP, " +
                        "x SYMBOL index type posting ef) " +
                        "timestamp(t)"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexTypePostingDeltaWithCapacityFails() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "t TIMESTAMP, " +
                        "x SYMBOL index type posting delta capacity 64) " +
                        "timestamp(t)",
                63,
                "CAPACITY is only supported for BITMAP index type"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexTypePostingEfWithCapacityFails() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "t TIMESTAMP, " +
                        "x SYMBOL index type posting ef capacity 64) " +
                        "timestamp(t)",
                60,
                "CAPACITY is only supported for BITMAP index type"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexIncludeInfersPosting() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "t TIMESTAMP," +
                        " p DOUBLE," +
                        " x SYMBOL capacity 128 cache index type POSTING) timestamp(t)",
                "create table x (" +
                        "t TIMESTAMP, " +
                        "p DOUBLE, " +
                        "x SYMBOL index include (p)) " +
                        "timestamp(t)"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexTypePostingInclude() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "t TIMESTAMP," +
                        " p DOUBLE," +
                        " x SYMBOL capacity 128 cache index type POSTING) timestamp(t)",
                "create table x (" +
                        "t TIMESTAMP, " +
                        "p DOUBLE, " +
                        "x SYMBOL index type posting include (p)) " +
                        "timestamp(t)"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexTypePostingEfInclude() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "t TIMESTAMP," +
                        " p DOUBLE," +
                        " x SYMBOL capacity 128 cache index type POSTING EF) timestamp(t)",
                "create table x (" +
                        "t TIMESTAMP, " +
                        "p DOUBLE, " +
                        "x SYMBOL index type posting ef include (p)) " +
                        "timestamp(t)"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexTypeBitmapIncludeFails() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "t TIMESTAMP, " +
                        "p DOUBLE, " +
                        "x SYMBOL index type bitmap include (p)) " +
                        "timestamp(t)",
                66,
                "INCLUDE is only supported for POSTING index type"
        );
    }

    @Test
    public void testCreateTableOutOfLineIndexTypePostingDelta() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "t TIMESTAMP," +
                        " x SYMBOL capacity 128 cache index type POSTING DELTA) timestamp(t)",
                "create table x (" +
                        "t TIMESTAMP, " +
                        "x SYMBOL), " +
                        "index(x type posting delta) " +
                        "timestamp(t)"
        );
    }

    @Test
    public void testCreateTableOutOfLineIndexTypePostingEf() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "t TIMESTAMP," +
                        " x SYMBOL capacity 128 cache index type POSTING EF) timestamp(t)",
                "create table x (" +
                        "t TIMESTAMP, " +
                        "x SYMBOL), " +
                        "index(x type posting ef) " +
                        "timestamp(t)"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexCapacityHigh() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "t TIMESTAMP, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "x SYMBOL index capacity 10000000, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by MONTH",
                122,
                "max index block capacity is"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexCapacityInvalid() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "t TIMESTAMP, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "x SYMBOL index capacity -, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by MONTH",
                123,
                "bad integer"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexCapacityLow() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "t TIMESTAMP, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "x SYMBOL index capacity 1, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by MONTH",
                122,
                "min index block capacity is"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexCapacityLow2() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "t TIMESTAMP, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "x SYMBOL index capacity -9, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by MONTH",
                122,
                "min index block capacity is"
        );
    }

    @Test
    public void testCreateTableInPlaceIndexCapacityRounding() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT," +
                        " b BYTE," +
                        " c SHORT," +
                        " t TIMESTAMP," +
                        " d LONG," +
                        " e FLOAT," +
                        " f DOUBLE," +
                        " g DATE," +
                        " h BINARY," +
                        " x SYMBOL capacity 128 cache index capacity 128," +
                        " z STRING," +
                        " y BOOLEAN) timestamp(t) partition by MONTH",
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "t TIMESTAMP, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "x SYMBOL index capacity 120, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by MONTH"
        );
    }

    @Test
    public void testCreateTableInVolume() throws SqlException {
        Assume.assumeFalse(Os.isWindows()); // soft links are not supported in Windows
        assertCreateTable(
                "create atomic table tst0 (i INT) in volume 'volume'",
                "create table tst0 (i int) in volume 'volume'"
        );

        assertCreateTable(
                "create atomic table tst1 (i INT) in volume 'volume'",
                "create table tst1 (i int) in volume volume"
        );

        assertCreateTable(
                "create atomic table tst2 (i INT, ts TIMESTAMP) timestamp(ts) in volume 'volume'",
                "create table tst2 (i int, ts timestamp) timestamp(ts) in volume 'volume'"
        );

        assertCreateTable(
                "create atomic table tst3 (i INT, ts TIMESTAMP) timestamp(ts) partition by day in volume 'volume'",
                "create table tst3 (i int, ts timestamp) timestamp(ts) partition by day in volume 'volume'"
        );

        assertCreateTable(
                "create atomic table tst4 (i INT, ts TIMESTAMP) timestamp(ts) partition by day in volume 'volume'",
                "create table tst4 (i int, ts timestamp) timestamp(ts) partition by day with maxUncommittedRows=7, in volume 'volume'"
        );

        assertCreateTable(
                "create atomic table tst5 (i INT, ts TIMESTAMP) timestamp(ts) partition by day in volume 'volume'",
                "create table tst5 (i int, ts timestamp) timestamp(ts) partition by day with maxUncommittedRows=7, o3MaxLag=12d, in volume 'volume'"
        );

        assertCreateTable(
                "create atomic table tst6 (i SYMBOL capacity 128 cache index capacity 32, ts TIMESTAMP) timestamp(ts) partition by day in volume 'volume'",
                "create table tst6 (i symbol, ts timestamp), index(i capacity 32) timestamp(ts) partition by day with maxUncommittedRows=7, o3MaxLag=12d, in volume 'volume'"
        );

        assertCreateTable(
                "create atomic table tst7 (i SYMBOL capacity 128 cache index capacity 32, ts TIMESTAMP) in volume 'volume'",
                "create table tst7 (i symbol, ts timestamp), index(i capacity 32) in volume 'volume'"
        );

        assertCreateTable(
                "create atomic table tst8 (i SYMBOL capacity 128 cache index capacity 32, ts TIMESTAMP) in volume 'volume'",
                "create table tst8 (i symbol, ts timestamp), index(i capacity 32) with maxUncommittedRows=7, o3MaxLag=12d, in volume 'volume'"
        );

        assertCreateTable(
                "create atomic table tst8 (i SYMBOL capacity 128 cache index capacity 32, ts TIMESTAMP) timestamp(ts) partition by day in volume 'volume'",
                "create table tst8 (i symbol, ts timestamp), index(i capacity 32) timestamp(ts) partition by day with maxUncommittedRows=7, o3MaxLag=12d, in volume 'volume'"
        );
    }

    @Test
    public void testCreateTableInVolumeBypassWal() throws SqlException {
        Assume.assumeFalse(Os.isWindows()); // soft links are not supported in Windows

        assertCreateTable(
                "create atomic table tst3 (i INT, ts TIMESTAMP) timestamp(ts) partition by day in volume 'volume'",
                "create table tst3 (i int, ts timestamp) timestamp(ts) partition by day bypass wal in volume 'volume'"
        );

        assertCreateTable(
                "create atomic table tst4 (i INT, ts TIMESTAMP) timestamp(ts) partition by day in volume 'volume'",
                "create table tst4 (i int, ts timestamp) timestamp(ts) partition by day bypass wal with maxUncommittedRows=7, in volume 'volume'"
        );

        assertCreateTable(
                "create atomic table tst5 (i INT, ts TIMESTAMP) timestamp(ts) partition by day in volume 'volume'",
                "create table tst5 (i int, ts timestamp) timestamp(ts) partition by day bypass wal with maxUncommittedRows=7, o3MaxLag=12d, in volume 'volume'"
        );

        assertCreateTable(
                "create atomic table tst6 (i SYMBOL capacity 128 cache index capacity 32, ts TIMESTAMP) timestamp(ts) partition by day in volume 'volume'",
                "create table tst6 (i symbol, ts timestamp), index(i capacity 32) timestamp(ts) partition by day bypass wal with maxUncommittedRows=7, o3MaxLag=12d, in volume 'volume'"
        );
    }

    @Test
    public void testCreateTableInVolumeFail() throws Exception {
        assertMemoryLeak(() -> {
            try {
                execute(
                        "create table tst0 (" +
                                "a INT, " +
                                "b BYTE, " +
                                "c CHAR, " +
                                "t TIMESTAMP) " +
                                "TIMESTAMP(t) " +
                                "PARTITION BY YEAR IN VOLUME 12", sqlExecutionContext
                );
                Assert.fail();
            } catch (SqlException e) {
                if (Os.isWindows()) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "'in volume' is not supported on Windows");
                    Assert.assertEquals(89, e.getPosition());
                } else {
                    TestUtils.assertContains(e.getFlyweightMessage(), "volume alias is not allowed [alias=12]");
                    Assert.assertEquals(96, e.getPosition());
                }
            }
        });
    }

    @Test
    public void testCreateTableInVolumeSyntaxError() throws Exception {
        assertSyntaxError(
                "create table tst0 (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c CHAR, " +
                        "t TIMESTAMP) " +
                        "TIMESTAMP(t) " +
                        "PARTITION BY YEAR VOLUME peterson",
                86,
                "unexpected token [VOLUME]"
        );

        assertSyntaxError(
                "create table tst0 (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c CHAR, " +
                        "t TIMESTAMP) " +
                        "TIMESTAMP(t) " +
                        "PARTITION BY YEAR IN peterson",
                89,
                "'volume' expected"
        );

        assertSyntaxError(
                "create table tst0 (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c CHAR, " +
                        "t TIMESTAMP) " +
                        "TIMESTAMP(t) " +
                        "PARTITION BY YEAR IN VOLUME",
                95,
                "path for volume expected"
        );
    }

    @Test
    public void testCreateTableInVolumeWal() throws SqlException {
        Assume.assumeFalse(Os.isWindows()); // soft links are not supported in Windows

        assertCreateTable(
                "create atomic table tst3 (i INT, ts TIMESTAMP) timestamp(ts) partition by day wal in volume 'volume'",
                "create table tst3 (i int, ts timestamp) timestamp(ts) partition by day wal in volume 'volume'"
        );

        assertCreateTable(
                "create atomic table tst4 (i INT, ts TIMESTAMP) timestamp(ts) partition by day wal in volume 'volume'",
                "create table tst4 (i int, ts timestamp) timestamp(ts) partition by day wal with maxUncommittedRows=7, in volume 'volume'"
        );

        assertCreateTable(
                "create atomic table tst5 (i INT, ts TIMESTAMP) timestamp(ts) partition by day wal in volume 'volume'",
                "create table tst5 (i int, ts timestamp) timestamp(ts) partition by day wal with maxUncommittedRows=7, o3MaxLag=12d, in volume 'volume'"
        );

        assertCreateTable(
                "create atomic table tst6 (i SYMBOL capacity 128 cache index capacity 32, ts TIMESTAMP) timestamp(ts) partition by day wal in volume 'volume'",
                "create table tst6 (i symbol, ts timestamp), index(i capacity 32) timestamp(ts) partition by day wal with maxUncommittedRows=7, o3MaxLag=12d, in volume 'volume'"
        );
    }

    @Test
    public void testCreateTableIndexUnsupportedColumnType() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE INDEX, " + // INDEX is not supported for non-SYMBOL columns
                        "c CHAR, " +
                        "t TIMESTAMP) " +
                        "TIMESTAMP(t) " +
                        "PARTITION BY YEAR",
                30,
                "',' or ')' expected"
        );
    }

    @Test
    public void testCreateTableIndexUnsupportedColumnType2() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c CHAR, " +
                        "t TIMESTAMP), " +
                        "INDEX (b) " + // INDEX is not supported for non-SYMBOL columns
                        "TIMESTAMP(t) " +
                        "PARTITION BY YEAR",
                60,
                "indexes are supported only for SYMBOL columns [columnName=b, columnType=BYTE]"
        );
    }

    @Test
    public void testCreateTableInvalidCapacity() throws Exception {
        assertSyntaxError(
                "create table x (a symbol capacity z)",
                34,
                "bad integer"
        );
    }

    @Test
    public void testCreateTableInvalidColumnInIndex() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP, " +
                        "x SYMBOL index, " +
                        "z STRING, " +
                        "bool BOOLEAN), " +
                        "index(k) " +
                        "timestamp(t) " +
                        "partition by YEAR",
                109,
                "Invalid column"
        );
    }

    @Test
    public void testCreateTableInvalidColumnType() throws Exception {
        assertSyntaxError(
                "create table tab (a int, b invalidType)",
                27,
                "unsupported column type"
        );
    }

    @Test
    public void testCreateTableInvalidPartitionBy() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP, " +
                        "x SYMBOL index, " +
                        "z STRING, " +
                        "bool BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by EPOCH",
                128,
                "'NONE', 'HOUR', 'DAY', 'WEEK', 'MONTH', 'YEAR' or '<n> MINUTES' expected"
        );
    }

    @Test
    public void testCreateTableInvalidTimestampColumn() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP, " +
                        "x SYMBOL index, " +
                        "z STRING, " +
                        "bool BOOLEAN) " +
                        "timestamp(zyz) " +
                        "partition by YEAR",
                112,
                "invalid designated timestamp column [name=zyz]"
        );
    }

    @Test
    public void testCreateTableLike() throws Exception {
        assertCreateTable(
                "create atomic table x (like y)",
                "create table x (like y)"
        );
    }

    @Test
    public void testCreateTableMisplacedCastCapacity() throws Exception {
        assertSyntaxError(
                "create table x as (tab), cast(a as double capacity 16)",
                42,
                "')' expected",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testCreateTableMisplacedCastDef() throws Exception {
        assertSyntaxError(
                "create table tab (a int, b long), cast (a as double)",
                34,
                "cast is only supported"
        );
    }

    @Test
    public void testCreateTableMissing() throws Exception {
        assertSyntaxError(
                "create",
                6,
                "'table'"
        );
    }

    @Test
    public void testCreateTableMissingColumnDef() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP, " +
                        "x SYMBOL index, " +
                        "z STRING, " +
                        "bool BOOLEAN, ) " +
                        "timestamp(t) " +
                        "partition by YEAR index",
                102,
                "missing column definition"
        );
    }

    @Test
    public void testCreateTableMissingDef() throws Exception {
        assertSyntaxError("create table xyx", 16, "'(' or 'as' expected");
    }

    @Test
    public void testCreateTableMissingName() throws Exception {
        assertSyntaxError("create table ", 13, "table name or 'if' expected");
    }

    @Test
    public void testCreateTableNoCache() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT," +
                        " b BYTE," +
                        " c SHORT," +
                        " d LONG," +
                        " e FLOAT," +
                        " f DOUBLE," +
                        " g DATE," +
                        " h BINARY," +
                        " t TIMESTAMP," +
                        " x SYMBOL capacity 128 nocache," +
                        " z STRING," +
                        " y BOOLEAN)" +
                        " timestamp(t)" +
                        " partition by YEAR",
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP, " +
                        "x SYMBOL NOCACHE, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        "TIMESTAMP(t) " +
                        "PARTITION by YEAR"
        );
    }

    @Test
    public void testCreateTableNoCacheIndex() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT," +
                        " b BYTE," +
                        " c SHORT," +
                        " d LONG," +
                        " e FLOAT," +
                        " f DOUBLE," +
                        " g DATE," +
                        " h BINARY," +
                        " t TIMESTAMP," +
                        " x SYMBOL capacity 128 nocache index capacity 256," +
                        " z STRING," +
                        " y BOOLEAN)" +
                        " timestamp(t)" +
                        " partition by YEAR",
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP, " +
                        "x SYMBOL nocache index, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by YEAR"
        );
    }

    @Test
    public void testCreateTableOutOfPlaceIndex() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a SYMBOL capacity 128 cache index capacity 256," +
                        " b BYTE," +
                        " c SHORT," +
                        " t TIMESTAMP," +
                        " d LONG," +
                        " e FLOAT," +
                        " f DOUBLE," +
                        " g DATE," +
                        " h BINARY," +
                        " x SYMBOL capacity 128 cache index capacity 256," +
                        " z STRING," +
                        " y BOOLEAN)" +
                        " timestamp(t)" +
                        " partition by MONTH",
                "create table x (" +
                        "a SYMBOL, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "t TIMESTAMP, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "x SYMBOL, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        ", index (a) " +
                        ", index (x) " +
                        "timestamp(t) " +
                        "partition by MONTH"
        );
    }

    @Test
    public void testCreateTableOutOfPlaceIndexAndCapacity() throws SqlException {
        assertCreateTable(
                "create atomic table x (a SYMBOL capacity 128 cache index capacity 16, b BYTE, c SHORT, t TIMESTAMP, d LONG, e FLOAT, g DATE, h BINARY, x SYMBOL capacity 128 cache index capacity 32, z STRING, y BOOLEAN) timestamp(t) partition by MONTH",
                "create table x (a SYMBOL, b BYTE, c SHORT, t TIMESTAMP, d LONG, e FLOAT, g DATE, h BINARY, x SYMBOL, z STRING, y BOOLEAN) , index (a capacity 16) , index (x capacity 24) timestamp(t) partition by MONTH"
        );
    }

    @Test
    public void testCreateTableOutOfPlaceIndexCapacityHigh() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a SYMBOL, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "t TIMESTAMP, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "x SYMBOL, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        ", index (a capacity 16) " +
                        ", index (x capacity 10000000) " +
                        "timestamp(t) " +
                        "partition by MONTH",
                176,
                "max index block capacity is"
        );
    }

    @Test
    public void testCreateTableOutOfPlaceIndexCapacityInvalid() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a SYMBOL, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "t TIMESTAMP, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "x SYMBOL, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        ", index (a capacity 16) " +
                        ", index (x capacity -) " +
                        "timestamp(t) " +
                        "partition by MONTH",
                177,
                "bad integer"
        );
    }

    @Test
    public void testCreateTableOutOfPlaceIndexCapacityLow() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a SYMBOL, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "t TIMESTAMP, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "x SYMBOL, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        ", index (a capacity 16) " +
                        ", index (x capacity 1) " +
                        "timestamp(t) " +
                        "partition by MONTH",
                176,
                "min index block capacity is"
        );
    }

    @Test
    public void testCreateTableOutOfPlaceIndexCapacityLow2() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a SYMBOL, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "t TIMESTAMP, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "x SYMBOL, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        ", index (a capacity 16) " +
                        ", index (x capacity -10) " +
                        "timestamp(t) " +
                        "partition by MONTH",
                176,
                "min index block capacity is"
        );
    }

    @Test
    public void testCreateTableParquetByteStreamSplitRejected() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT PARQUET(BYTE_STREAM_SPLIT), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY",
                30,
                "encoding 'BYTE_STREAM_SPLIT' is not valid for column type"
        );
    }

    @Test
    public void testCreateTableParquetCompression() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT," +
                        " b DOUBLE parquet(default, zstd(3))," +
                        " t TIMESTAMP)" +
                        " timestamp(t)" +
                        " partition by DAY",
                "create table x (" +
                        "a INT, " +
                        "b DOUBLE PARQUET(default, ZSTD(3)), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY"
        );
    }

    @Test
    public void testCreateTableParquetCompressionBrotliLevelTooHigh() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a DOUBLE PARQUET(default, BROTLI(12)), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY",
                49,
                "Brotli compression level must be between 0 and 11"
        );
    }

    @Test
    public void testCreateTableParquetCompressionGzipLevelValid() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT," +
                        " b DOUBLE parquet(default, gzip(9))," +
                        " t TIMESTAMP)" +
                        " timestamp(t)" +
                        " partition by DAY",
                "create table x (" +
                        "a INT, " +
                        "b DOUBLE PARQUET(default, GZIP(9)), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY"
        );
    }

    @Test
    public void testCreateTableParquetCompressionLevelTooHigh() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a DOUBLE PARQUET(default, ZSTD(30)), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY",
                47,
                "ZSTD compression level must be between 1 and 22"
        );
    }

    @Test
    public void testCreateTableParquetCompressionLevelTooLow() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a DOUBLE PARQUET(default, ZSTD(0)), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY",
                47,
                "ZSTD compression level must be between 1 and 22"
        );
    }

    @Test
    public void testCreateTableParquetCompressionOnly() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT," +
                        " b DOUBLE parquet(default, lz4_raw)," +
                        " t TIMESTAMP)" +
                        " timestamp(t)" +
                        " partition by DAY",
                "create table x (" +
                        "a INT, " +
                        "b DOUBLE PARQUET(default, LZ4_RAW), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY"
        );
    }

    @Test
    public void testCreateTableParquetCompressionUncompressed() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT," +
                        " b DOUBLE parquet(default, uncompressed)," +
                        " t TIMESTAMP)" +
                        " timestamp(t)" +
                        " partition by DAY",
                "create table x (" +
                        "a INT, " +
                        "b DOUBLE PARQUET(default, UNCOMPRESSED), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY"
        );
    }

    @Test
    public void testCreateTableParquetCompressionWithSymbol() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "sym SYMBOL capacity 128 cache parquet(default, snappy)," +
                        " ts TIMESTAMP)" +
                        " timestamp(ts)" +
                        " partition by DAY",
                "create table x (" +
                        "sym SYMBOL PARQUET(default, SNAPPY), " +
                        "ts TIMESTAMP) " +
                        "timestamp(ts) " +
                        "partition by DAY"
        );
    }

    @Test
    public void testCreateTableParquetCompressionWithSymbolCapacityCache() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "sym SYMBOL capacity 64 cache parquet(default, snappy)," +
                        " ts TIMESTAMP)" +
                        " timestamp(ts)" +
                        " partition by DAY",
                "create table x (" +
                        "sym SYMBOL CAPACITY 64 CACHE PARQUET(default, SNAPPY), " +
                        "ts TIMESTAMP) " +
                        "timestamp(ts) " +
                        "partition by DAY"
        );
    }

    @Test
    public void testCreateTableParquetCompressionWithSymbolIndex() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "sym SYMBOL capacity 128 cache index capacity 256 parquet(default, snappy)," +
                        " ts TIMESTAMP)" +
                        " timestamp(ts)" +
                        " partition by DAY",
                "create table x (" +
                        "sym SYMBOL INDEX PARQUET(default, SNAPPY), " +
                        "ts TIMESTAMP) " +
                        "timestamp(ts) " +
                        "partition by DAY"
        );
    }

    @Test
    public void testCreateTableParquetDeltaLengthByteArrayRejectedForInt() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT PARQUET(DELTA_LENGTH_BYTE_ARRAY), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY",
                30,
                "encoding 'DELTA_LENGTH_BYTE_ARRAY' is not valid for column type"
        );
    }

    @Test
    public void testCreateTableParquetEncoding() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT parquet(delta_binary_packed)," +
                        " b DOUBLE," +
                        " t TIMESTAMP)" +
                        " timestamp(t)" +
                        " partition by DAY",
                "create table x (" +
                        "a INT PARQUET(DELTA_BINARY_PACKED), " +
                        "b DOUBLE, " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY"
        );
    }

    @Test
    public void testCreateTableParquetEncodingAndCompression() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT parquet(delta_binary_packed, zstd(3))," +
                        " b DOUBLE," +
                        " t TIMESTAMP)" +
                        " timestamp(t)" +
                        " partition by DAY",
                "create table x (" +
                        "a INT PARQUET(DELTA_BINARY_PACKED, ZSTD(3)), " +
                        "b DOUBLE, " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY"
        );
    }

    @Test
    public void testCreateTableParquetEncodingDeltaBinaryPacked() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a LONG parquet(delta_binary_packed)," +
                        " t TIMESTAMP)" +
                        " timestamp(t)" +
                        " partition by DAY",
                "create table x (" +
                        "a LONG PARQUET(DELTA_BINARY_PACKED), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY"
        );
    }

    @Test
    public void testCreateTableParquetEncodingDeltaLengthByteArray() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a STRING parquet(delta_length_byte_array)," +
                        " t TIMESTAMP)" +
                        " timestamp(t)" +
                        " partition by DAY",
                "create table x (" +
                        "a STRING PARQUET(DELTA_LENGTH_BYTE_ARRAY), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY"
        );
    }

    @Test
    public void testCreateTableParquetEncodingInvalidForType() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT PARQUET(DELTA_LENGTH_BYTE_ARRAY), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY",
                30,
                "encoding 'DELTA_LENGTH_BYTE_ARRAY' is not valid for column type"
        );
    }

    @Test
    public void testCreateTableParquetEncodingInvalidName() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a DOUBLE PARQUET(INVALID_ENCODING), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY",
                33,
                "invalid parquet encoding 'INVALID_ENCODING', supported values: plain, rle_dictionary"
        );
    }

    @Test
    public void testCreateTableParquetInvalidCompressionName() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a DOUBLE PARQUET(default, INVALID_CODEC), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY",
                42,
                "invalid parquet compression codec"
        );
    }

    @Test
    public void testCreateTableParquetMultipleColumns() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT parquet(delta_binary_packed, zstd(3))," +
                        " b DOUBLE parquet(plain)," +
                        " d VARCHAR parquet(default, lz4_raw)," +
                        " t TIMESTAMP)" +
                        " timestamp(t)" +
                        " partition by DAY",
                "create table x (" +
                        "a INT PARQUET(DELTA_BINARY_PACKED, ZSTD(3)), " +
                        "b DOUBLE PARQUET(PLAIN), " +
                        "d VARCHAR PARQUET(default, LZ4_RAW), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY"
        );
    }

    @Test
    public void testCreateTableParquetPlainRejectedForVarchar() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a VARCHAR PARQUET(PLAIN), " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY",
                34,
                "encoding 'PLAIN' is not valid for column type"
        );
    }

    @Test
    public void testCreateTableParquetWithSymbol() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT parquet(delta_binary_packed)," +
                        " s SYMBOL capacity 128 cache," +
                        " b DOUBLE," +
                        " t TIMESTAMP)" +
                        " timestamp(t)" +
                        " partition by DAY",
                "create table x (" +
                        "a INT PARQUET(DELTA_BINARY_PACKED), " +
                        "s SYMBOL, " +
                        "b DOUBLE, " +
                        "t TIMESTAMP) " +
                        "timestamp(t) " +
                        "partition by DAY"
        );
    }

    @Test
    public void testCreateTableRoundedSymbolCapacity() throws SqlException {
        assertCreateTable(
                "create atomic table x (" +
                        "a INT," +
                        " b BYTE," +
                        " c SHORT," +
                        " t TIMESTAMP," +
                        " d LONG," +
                        " e FLOAT," +
                        " f DOUBLE," +
                        " g DATE," +
                        " h BINARY," +
                        " x SYMBOL capacity 512 cache," +
                        " z STRING," +
                        " y BOOLEAN)" +
                        " timestamp(t)" +
                        " partition by MONTH",
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "c SHORT, " +
                        "t TIMESTAMP, " +
                        "d LONG, " +
                        "e FLOAT, " +
                        "f DOUBLE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "x SYMBOL capacity 500, " +
                        "z STRING, " +
                        "y BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by MONTH"
        );
    }

    @Test
    public void testCreateTableSupportedSynonymType() throws Exception {
        assertCreateTable(
                "create batch 1000000 table x as (select-choose * from (tab)), cast(b as INT:35)",
                "create table x as (tab), cast(b as integer)",
                modelOf("tab")
                        .col("b", ColumnType.INT)
        );
    }

    @Test
    public void testCreateTableSymbolCapacityHigh() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP, " +
                        "x SYMBOL capacity 1100000000, " +
                        "z STRING, " +
                        "bool BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by YEAR",
                80,
                "max symbol capacity is"
        );
    }

    @Test
    public void testCreateTableSymbolCapacityLow() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP, " +
                        "x SYMBOL capacity -10, " +
                        "z STRING, " +
                        "bool BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by YEAR",
                80,
                "min symbol capacity is"
        );
    }

    @Test
    public void testCreateTableTableNameIsQuotedKeyword() throws SqlException {
        assertModel("create atomic table from (a INT)", "create table \"from\" (a int)", ExecutionModel.CREATE_TABLE);
    }

    @Test
    public void testCreateTableTableNameIsUnquotedKeyword() throws Exception {
        assertQuery("create table from (a int)")
                .fails(13, "table and column names that are SQL keywords have to be enclosed in double quotes, such as \"from\"");
    }

    @Test
    public void testCreateTableUnexpectedToken() throws Exception {
        assertSyntaxError(
                "create table x blah",
                15,
                "unexpected token"
        );
    }

    @Test
    public void testCreateTableUnexpectedToken2() throws Exception {
        assertSyntaxError(
                "create table x (a int, b double), xyz",
                34,
                "unexpected token"
        );
    }

    @Test
    public void testCreateTableUnexpectedTrailingToken() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP, " +
                        "x SYMBOL index, " +
                        "z STRING, " +
                        "bool BOOLEAN) " +
                        "timestamp(t) " +
                        "partition by YEAR index",
                133,
                "unexpected token"
        );
    }

    @Test
    public void testCreateTableUnexpectedTrailingToken2() throws Exception {
        assertSyntaxError(
                "create table x (" +
                        "a INT, " +
                        "b BYTE, " +
                        "g DATE, " +
                        "h BINARY, " +
                        "t TIMESTAMP, " +
                        "x SYMBOL index, " +
                        "z STRING, " +
                        "bool BOOLEAN) " +
                        "timestamp(t) " +
                        " index",
                116,
                "unexpected token"
        );
    }

    @Test
    public void testCreateTableValidSynonymColumnType() throws Exception {
        assertCreateTable(
                "create atomic table tab (a INT, b INT)",
                "create table tab (a int, b integer)"
        );
    }

    @Test
    public void testCreateTableWitInvalidMaxUncommittedRows() throws Exception {
        assertSyntaxError(
                "create table x (a INT, t TIMESTAMP) timestamp(t) partition by DAY WITH maxUncommittedRows=asif,",
                95,
                "could not parse maxUncommittedRows value \"asif\""
        );
    }

    @Test
    public void testCreateTableWitInvalidO3MaxLag() throws Exception {
        assertSyntaxError(
                "create table x (a INT, t TIMESTAMP) timestamp(t) partition by DAY WITH o3MaxLag=asif,",
                89,
                "invalid interval qualifier asif"
        );
    }

    @Test
    public void testCreateTableWithGeoHash1() throws Exception {
        assertCreateTable(
                "create atomic table x (gh GEOHASH(8c), t TIMESTAMP) timestamp(t) partition by DAY",
                "create table x (gh GEOHASH(8c), t TIMESTAMP) timestamp(t) partition by DAY WITH maxUncommittedRows=10000, o3MaxLag=250ms;"
        );
    }

    @Test
    public void testCreateTableWithGeoHash2() throws Exception {
        assertCreateTable(
                "create atomic table x (gh GEOHASH(51b), t TIMESTAMP) timestamp(t) partition by DAY",
                "create table x (gh GEOHASH(51b), t TIMESTAMP) timestamp(t) partition by DAY WITH maxUncommittedRows=10000, o3MaxLag=250ms;"
        );
    }

    @Test
    public void testCreateTableWithGeoHashNoSizeUnit() throws Exception {
        assertSyntaxError(
                "create table x (gh GEOHASH(12), t TIMESTAMP) timestamp(t) partition by DAY",
                26, "invalid GEOHASH size units, must be 'c', 'C' for chars, or 'b', 'B' for bits"
        );
    }

    @Test
    public void testCreateTableWithGeoHashVariablePrecisionIsNotSupportedYet() throws Exception {
        assertSyntaxError(
                "create table x (gh GEOHASH(), t TIMESTAMP) timestamp(t) partition by DAY",
                27, "literal expected"
        );
    }

    @Test
    public void testCreateTableWithGeoHashWrongSize1() throws Exception {
        assertSyntaxError(
                "create table x (gh GEOHASH(0b), t TIMESTAMP) timestamp(t) partition by DAY",
                26, "invalid GEOHASH type precision range, must be [1, 60] bits, provided=0"
        );
    }

    @Test
    public void testCreateTableWithGeoHashWrongSize2() throws Exception {
        assertSyntaxError(
                "create table x (gh GEOHASH(61b), t TIMESTAMP) timestamp(t) partition by DAY",
                26, "invalid GEOHASH type precision range, must be [1, 60] bits, provided=61"
        );
    }

    @Test
    public void testCreateTableWithGeoHashWrongSizeUnit() throws Exception {
        assertSyntaxError(
                "create table x (gh GEOHASH(12s), t TIMESTAMP) timestamp(t) partition by DAY",
                26, "invalid GEOHASH size units, must be 'c', 'C' for chars, or 'b', 'B' for bits"
        );
    }

    @Test
    public void testCreateTableWithInvalidColumnNameShouldFail() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");
        assertSyntaxError("create table x as (select rnd_str('a', 'b', 'c') from long_sequence(10))",
                13,
                "invalid column name [name=rnd_str('a', 'b', 'c'), position=0]"
        );
        assertSyntaxError("create table x as (select 1 \"rnd_str('a', 'b', 'c')\" from long_sequence(10))",
                13,
                "invalid column name [name=rnd_str('a', 'b', 'c'), position=0]"
        );
    }

    @Test
    public void testCreateTableWithInvalidParameter1() throws Exception {
        assertSyntaxError(
                "create table x (a INT, t TIMESTAMP) timestamp(t) partition by DAY WITH maxUncommittedRows=10000, o3invalid=250ms",
                112,
                "unrecognized o3invalid after WITH"
        );
    }

    /**
     * The commit mode is instance-wide ({@code cairo.commit.mode}), read once at startup. The per-table
     * {@code WITH commit_mode='...'} syntax is rejected like any other unknown WITH parameter, so no DDL can
     * quietly ask for a durability grade the server will not give.
     */
    @Test
    public void testCreateTableWithCommitModeIsRejected() throws Exception {
        assertSyntaxError(
                "create table x (a INT, t TIMESTAMP) timestamp(t) partition by DAY WITH commit_mode='adaptive'",
                93,
                "unrecognized commit_mode after WITH"
        );
    }

    @Test
    public void testCreateTableWithInvalidParameter2() throws Exception {
        assertSyntaxError(
                "create table x (a INT, t TIMESTAMP) timestamp(t) partition by DAY WITH maxUncommittedRows=10000 x o3MaxLag=250ms",
                96,
                "unexpected token [x]"
        );
    }

    @Test
    public void testCreateTableWithO3() throws Exception {
        assertCreateTable(
                "create atomic table x (a INT, t TIMESTAMP) timestamp(t) partition by DAY",
                "create table x (a INT, t TIMESTAMP) timestamp(t) partition by DAY WITH maxUncommittedRows=10000, o3MaxLag=250ms;"
        );
    }

    @Test
    public void testCreateTableWithPartialParameter1() throws Exception {
        assertSyntaxError(
                "create table x (a INT, t TIMESTAMP) timestamp(t) partition by DAY WITH maxUncommittedRows=10000, o3MaxLag=",
                105,
                "too few arguments for '=' [found=1,expected=2]"
        );
    }

    @Test
    public void testCreateTableWithPartialParameter2() throws Exception {
        assertSyntaxError(
                "create table x (a INT, t TIMESTAMP) timestamp(t) partition by DAY WITH maxUncommittedRows=10000, o3MaxLag",
                105,
                "expected parameter after WITH"
        );
    }

    @Test
    public void testCreateTableWithPartialParameter3() throws Exception {
        assertSyntaxError(
                "create table x (a INT, t TIMESTAMP) timestamp(t) partition by DAY WITH maxUncommittedRows=10000,",
                95,
                "unexpected token [,]"
        );
    }

    @Test
    public void testCreateTableWithoutDesignatedTimestamp() throws Exception {
        assertSyntaxError(
                "create table x (a timestamp) " +
                        "partition by DAY",
                42,
                "partitioning is possible only on tables with designated timestamps"
        );
    }

    @Test
    public void testCreateUnsupported() throws Exception {
        assertSyntaxError("create object x", 7, "table");
    }

    @Test
    public void testCreateViewSyntax() throws Exception {
        assertSyntaxError(
                "create view",
                11,
                "view name or 'if' expected"
        );

        assertSyntaxError(
                "create view if",
                14,
                "'not' expected"
        );

        assertSyntaxError(
                "create view if abc",
                15,
                "'if not exists' expected"
        );

        assertSyntaxError(
                "create view if not",
                18,
                "'exists' expected"
        );

        assertSyntaxError(
                "create view if not abc",
                19,
                "'if not exists' expected"
        );

        assertSyntaxError(
                "create view if not exists",
                25,
                "view name expected"
        );

        assertSyntaxError(
                "create view if not exists v1",
                28,
                "'as' expected"
        );

        assertSyntaxError(
                "create view v1",
                14,
                "'as' expected"
        );

        assertSyntaxError(
                "create view v1 as",
                17,
                "'(' or 'with' or 'select' expected"
        );

        assertSyntaxError(
                "create view v1 as (",
                19,
                "'with' or 'select' expected"
        );

        assertSyntaxError(
                "create view v1 as select",
                24,
                "[distinct] column expected"
        );

        assertSyntaxError(
                "create view v1 as (select",
                25,
                "[distinct] column expected"
        );

        assertSyntaxError(
                "create view v1 as (select 42",
                28,
                "')' expected"
        );

        assertSyntaxError(
                "create view v1 as (bla)",
                19,
                "table does not exist [table=bla]"
        );
    }

    @Test
    public void testCrossJoin() throws Exception {
        assertSyntaxError("select x from a a cross join b on b.x = a.x", 31, "cannot");
    }

    @Test
    public void testCrossJoin2() throws Exception {
        assertQuery(
                "select-choose a.x x from (select [x] from a a cross join b z) a",
                "select a.x from a a cross join b z",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testCrossJoin3() throws Exception {
        assertQuery(
                "select-choose a.x x from (select [x] from a a join select [x] from c on c.x = a.x cross join b z) a",
                "select a.x from a a " +
                        "cross join b z " +
                        "join c on a.x = c.x",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("x", ColumnType.INT),
                modelOf("c").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testCrossJoinNoAlias() throws Exception {
        assertQuery(
                "select-choose a.x x from (select [x] from a a join select [x] from c on c.x = a.x cross join b) a",
                "select a.x from a a " +
                        "cross join b " +
                        "join c on a.x = c.x",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("x", ColumnType.INT),
                modelOf("c").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testCrossJoinToInnerJoin() throws SqlException {
        assertQuery(
                "select-choose tab1.x x, tab1.y y, tab2.x x1, tab2.z z from (select [x, y] from tab1 join select [x, z] from tab2 on tab2.x = tab1.x)",
                "select * from tab1 cross join tab2  where tab1.x = tab2.x",
                modelOf("tab1").col("x", ColumnType.INT).col("y", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testCrossJoinWithClause() throws SqlException {
        assertQuery(
                "select-choose c.customerId customerId, c.name name, c.age age, c1.customerId customerId1, c1.name name1, c1.age age1 from (select [customerId, name, age] from (select-choose [customerId, name, age] customerId, name, age from (select [customerId, name, age] from customers where name ~ 'X')) c cross join select [customerId, name, age] from (select-choose [customerId, name, age] customerId, name, age from (select [customerId, name, age] from customers where name ~ 'X' and age = 30)) c1) c limit 10",
                "with" +
                        " cust as (customers where name ~ 'X')" +
                        " select * from cust c cross join cust c1 where c1.age = 30 " +
                        " limit 10",
                modelOf("customers")
                        .col("customerId", ColumnType.INT)
                        .col("name", ColumnType.STRING)
                        .col("age", ColumnType.BYTE)
        );
    }

    @Test
    public void testCteWithDoubleParensAndTimestampClauseSampleBy() throws SqlException {
        assertQuery(
                "select-group-by ts, sum(amount) sum from " +
                        "(select-choose [ts, amount] ts, amount from " +
                        "(select-choose [timestamp ts, amount] timestamp ts, amount from " +
                        "(select-choose [timestamp, amount] timestamp, amount from " +
                        "(select [timestamp, amount] from trades timestamp (timestamp) " +
                        "where timestamp in '2024-03-08' or timestamp between ('2024-03-10T08:00:00Z', '2024-03-12'))" +
                        ") timestamp (timestamp))) Test " +
                        "sample by 1d align to calendar time zone 'America/New_York' with offset '00:00'",
                "WITH Test AS ((" +
                        " SELECT timestamp AS ts, amount" +
                        " FROM (" +
                        "  SELECT timestamp, amount FROM trades" +
                        "  WHERE timestamp IN '2024-03-08'" +
                        "  OR timestamp BETWEEN('2024-03-10T08:00:00Z', '2024-03-12')" +
                        " ) timestamp(timestamp))" +
                        ") SELECT ts, sum(amount) FROM Test " +
                        "SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'America/New_York'",
                modelOf("trades")
                        .timestamp("timestamp")
                        .col("amount", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testCursorFromFuncAliasConfusing() throws SqlException {
        assertQuery(
                "select-choose x1 from (long_sequence(2) cross join select-cursor [pg_catalog.pg_class() x1] pg_catalog.pg_class() x1 from (pg_catalog.pg_class()) _xQdbA1)",
                "select pg_catalog.pg_class() x from long_sequence(2)"
        );
    }

    @Test
    public void testCursorFromFuncAliasUnique() throws SqlException {
        assertQuery(
                "select-choose z from (long_sequence(2) cross join select-cursor [pg_catalog.pg_class() z] pg_catalog.pg_class() z from (pg_catalog.pg_class()) _xQdbA1)",
                "select pg_catalog.pg_class() z from long_sequence(2)"
        );
    }

    @Test
    public void testCursorInSelect() throws SqlException {
        assertQuery(
                "select-virtual x1, x1 . n column from (long_sequence(2) cross join select-cursor [pg_catalog.pg_class() x1] pg_catalog.pg_class() x1 from (pg_catalog.pg_class()) _xQdbA1)",
                "select pg_catalog.pg_class() x, (pg_catalog.pg_class()).n from long_sequence(2)"
        );
    }

    @Test
    public void testCursorInSelectConfusingAliases() throws Exception {
        assertQuery("select (pg_catalog.pg_class()).n, (pg_catalog.pg_description()).z, pg_catalog.pg_class() x, pg_catalog.pg_description() x from long_sequence(2)")
                .fails(120, "Duplicate column [name=x]");
    }

    @Test
    public void testCursorInSelectExprFirst() throws SqlException {
        assertQuery(
                "select-virtual pg_class . n column, pg_class x from (select-choose [pg_class] pg_class, pg_class x from (long_sequence(2) cross join select-cursor [pg_catalog.pg_class() pg_class] pg_catalog.pg_class() pg_class from (pg_catalog.pg_class()) _xQdbA1))",
                "select (pg_catalog.pg_class()).n, pg_catalog.pg_class() x from long_sequence(2)"
        );
    }

    @Test
    public void testCursorInSelectNotAliased() throws SqlException {
        assertQuery(
                "select-virtual pg_class, pg_class . n column from (long_sequence(2) cross join select-cursor [pg_catalog.pg_class() pg_class] pg_catalog.pg_class() pg_class from (pg_catalog.pg_class()) _xQdbA1)",
                "select pg_catalog.pg_class(), (pg_catalog.pg_class()).n from long_sequence(2)"
        );
    }

    @Test
    public void testCursorInSelectOneColumn() throws SqlException {
        assertQuery(
                "select-choose x1 from (long_sequence(2) cross join select-cursor [pg_catalog.pg_class() x1] pg_catalog.pg_class() x1 from (pg_catalog.pg_class()) _xQdbA1)",
                "select pg_catalog.pg_class() x from long_sequence(2)"
        );
    }

    @Test
    public void testCursorInSelectOneColumnSansAlias() throws SqlException {
        assertQuery
                (
                        "select-choose pg_class from (long_sequence(2) cross join select-cursor [pg_catalog.pg_class() pg_class] pg_catalog.pg_class() pg_class from (pg_catalog.pg_class()) _xQdbA1)",
                        "select pg_catalog.pg_class() from long_sequence(2)"
                );
    }

    @Test
    public void testCursorInSelectReverseOrder() throws SqlException {
        assertQuery(
                "select-virtual pg_class . n column, pg_class x from (select-choose [pg_class] pg_class, pg_class x from (long_sequence(2) cross join select-cursor [pg_catalog.pg_class() pg_class] pg_catalog.pg_class() pg_class from (pg_catalog.pg_class()) _xQdbA1))",
                "select (pg_catalog.pg_class()).n, pg_catalog.pg_class() x from long_sequence(2)"
        );
    }

    @Test
    public void testCursorInSelectReverseOrderRepeatAlias() throws SqlException {
        assertQuery(
                "select-virtual pg_class . n column, pg_class from (long_sequence(2) cross join select-cursor [pg_catalog.pg_class() pg_class] pg_catalog.pg_class() pg_class from (pg_catalog.pg_class()) _xQdbA1)",
                "select (pg_catalog.pg_class()).n, pg_catalog.pg_class() pg_class from long_sequence(2)"
        );
    }

    @Test
    public void testCursorInSelectSameTwice() throws Exception {
        assertSyntaxError(
                "select (pg_catalog.pg_class()).n, pg_catalog.pg_class() x, pg_catalog.pg_class() X from long_sequence(2)",
                81,
                "Duplicate column [name=X]"
        );
    }

    @Test
    public void testCursorInSelectSameTwiceNonAscii() throws Exception {
        assertSyntaxError(
                "select (pg_catalog.pg_class()).n, pg_catalog.pg_class() 侘寂, pg_catalog.pg_class() 侘寂 from long_sequence(2)",
                82,
                "Duplicate column [name=侘寂]"
        );
    }

    @Test
    public void testCursorInSelectWithAggregation() throws SqlException {
        assertQuery(
                "select-virtual sum - 20 column, column1 from (select-group-by [sum(pg_catalog.pg_class() . n + 1) sum, pg_class . y column1] sum(pg_catalog.pg_class() . n + 1) sum, pg_class . y column1 from (long_sequence(2) cross join select-cursor [pg_catalog.pg_class() pg_class] pg_catalog.pg_class() pg_class from (pg_catalog.pg_class()) _xQdbA1))",
                "select sum((pg_catalog.pg_class()).n + 1) - 20, pg_catalog.pg_class().y from long_sequence(2)"
        );
    }

    @Test
    public void testCursorMultiple() throws SqlException {
        assertQuery(
                "select-choose pg_class, pg_description from (long_sequence(2) cross join select-cursor [pg_catalog.pg_class() pg_class] pg_catalog.pg_class() pg_class from (pg_catalog.pg_class()) _xQdbA1 cross join select-cursor [pg_catalog.pg_description() pg_description] pg_catalog.pg_description() pg_description from (pg_catalog.pg_description()) _xQdbA2)",
                "select pg_catalog.pg_class(), pg_catalog.pg_description() from long_sequence(2)"
        );
    }

    @Test
    public void testCursorMultipleDuplicateAliases() throws Exception {
        assertSyntaxError(
                "select pg_catalog.pg_class() cc, pg_catalog.pg_description() cc from long_sequence(2)",
                61,
                "Duplicate column [name=cc]"
        );
    }

    @Test
    public void testDanglingValues() throws Exception {
        assertSyntaxError("SELECT TRUE TRUE", 12, "dangling expression");
        assertSyntaxError("SELECT AND TRUE TRUE", 16, "dangling expression");
        assertSyntaxError("SELECT NaN NULL", 11, "dangling expression");
        assertSyntaxError("SELECT (1+1) TRUE", 13, "dangling expression");
        assertSyntaxError("SELECT TRUE (1+1)", 12, "dangling expression");
    }

    @Test
    public void testDateaddSubqueryWherePredicateNotErased() throws SqlException {
        // The WHERE predicate "ts > dateadd('d', -7, now())" should NOT be pushed down
        // because 'ts' is an alias for dateadd('d', -1, timestamp), and the RHS dateadd
        // uses now() instead of timestamp. The predicate should stay at the virtual model level.
        assertQuery(
                "select-choose ts, price from (select-virtual [dateadd('d', -(1), timestamp) ts, price] dateadd('d', -(1), timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp)) ts_offset ('d', 1, 0) where ts > dateadd('d', -(7), now()))",
                "SELECT * FROM (SELECT dateadd('d', -1, timestamp) as ts, price FROM trades) WHERE ts > dateadd('d', -7, now())",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp("timestamp")
        );
    }

    @Test
    public void testDisallowDotInColumnAlias() throws Exception {
        assertSyntaxError("select x x.y, y from tab order by x", 10, "',', 'from' or 'over' expected");
    }

    @Test
    public void testDisallowDotInColumnAlias2() throws Exception {
        assertSyntaxError("select x ., y from tab order by x", 9, "not allowed");
    }

    @Test
    public void testDisallowedColumnAliases() throws SqlException {
        assertQuery(
                "select-virtual x + z column, x - z column1, x * z column2, x / z column3, x % z column4, x ^ z column5 from (select [z, x] from tab1)",
                "select x+z, x-z, x*z, x/z, x%z, x^z from tab1",
                modelOf("tab1")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.INT)
        );
    }

    @Test
    public void testDodgyCaseExpression() throws Exception {
        assertSyntaxError(
                "select case end + 1, b from tab",
                12,
                "'when' expected",
                modelOf("tab").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testDottedConstAlias() throws Exception {
        assertQuery("select '.f.e.j.hve', 'djnfkvbjke'")
                .expectSize()
                .noLeakCheck()
                .returns("""
                        column1\tdjnfkvbjke
                        .f.e.j.hve\tdjnfkvbjke
                        """);
    }

    @Test
    public void testDottedConstAlias2() throws Exception {
        assertQuery("select '.f.e.j.hve' column1, 'djnfkvbjke', 2.2, 'a.a', 6.4")
                .expectSize()
                .noLeakCheck()
                .returns("""
                        column1\tdjnfkvbjke\tcolumn2\tcolumn3\tcolumn4
                        .f.e.j.hve\tdjnfkvbjke\t2.2\ta.a\t6.4
                        """);
    }

    @Test
    public void testDottedConstAlias3() throws Exception {
        assertQuery("select '.f.e.j.hve', 'djnfkvbjke', 2.2 column1, 'aghtrtr.ahnyyn', 6.4")
                .expectSize()
                .noLeakCheck()
                .returns("""
                        column2\tdjnfkvbjke\tcolumn1\tcolumn3\tcolumn4
                        .f.e.j.hve\tdjnfkvbjke\t2.2\taghtrtr.ahnyyn\t6.4
                        """);
    }

    @Test
    public void testDottedConstAlias4() throws Exception {
        assertQuery("select a.x, b.x from long_sequence(10) a cross join long_sequence(10) b")
                .noRandomAccess()
                .expectSize()
                .noLeakCheck()
                .returns("""
                        x\tx1
                        1\t1
                        1\t2
                        1\t3
                        1\t4
                        1\t5
                        1\t6
                        1\t7
                        1\t8
                        1\t9
                        1\t10
                        2\t1
                        2\t2
                        2\t3
                        2\t4
                        2\t5
                        2\t6
                        2\t7
                        2\t8
                        2\t9
                        2\t10
                        3\t1
                        3\t2
                        3\t3
                        3\t4
                        3\t5
                        3\t6
                        3\t7
                        3\t8
                        3\t9
                        3\t10
                        4\t1
                        4\t2
                        4\t3
                        4\t4
                        4\t5
                        4\t6
                        4\t7
                        4\t8
                        4\t9
                        4\t10
                        5\t1
                        5\t2
                        5\t3
                        5\t4
                        5\t5
                        5\t6
                        5\t7
                        5\t8
                        5\t9
                        5\t10
                        6\t1
                        6\t2
                        6\t3
                        6\t4
                        6\t5
                        6\t6
                        6\t7
                        6\t8
                        6\t9
                        6\t10
                        7\t1
                        7\t2
                        7\t3
                        7\t4
                        7\t5
                        7\t6
                        7\t7
                        7\t8
                        7\t9
                        7\t10
                        8\t1
                        8\t2
                        8\t3
                        8\t4
                        8\t5
                        8\t6
                        8\t7
                        8\t8
                        8\t9
                        8\t10
                        9\t1
                        9\t2
                        9\t3
                        9\t4
                        9\t5
                        9\t6
                        9\t7
                        9\t8
                        9\t9
                        9\t10
                        10\t1
                        10\t2
                        10\t3
                        10\t4
                        10\t5
                        10\t6
                        10\t7
                        10\t8
                        10\t9
                        10\t10
                        """);
    }

    @Test
    public void testDropAll0() throws Exception {
        assertSyntaxError(
                "drop foobar",
                5,
                "'table' or 'view' or 'materialized view' or 'all' expected"
        );
    }

    @Test
    public void testDropAll1() throws Exception {
        assertSyntaxError(
                "drop all foobar",
                9,
                "unexpected token [foobar]"
        );
    }

    @Test
    public void testDropAll2() throws Exception {
        assertSyntaxError(
                "drop all tables foobar",
                16,
                "unexpected token [foobar]"
        );
    }

    @Test
    public void testDropMatViewIfExistsMissingName() throws Exception {
        assertSyntaxError(
                "drop materialized view if exists",
                32,
                "view name expected"
        );
    }

    @Test
    public void testDropMatViewMissingName() throws Exception {
        assertSyntaxError(
                "drop materialized view",
                18,
                "expected [IF EXISTS] mat-view-name"
        );
    }

    @Test
    public void testDropMatViewMissingView() throws Exception {
        assertSyntaxError(
                "drop materialized tab1",
                18,
                "expected VIEW"
        );
    }

    @Test
    public void testDropTablesMissingComma() throws Exception {
        assertSyntaxError(
                "drop tables tab1 tab2",
                5,
                "'table' or 'view' or 'materialized view' or 'all' expected",
                modelOf("tab1").col("a", ColumnType.INT).col("b", ColumnType.INT),
                modelOf("tab2").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testDropTablesMissingName() throws Exception {
        assertSyntaxError(
                "drop tables tab1, ",
                5,
                "'table' or 'view' or 'materialized view' or 'all' expected",
                modelOf("tab1").col("a", ColumnType.INT).col("b", ColumnType.INT),
                modelOf("tab2").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testDropTablesTableIsSingular() throws Exception {
        assertSyntaxError(
                "drop table tab1, tab2",
                15,
                "unexpected token [,]",
                modelOf("tab1").col("a", ColumnType.INT).col("b", ColumnType.INT),
                modelOf("tab2").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testDropViewSyntax() throws Exception {
        assertSyntaxError(
                "drop view",
                9,
                "expected [IF EXISTS] view-name"
        );

        assertSyntaxError(
                "drop view if",
                12,
                "expected EXISTS view-name"
        );

        assertSyntaxError(
                "drop view if exists",
                19,
                "view name expected"
        );

        assertSyntaxError(
                "drop view bla",
                10,
                "view does not exist [view=bla]"
        );
    }

    @Test
    public void testDuplicateAlias() throws Exception {
        assertSyntaxError(
                "customers a" +
                        " cross join orders a", 30, "Duplicate table or alias: a",
                modelOf("customers").col("customerId", ColumnType.INT).col("customerName", ColumnType.STRING),
                modelOf("orders").col("customerId", ColumnType.INT).col("product", ColumnType.STRING)
        );
    }

    @Test
    public void testDuplicateColumnErrorPos() throws Exception {
        assertQuery("create table test(col1 int, col2 long, col3 double, col4 string, ts timestamp, col4 symbol) timestamp(ts) partition by DAY;")
                .fails(79, "Duplicate column [name=col4]");
    }

    @Test
    public void testDuplicateColumnGroupBy() throws SqlException {
        assertQuery(
                "select-choose b, sum, k1, k1 k from (select-group-by [b, sum(a) sum, k1] b, sum(a) sum, k1 from (select-choose [b, a, k k1] b, a, k k1, timestamp from (select [b, a, k] from x y timestamp (timestamp)) y) y sample by 3h) y",
                "select b, sum(a), k k1, k from x y sample by 3h align to first observation",
                modelOf("x").col("a", ColumnType.DOUBLE).col("b", ColumnType.SYMBOL).col("k", ColumnType.TIMESTAMP).timestamp()
        );
    }

    @Test
    public void testDuplicateColumnsBasicSelect() throws SqlException {
        assertQuery(
                "select-choose b, a, k k1, k from (select [b, a, k] from x timestamp (timestamp))",
                "select b, a, k k1, k from x",
                modelOf("x").col("a", ColumnType.DOUBLE).col("b", ColumnType.SYMBOL).col("k", ColumnType.TIMESTAMP).timestamp()
        );
    }

    @Test
    public void testDuplicateColumnsVirtualAndGroupBySelect() throws SqlException {
        assertQuery(
                "select-choose sum, column, k1, k1 k from (select-group-by [sum(b + a) sum, column, k1] sum(b + a) sum, column, k1 from (select-virtual [a, b, a + b column, k1] a, b, a + b column, k1, timestamp from (select-choose [a, b, k k1] a, b, k k1, timestamp from (select [a, b, k] from x timestamp (timestamp)))) sample by 1m)",
                "select sum(b+a), a+b, k k1, k from x sample by 1m align to first observation",
                modelOf("x").col("a", ColumnType.DOUBLE).col("b", ColumnType.SYMBOL).col("k", ColumnType.TIMESTAMP).timestamp()
        );
    }

    @Test
    public void testDuplicateColumnsVirtualSelect() throws SqlException {
        assertQuery(
                "select-virtual b + a column, k1, k1 k from (select-choose [a, b, k k1] a, b, k k1 from (select [a, b, k] from x timestamp (timestamp)))",
                "select b+a, k k1, k from x",
                modelOf("x").col("a", ColumnType.DOUBLE).col("b", ColumnType.SYMBOL).col("k", ColumnType.TIMESTAMP).timestamp()
        );
    }

    @Test
    public void testDuplicateTables() throws Exception {
        assertQuery(
                "select-choose customers.customerId customerId, customers.customerName customerName, cust.customerId customerId1, cust.customerName customerName1 from (select [customerId, customerName] from customers cross join select [customerId, customerName] from customers cust)",
                "customers cross join customers cust",
                modelOf("customers").col("customerId", ColumnType.INT).col("customerName", ColumnType.STRING),
                modelOf("orders").col("customerId", ColumnType.INT).col("product", ColumnType.STRING)
        );
    }

    @Test
    public void testEmptyColumnAliasDisallowed() throws Exception {
        assertSyntaxError("select x as '' from long_sequence(1)", 12, "non-empty identifier");
        assertSyntaxError("select 'x' '' from long_sequence(1)", 11, "non-empty identifier");
        assertSyntaxError("select x as \"\" from long_sequence(1)", 12, "non-empty identifier");
    }

    @Test
    public void testEmptyCommonTableExpressionNameDisallowed() throws Exception {
        assertSyntaxError("with \"\" as (select 'a' ) select * from \"\"", 5, "empty");
    }

    @Test
    public void testEmptyOrderBy() throws Exception {
        assertSyntaxError("select x, y from tab order by", 29, "literal expected");
    }

    @Test
    public void testEmptySampleBy() throws Exception {
        assertSyntaxError("select x, y from tab sample by", 30, "time interval unit expected");
    }

    @Test
    public void testEmptyTableAliasDisallowed() throws Exception {
        assertSyntaxError("select x from long_sequence(1) ''", 31, "table alias");
        assertSyntaxError("select x from long_sequence(1) as ''", 34, "table alias");
        assertSyntaxError("select * from long_sequence(1) \"\"", 31, "table alias");
        assertSyntaxError("select * from long_sequence(1) as \"\"", 34, "table alias");
        assertSyntaxError("select ''.* from long_sequence(1) as ''", 37, "table alias");
        assertSyntaxError("select \"\".* from long_sequence(1) as \"\"", 37, "table alias");
        assertSyntaxError("select ''.\"*\" from long_sequence(1) as ''", 39, "table alias");
    }

    @Test
    public void testEmptyWhere() throws Exception {
        assertQuery("(select a.tag, a.seq hi, b.seq lo from tab a asof join tab b on (tag)) where")
                .ddl("""
                        create table tab (
                            tag string,
                            seq long
                        )""")
                .fails(71, "empty where clause");
    }

    @Test
    public void testEqualsConstantTransitivityLhs() throws Exception {
        assertQueryWithOuterJoinType(
                "select-choose c.customerId customerId, o.customerId customerId1 from (select [customerId] from customers c #OUTER_JOIN_TYPE join (select [customerId] from orders o where customerId = 100) o on o.customerId = c.customerId where 100 = customerId) c",
                "select-choose c.customerId customerId, o.customerId customerId1 from (select [customerId] from customers c #OUTER_JOIN_TYPE join (select [customerId] from orders o where customerId = 100) o on o.customerId = c.customerId post-join-where 100 = c.customerId) c",
                "customers c" +
                        " #OUTER_JOIN_TYPE join orders o on c.customerId = o.customerId" +
                        " where 100 = c.customerId",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testEqualsConstantTransitivityRhs() throws Exception {
        assertQueryWithOuterJoinType(
                "select-choose c.customerId customerId, o.customerId customerId1 from (select [customerId] from customers c #OUTER_JOIN_TYPE join (select [customerId] from orders o where customerId = 100) o on o.customerId = c.customerId where customerId = 100) c",
                "select-choose c.customerId customerId, o.customerId customerId1 from (select [customerId] from customers c #OUTER_JOIN_TYPE join (select [customerId] from orders o where customerId = 100) o on o.customerId = c.customerId post-join-where c.customerId = 100) c",
                "customers c" +
                        " #OUTER_JOIN_TYPE join orders o on c.customerId = o.customerId" +
                        " where c.customerId = 100",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testEraseColumnPrefix() throws SqlException {
        assertQuery(
                "select-choose name from (select [name] from cust where name ~ 'x')",
                "cust where cust.name ~ 'x'",
                modelOf("cust").col("name", ColumnType.STRING)
        );
    }

    @Test
    public void testEraseColumnPrefixInJoin() throws Exception {
        assertQueryWithOuterJoinType(
                "select-choose c.customerId customerId, o.customerId customerId1, o.x x from (select [customerId] from customers c #OUTER_JOIN_TYPE join select [customerId, x] from (select-choose [customerId, x] customerId, x from (select [customerId, x] from orders o where x = 10 and customerId = 100) o) o on customerId = c.customerId where customerId = 100) c",
                "select-choose c.customerId customerId, o.customerId customerId1, o.x x from (select [customerId] from customers c #OUTER_JOIN_TYPE join select [customerId, x] from (select-choose [customerId, x] customerId, x from (select [customerId, x] from orders o where x = 10 and customerId = 100) o) o on customerId = c.customerId post-join-where c.customerId = 100) c",
                "customers c" +
                        " #OUTER_JOIN_TYPE join (orders o where o.x = 10) o on c.customerId = o.customerId" +
                        " where c.customerId = 100",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders")
                        .col("customerId", ColumnType.INT)
                        .col("x", ColumnType.INT)
        );
    }

    @Test
    public void testEraseColumnPrefixInJoinWithNestedUnion() throws Exception {
        assertQueryWithOuterJoinType(
                "select-choose c.customerId customerId, o.customerId customerId1, o.x x from (select [customerId] from customers c #OUTER_JOIN_TYPE join select [customerId, x] from (select-choose [customerId, x] customerId, x from (select [customerId, x] from (select-choose [customerId, x] customerId, x from (select [customerId, x] from orders) union select-choose [customerId, x] customerId, x from (select [customerId, x] from orders)) o where x = 10 and customerId = 100) o) o on customerId = c.customerId where customerId = 100) c",
                "select-choose c.customerId customerId, o.customerId customerId1, o.x x from (select [customerId] from customers c #OUTER_JOIN_TYPE join select [customerId, x] from (select-choose [customerId, x] customerId, x from (select [customerId, x] from (select-choose [customerId, x] customerId, x from (select [customerId, x] from orders) union select-choose [customerId, x] customerId, x from (select [customerId, x] from orders)) o where x = 10 and customerId = 100) o) o on customerId = c.customerId post-join-where c.customerId = 100) c",
                "customers c" +
                        " #OUTER_JOIN_TYPE join ((orders union orders) o where o.x = 10) o on c.customerId = o.customerId" +
                        " where c.customerId = 100",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders")
                        .col("customerId", ColumnType.INT)
                        .col("x", ColumnType.INT)
        );
    }

    @Test
    public void testEraseColumnPrefixInJoinWithOuterUnion() throws Exception {
        assertQueryWithOuterJoinType(
                "select-choose customerId from (select-choose [c.customerId customerId] c.customerId customerId from (select [customerId] from customers c #OUTER_JOIN_TYPE join select [customerId] from (select-choose [customerId] customerId, x from (select [customerId, x] from orders o where x = 10 and customerId = 100) o) o on customerId = c.customerId where customerId = 100) c)" +
                        " union all" +
                        " select-choose customerId from (select-choose [c.customerId customerId] c.customerId customerId from (select [customerId] from customers c #OUTER_JOIN_TYPE join (select [customerId] from orders o where customerId = 100) o on o.customerId = c.customerId where customerId = 100) c)",
                "select-choose customerId from (select-choose [c.customerId customerId] c.customerId customerId from (select [customerId] from customers c #OUTER_JOIN_TYPE join select [customerId] from (select-choose [customerId] customerId, x from (select [customerId, x] from orders o where x = 10 and customerId = 100) o) o on customerId = c.customerId post-join-where c.customerId = 100) c)" +
                        " union all" +
                        " select-choose customerId from (select-choose [c.customerId customerId] c.customerId customerId from (select [customerId] from customers c #OUTER_JOIN_TYPE join (select [customerId] from orders o where customerId = 100) o on o.customerId = c.customerId post-join-where c.customerId = 100) c)",
                "(select c.customerId" +
                        " from customers c" +
                        " #OUTER_JOIN_TYPE join (orders o where o.x = 10) o on c.customerId = o.customerId" +
                        " where c.customerId = 100)" +
                        " union all" +
                        " (select c.customerId " +
                        "  from customers c" +
                        "  #OUTER_JOIN_TYPE join orders o on c.customerId = o.customerId" +
                        "  where c.customerId = 100)",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders")
                        .col("customerId", ColumnType.INT)
                        .col("x", ColumnType.INT)
        );
    }

    @Test
    public void testExcelODBCQ2() throws Exception {
        assertQuery(
                "select-choose" +
                        " ta.attname attname," +
                        " ia.attnum attnum," +
                        " ic.relname relname," +
                        " n.nspname nspname," +
                        " tc.relname relname1" +
                        " from (" +
                        "select [attname, attnum, attrelid, attisdropped] from pg_catalog.pg_attribute() ta" +
                        " join (select" +
                        " [relname, oid, relnamespace]" +
                        " from pg_catalog.pg_class() tc" +
                        " where relname = 'telemetry_config') tc" +
                        " on tc.oid = ta.attrelid" +
                        " join (select" +
                        " [indexrelid, indkey, indrelid, indisprimary]" +
                        " from pg_catalog.pg_index() i" +
                        " where indisprimary = 't') i" +
                        " on i.indrelid = ta.attrelid" +
                        " join (" +
                        "select [attnum, attrelid, attisdropped]" +
                        " from pg_catalog.pg_attribute() ia" +
                        " where not(attisdropped)) ia" +
                        " on ia.attrelid = i.indexrelid" +
                        " post-join-where ta.attnum = i.indkey[ia.attnum - 1]" +
                        " join (select [nspname, oid]" +
                        " from pg_catalog.pg_namespace() n" +
                        " where nspname = 'public') n" +
                        " on n.oid = tc.relnamespace" +
                        " join select [relname, oid]" +
                        " from pg_catalog.pg_class() ic" +
                        " on ic.oid = i.indexrelid" +
                        " where not(attisdropped)) ta" +
                        " order by attnum",
                """
                        select
                          ta.attname,
                          ia.attnum,
                          ic.relname,
                          n.nspname,
                          tc.relname
                        from
                          pg_catalog.pg_attribute ta,
                          pg_catalog.pg_attribute ia,
                          pg_catalog.pg_class tc,
                          pg_catalog.pg_index i,
                          pg_catalog.pg_namespace n,
                          pg_catalog.pg_class ic
                        where
                          tc.relname = 'telemetry_config'
                          AND n.nspname = 'public'
                          AND tc.oid = i.indrelid
                          AND n.oid = tc.relnamespace
                          AND i.indisprimary = 't'
                          AND ia.attrelid = i.indexrelid
                          AND ta.attrelid = i.indrelid
                          AND ta.attnum = i.indkey [ ia.attnum -1 ]
                          AND (NOT ta.attisdropped)
                          AND (NOT ia.attisdropped)
                          AND ic.oid = i.indexrelid
                        order by
                          ia.attnum
                        ;
                        """
        );
    }

    @Test
    public void testExcelODBCQ3() throws Exception {
        assertQuery(
                "select-virtual" +
                        " attname, attnum, relname, nspname, NULL NULL" +
                        " from (select-choose" +
                        " [ta.attname attname, ia.attnum attnum, ic.relname relname, n.nspname nspname]" +
                        " ta.attname attname, ia.attnum attnum, ic.relname relname, n.nspname nspname" +
                        " from (select" +
                        " [attname, attnum, attrelid, attisdropped]" +
                        " from pg_catalog.pg_attribute() ta" +
                        " join select" +
                        " [indexrelid, indkey, indrelid]" +
                        " from pg_catalog.pg_index() i" +
                        " on i.indrelid = ta.attrelid" +
                        " join (select" +
                        " [attnum, attrelid, attisdropped]" +
                        " from pg_catalog.pg_attribute() ia" +
                        " where not(attisdropped)) ia" +
                        " on ia.attrelid = i.indexrelid" +
                        " post-join-where ta.attnum = i.indkey[ia.attnum - 1]" +
                        " join (select [relname, oid, relnamespace]" +
                        " from pg_catalog.pg_class() ic" +
                        " where relname = 'telemetry_config_pkey') ic" +
                        " on ic.oid = ia.attrelid" +
                        " join (select [nspname, oid]" +
                        " from pg_catalog.pg_namespace() n" +
                        " where nspname = 'public') n" +
                        " on n.oid = ic.relnamespace" +
                        " where not(attisdropped)) ta) ta" +
                        " order by attnum",
                """
                        select
                          ta.attname,
                          ia.attnum,
                          ic.relname,
                          n.nspname,
                          NULL
                        from
                          pg_catalog.pg_attribute ta,
                          pg_catalog.pg_attribute ia,
                          pg_catalog.pg_class ic,
                          pg_catalog.pg_index i,
                          pg_catalog.pg_namespace n
                        where
                          ic.relname = 'telemetry_config_pkey'
                          AND n.nspname = 'public'
                          AND ic.oid = i.indexrelid
                          AND n.oid = ic.relnamespace
                          AND ia.attrelid = i.indexrelid
                          AND ta.attrelid = i.indrelid
                          AND ta.attnum = i.indkey [ ia.attnum -1 ]
                          AND (NOT ta.attisdropped)
                          AND (NOT ia.attisdropped)
                        order by
                          ia.attnum
                        ;
                        """
        );
    }

    @Test
    public void testExceptSansSelect() throws Exception {
        assertQuery(
                "select-choose ts, x from (select-choose [ts, x] ts, x from (select [ts, x] from t1) except select-choose [ts, x] ts, x from (select [ts, x] from t2))",
                "(t1 except t2)",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT),
                modelOf("t2").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );
    }

    @Test
    public void testExplainWithBadFormat() throws Exception {
        assertSyntaxError(
                "explain (format xyz) select * from x", 16, "unexpected explain format found",
                modelOf("x").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testExplainWithBadOption() throws Exception {
        assertSyntaxError(
                "explain (xyz) select * from x", 14, "table and column names that are SQL keywords have to be enclosed in double quotes, such as \"select\"",
                modelOf("x").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testExplainWithBadSql1() throws Exception {
        assertSyntaxError(
                "explain select 1)", 16, "unexpected token [)]",
                modelOf("x").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testExplainWithBadSql2() throws Exception {
        assertSyntaxError(
                "explain select 1))", 16, "unexpected token [)]",
                modelOf("x").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testExplainWithDefaultFormat() throws Exception {
        assertModel(
                "EXPLAIN (FORMAT TEXT) ",
                "explain select * from x", ExecutionModel.EXPLAIN,
                modelOf("x").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testExplainWithJsonFormat() throws Exception {
        assertModel(
                "EXPLAIN (FORMAT JSON) ",
                "explain (format json) select * from x", ExecutionModel.EXPLAIN,
                modelOf("x").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testExplainWithMissingFormat() throws Exception {
        assertSyntaxError(
                "explain (format) select * from x", 15, "unexpected explain format found",
                modelOf("x").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testExplainWithQueryInParentheses1() throws Exception {
        assertModel(
                "EXPLAIN (FORMAT TEXT) ",
                "explain (select x from x) ", ExecutionModel.EXPLAIN,
                modelOf("x").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testExplainWithQueryInParentheses2() throws Exception {
        assertModel(
                "EXPLAIN (FORMAT TEXT) ",
                "explain (x) ", ExecutionModel.EXPLAIN,
                modelOf("x").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testExplainWithTextFormat() throws Exception {
        assertModel(
                "EXPLAIN (FORMAT TEXT) ",
                "explain (format text ) select * from x", ExecutionModel.EXPLAIN,
                modelOf("x").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testExpressionAliasCastOfSubQuery() throws Exception {
        // Regression: with alias expressions on (the production default), generateColumnAlias()
        // prints the column through ExpressionNode.toSink(), whose cast branch read the token of
        // a sub-query operand, which is null, and threw a NullPointerException. Each statement
        // must fail with the positioned function resolution error instead, as it does with
        // alias expressions off.
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");
        assertSyntaxError(
                "SELECT (SELECT 1)::STRING",
                17,
                "there is no matching function `cast` with the argument types: (CURSOR, STRING)"
        );
        assertSyntaxError(
                "SELECT CAST((SELECT 1) AS STRING)",
                7,
                "there is no matching function `cast` with the argument types: (CURSOR, STRING)"
        );
        assertSyntaxError(
                "SELECT a, (SELECT 'a')::STRING FROM xyz",
                22,
                "there is no matching function `cast` with the argument types: (CURSOR, STRING)",
                modelOf("xyz").col("a", ColumnType.STRING)
        );
    }

    @Test
    public void testExpressionAliasDots() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");
        assertQuery(
                "select-virtual floor(1.2) \"floor(1.2)\", 'Hello there.' \"'Hello there.'\" from (long_sequence(1))",
                "select floor(1.2), 'Hello there.'"
        );
    }

    @Test
    public void testExpressionAliasFunctions() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");
        assertQuery(
                "select-virtual trim(a) trim(a), floor(b) floor(b) from (select [a, b] from xyz timestamp (ts))",
                "select trim(a), floor(b) from xyz",
                modelOf("xyz")
                        .col("b", ColumnType.DOUBLE)
                        .col("a", ColumnType.STRING)
                        .timestamp("ts")
        );
    }

    @Test
    public void testExpressionAliasOperators() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");
        assertQuery(
                "select-virtual a * 2 + b / (d - c) 'a * 2 + b / (d - c)' from (select [a, b, c, d] from xyz timestamp (ts))",
                "select a*2+b/(d-c) from xyz",
                modelOf("xyz")
                        .col("d", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("a", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testExpressionAliasOptOut() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "false");
        assertQuery(
                "select-virtual trim(a) trim, 1 + 1 column from (select [a] from xyz timestamp (ts))",
                "select trim(a), 1 + 1 from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.STRING)
                        .timestamp("ts")
        );
    }

    @Test
    public void testExpressionIsNotNull() throws Exception {
        assertQuery(
                "select-choose tab1.ts ts, tab1.x x, tab2.y y from (select [ts, x] from tab1 timestamp (ts) join select [y] from tab2 on tab2.y = tab1.x where coalesce(x, 42) != null)",
                "tab1 join tab2 on tab1.x = tab2.y where coalesce(tab1.x, 42) is not null",
                modelOf("tab1").timestamp("ts").col("x", ColumnType.INT),
                modelOf("tab2").col("y", ColumnType.INT)
        );
    }

    @Test
    public void testExpressionIsNull() throws Exception {
        assertQuery(
                "select-choose tab1.ts ts, tab1.x x, tab2.y y from (select [ts, x] from tab1 timestamp (ts) join select [y] from tab2 on tab2.y = tab1.x where coalesce(x, 42) = null)",
                "tab1 join tab2 on tab1.x = tab2.y where coalesce(tab1.x, 42) is null",
                modelOf("tab1").timestamp("ts").col("x", ColumnType.INT),
                modelOf("tab2").col("y", ColumnType.INT)
        );
    }

    @Test
    public void testExpressionSyntaxError() throws Exception {
        assertSyntaxError("select x from a where a + b(c,) > 10", 30, "missing argument");

        // when AST cache is not cleared below query will pick up "garbage" and will misrepresent error
        assertSyntaxError(
                "orders join customers on orders.customerId = c.customerId", 45, "alias",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT).col("productName", ColumnType.STRING).col("productId", ColumnType.INT)
        );
    }

    @Test
    public void testExtraComma2OrderByInWindowFunction() throws Exception {
        assertSyntaxError("select a,b, f(c) over (partition by b order by ts,) from xyz", 50, "Expression expected");
    }

    @Test
    public void testExtraCommaOrderByInWindowFunction() throws Exception {
        assertSyntaxError("select a,b, f(c) over (partition by b order by ,ts) from xyz", 47, "Expression expected");
    }

    @Test
    public void testExtraCommaPartitionByInWindowFunction() throws Exception {
        assertSyntaxError(
                "select a,b, f(c) over (partition by b, order by ts) from xyz",
                39,
                "column name expected"
        );
    }

    @Test
    public void testFailureOrderByGroupByColPrefixed() throws Exception {
        assertQuery("select a, sum(b) b from tab order by tab.b, a")
                .ddl("""
                        create table tab (
                            a int,
                            b int
                        )""")
                .fails(37, "Invalid column: tab.b");
    }

    @Test
    public void testFailureOrderByGroupByColPrefixed2() throws Exception {
        assertQuery("select a, sum(b) b from tab order by a, tab.b")
                .ddl("""
                        create table tab (
                            a int,
                            b int
                        )""")
                .fails(40, "Invalid column: tab.b");
    }

    @Test
    public void testFailureOrderByGroupByColPrefixed3() throws Exception {
        assertQuery("select a, sum(b) b from tab order by tab.a, tab.b")
                .ddl("""
                        create table tab (
                            a int,
                            b int
                        )""")
                .fails(44, "Invalid column: tab.b");
    }

    @Test
    public void testFailureOrderByOnOuterResultWhenOrderByColumnIsNotSelected() throws Exception {
        assertQuery("select x, sum(2*y+x) + sum(3/x) z from tab order by z asc, tab.y desc")
                .ddl("""
                        create table tab (
                            x double,
                            y int
                        )""")
                .fails(59, "Invalid column: tab.y");
    }

    @Test
    public void testFilter1() throws SqlException {
        assertQuery(
                "select-virtual x, (x + 10)::timestamp cast from (select-virtual [x, rnd_double() rnd] x, rnd_double() rnd from (select [x] from long_sequence(100000)) where rnd < 0.9999)",
                "select x, cast(x+10 as timestamp) from (select x, rnd_double() rnd from long_sequence(100000)) where rnd<0.9999"
        );
    }

    @Test
    public void testFilter2() throws Exception {
        assertQuery(
                "select-virtual customerId + 1 column, name, count from (select-group-by [customerId, customerName name, count() count] customerId, customerName name, count() count from (select [customerId, customerName] from customers where customerName = 'X'))",
                "select customerId+1, name, count from (select customerId, customerName name, count() count from customers) where name = 'X'",
                modelOf("customers").col("customerId", ColumnType.INT).col("customerName", ColumnType.STRING),
                modelOf("orders").col("orderId", ColumnType.INT).col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testFilterOnGroupBy() throws SqlException {
        assertQuery(
                "select-choose hash, count from (select-group-by [hash, count() count] hash, count() count from (select [hash] from transactions.csv) where count > 1)",
                "select * from (select hash, count() from 'transactions.csv') where count > 1;",
                modelOf("transactions.csv").col("hash", ColumnType.LONG256)
        );
    }

    @Test
    public void testFilterOnSubQuery() throws Exception {
        assertQueryWithOuterJoinType(
                "select-choose c.customerId customerId, c.customerName customerName, c.count count, o.orderId orderId, o.customerId customerId1 from (select [customerId, customerName, count] from (select-group-by [customerId, customerName, count() count] customerId, customerName, count() count from (select [customerId, customerName] from customers where customerId > 400 and customerId < 1200) where count > 1) c #OUTER_JOIN_TYPE join select [orderId, customerId] from orders o on o.customerId = c.customerId post-join-where o.orderId = NaN) c order by customerId",
                "select-choose c.customerId customerId, c.customerName customerName, c.count count, o.orderId orderId, o.customerId customerId1 from (select [customerId, customerName, count] from (select-group-by [customerId, customerName, count() count] customerId, customerName, count() count from (select [customerId, customerName] from customers)) c right join (select [orderId, customerId] from orders o where orderId = NaN) o on o.customerId = c.customerId post-join-where c.customerId > 400 and c.customerId < 1200 and count > 1) c order by customerId",
                "select-choose c.customerId customerId, c.customerName customerName, c.count count, o.orderId orderId, o.customerId customerId1 from (select [customerId, customerName, count] from (select-group-by [customerId, customerName, count() count] customerId, customerName, count() count from (select [customerId, customerName] from customers)) c #OUTER_JOIN_TYPE join select [orderId, customerId] from orders o on o.customerId = c.customerId post-join-where c.customerId > 400 and c.customerId < 1200 and count > 1 and o.orderId = NaN) c order by customerId",
                "(select customerId, customerName, count() count from customers) c" +
                        " #OUTER_JOIN_TYPE join orders o on c.customerId = o.customerId " +
                        " where o.orderId = NaN and c.customerId > 400 and c.customerId < 1200 and count > 1 order by c.customerId",
                modelOf("customers").col("customerId", ColumnType.INT).col("customerName", ColumnType.STRING),
                modelOf("orders").col("orderId", ColumnType.INT).col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testFilterPostJoin() throws SqlException {
        assertQuery(
                "select-choose a.tag tag, a.seq hi, b.seq lo from (select [tag, seq] from tab a asof join select [seq, tag] from tab b on b.tag = a.tag post-join-where b.seq < a.seq) a",
                "select a.tag, a.seq hi, b.seq lo from tab a asof join tab b on (tag) where b.seq < a.seq",
                modelOf("tab").col("tag", ColumnType.STRING).col("seq", ColumnType.LONG)
        );
    }

    @Test
    public void testFilterPostJoinSubQuery() throws SqlException {
        assertQuery(
                "select-choose tag, hi, lo from (select-choose [a.tag tag, a.seq hi, b.seq lo] a.tag tag, a.seq hi, b.seq lo from (select [tag, seq] from tab a asof join select [seq, tag] from tab b on b.tag = a.tag post-join-where a.seq > b.seq + 1) a)",
                "(select a.tag, a.seq hi, b.seq lo from tab a asof join tab b on (tag)) where hi > lo + 1",
                modelOf("tab").col("tag", ColumnType.STRING).col("seq", ColumnType.LONG)
        );
    }

    @Test
    public void testForOrderByOnAliasedColumnNotOnSelect() throws Exception {
        assertQuery(
                "select-choose y from (select-choose [y, x] y, x from (select [y, x] from tab) order by x)",
                "select y from tab order by tab.x",
                modelOf("tab").col("x", ColumnType.DOUBLE).col("y", ColumnType.INT)
        );
    }

    @Test
    public void testForOrderByOnNonSelectedColumn() throws Exception {
        assertQuery(
                "select-choose column from (select-virtual [2 * y + x column, x] 2 * y + x column, x from (select-choose [x, y] x, y from (select [x, y] from tab)) order by x)",
                "select 2*y+x from tab order by x",
                modelOf("tab")
                        .col("x", ColumnType.DOUBLE)
                        .col("y", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testForOrderByOnSelectedColumnThatHasNoAlias() throws Exception {
        assertQuery(
                "select-choose column, column1 from (select-virtual [2 * y + x column, 3 / x column1, x] 2 * y + x column, 3 / x column1, x from (select-choose [x, y] x, y from (select [x, y] from tab)) order by x)",
                "select 2*y+x, 3/x from tab order by x",
                modelOf("tab")
                        .col("x", ColumnType.DOUBLE)
                        .col("y", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testFunctionWithoutAlias() throws SqlException {
        assertQuery(
                "select-virtual f(x) f, x from (select [x] from x where x > 1)",
                "select f(x), x from x where x > 1",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testGenericPreFilterPlacement() throws Exception {
        assertQuery(
                "select-choose customerName, orderId, productId from (select [customerName, customerId] from customers join (select [orderId, productId, customerId, product] from orders where product = 'X') orders on orders.customerId = customers.customerId where customerName ~ 'WTBHZVPVZZ')",
                "select customerName, orderId, productId " +
                        "from customers join orders on customers.customerId = orders.customerId where customerName ~ 'WTBHZVPVZZ' and product = 'X'",
                modelOf("customers").col("customerId", ColumnType.INT).col("customerName", ColumnType.STRING),
                modelOf("orders").col("customerId", ColumnType.INT).col("product", ColumnType.STRING).col("orderId", ColumnType.INT).col("productId", ColumnType.INT)
        );
    }

    @Test
    public void testGoodNonQuotedAlias() throws SqlException {
        assertColumnNames("select 'a' a", "a");
        assertColumnNames("select 'a' _", "_");
        assertColumnNames("select 'a' a1$_", "a1$_");
        assertColumnNames("select 'a' _a1$", "_a1$");
    }

    @Test
    public void testGroupByAliasExistsInProjection() throws SqlException {
        assertQuery(
                "select-choose" +
                        " symbol," +
                        " side," +
                        " price," +
                        " amount," +
                        " timestamp," +
                        " msec_offs," +
                        " offs," +
                        " tsXYZ" +
                        " from (select-virtual" +
                        " [symbol, side, price, amount, timestamp, usec_offs * 0.001 msec_offs, offs, timestamp + usec_offs tsXYZ]" +
                        " symbol, side, price, amount, timestamp, usec_offs * 0.001 msec_offs, offs, timestamp + usec_offs tsXYZ" +
                        " from (select-choose" +
                        " [orders.symbol symbol, orders.side side, orders.price price, orders.amount amount, orders.timestamp timestamp, offsets.usec_offs usec_offs, offs]" +
                        " orders.symbol symbol, orders.side side, orders.price price, orders.amount amount, orders.timestamp timestamp, offsets.usec_offs usec_offs, offs" +
                        " from (select" +
                        " [symbol, side, price, amount, timestamp]" +
                        " from (select-choose" +
                        " [symbol, side, price, amount, timestamp]" +
                        " symbol, side, price, amount, timestamp" +
                        " from (select" +
                        " [symbol, side, price, amount, timestamp]" +
                        " from trades timestamp (timestamp)" +
                        " where timestamp in '2025-05-21') limit 10) orders" +
                        " cross join select" +
                        " [usec_offs, offs]" +
                        " from (select-virtual" +
                        " [offs * 100000 usec_offs, offs]" +
                        " offs * 100000 usec_offs, offs" +
                        " from (select-virtual" +
                        " [x - 51 offs]" +
                        " x - 51 offs" +
                        " from (select" +
                        " [x] from long_sequence(101)))) offsets) orders) orders" +
                        " order by tsXYZ" +
                        ") points",
                """
                        WITH
                          offsets AS (
                            SELECT offs*100000 AS usec_offs, offs
                            FROM (
                              SELECT (x-51) AS offs
                              FROM long_sequence(101)
                            )
                          ),
                          orders AS (
                            SELECT * \s
                            FROM trades
                            WHERE timestamp IN '2025-05-21'
                            LIMIT 10
                          ),
                          points AS (
                            SELECT orders.*, offsets.usec_offs*0.001 AS msec_offs, offs, timestamp + usec_offs AS tsXYZ
                            FROM orders CROSS JOIN offsets
                            ORDER BY tsXYZ ASC
                          )
                        select * from points;""",
                modelOf("trades")
                        .col("symbol", ColumnType.SYMBOL)
                        .col("side", ColumnType.SYMBOL)
                        .col("price", ColumnType.DOUBLE)
                        .col("amount", ColumnType.DOUBLE)
                        .timestamp("timestamp")
        );
    }

    @Test
    public void testGroupByConstant1() throws SqlException {
        assertQuery(
                "select-virtual 'nts' nts, now() now, min from (select-group-by [min(nts) min] min(nts) min from (select [nts] from tt timestamp (dts) where nts > '2020-01-01T00:00:00.000000Z'))",
                "select 'nts', now(), min(nts) from tt where nts > '2020-01-01T00:00:00.000000Z'",
                modelOf("tt").timestamp("dts").col("nts", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testGroupByConstant2() throws SqlException {
        assertQuery(
                "select-virtual min, 'a' a from (select-group-by [min(nts) min] min(nts) min from (select [nts] from tt timestamp (dts) where nts > '2020-01-01T00:00:00.000000Z'))",
                "select min(nts), 'a' from tt where nts > '2020-01-01T00:00:00.000000Z'",
                modelOf("tt").timestamp("dts").col("nts", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testGroupByConstant3() throws SqlException {
        assertQuery(
                "select-virtual 1 + 1 column, min from (select-group-by [min(nts) min] min(nts) min from (select [nts] from tt timestamp (dts) where nts > '2020-01-01T00:00:00.000000Z'))",
                "select 1+1, min(nts) from tt where nts > '2020-01-01T00:00:00.000000Z'",
                modelOf("tt").timestamp("dts").col("nts", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testGroupByConstant4() throws SqlException {
        assertQuery(
                "select-virtual min, 1 + 2 * 3 column from (select-group-by [min(nts) min] min(nts) min from (select [nts] from tt timestamp (dts) where nts > '2020-01-01T00:00:00.000000Z'))",
                "select min(nts), 1 + 2 * 3 from tt where nts > '2020-01-01T00:00:00.000000Z'",
                modelOf("tt").timestamp("dts").col("nts", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testGroupByConstant5() throws SqlException {
        assertQuery(
                "select-virtual min, 1 + now() * 3 column from (select-group-by [min(nts) min] min(nts) min from (select [nts] from tt timestamp (dts) where nts > '2020-01-01T00:00:00.000000Z'))",
                "select min(nts), 1 + now() * 3 from tt where nts > '2020-01-01T00:00:00.000000Z'",
                modelOf("tt").timestamp("dts").col("nts", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testGroupByConstant6() throws SqlException {
        assertQuery(
                "select-virtual now() + now() column, min from (select-group-by [min(nts) min] min(nts) min from (select [nts] from tt timestamp (dts) where nts > '2020-01-01T00:00:00.000000Z'))",
                "select now() + now(), min(nts) from tt where nts > '2020-01-01T00:00:00.000000Z'",
                modelOf("tt").timestamp("dts").col("nts", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testGroupByConstantFunctionMatchingColumnName() throws SqlException {
        assertQuery(
                "select-virtual now() now, min from (select-group-by [min(nts) min] min(nts) min from (select [nts] from tt timestamp (dts) where nts > '2020-01-01T00:00:00.000000Z'))",
                "select now(), min(nts) from tt where nts > '2020-01-01T00:00:00.000000Z'",
                modelOf("tt").timestamp("dts").col("nts", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testGroupByConstantMatchingColumnName() throws SqlException {
        assertQuery(
                "select-virtual 'nts' nts, min from (select-group-by [min(nts) min] min(nts) min from (select [nts] from tt timestamp (dts) where nts > '2020-01-01T00:00:00.000000Z'))",
                "select 'nts', min(nts) from tt where nts > '2020-01-01T00:00:00.000000Z'",
                modelOf("tt").timestamp("dts").col("nts", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testGroupByExpressionDoeNotExistInProjection() throws SqlException {
        assertQuery(
                "select-choose" +
                        " symbol," +
                        " side," +
                        " price," +
                        " amount," +
                        " timestamp," +
                        " msec_offs," +
                        " offs," +
                        " tsXYZ" +
                        " from (select-choose" +
                        " [symbol, side, price, amount, timestamp, msec_offs, offs, tsXYZ]" +
                        " symbol, side, price, amount, timestamp, msec_offs, offs, tsXYZ" +
                        " from (select-virtual" +
                        " [symbol, side, price, amount, timestamp, usec_offs * 0.001 msec_offs, offs, timestamp + usec_offs tsXYZ, timestamp + offs column]" +
                        " symbol, side, price, amount, timestamp, usec_offs * 0.001 msec_offs, offs, timestamp + usec_offs tsXYZ, timestamp + offs column" +
                        " from (select-choose" +
                        " [orders.symbol symbol, orders.side side, orders.price price, orders.amount amount, orders.timestamp timestamp, offsets.usec_offs usec_offs, offs]" +
                        " orders.symbol symbol, orders.side side, orders.price price, orders.amount amount, orders.timestamp timestamp, offsets.usec_offs usec_offs, offs" +
                        " from (select" +
                        " [symbol, side, price, amount, timestamp]" +
                        " from (select-choose" +
                        " [symbol, side, price, amount, timestamp]" +
                        " symbol, side, price, amount, timestamp" +
                        " from (select" +
                        " [symbol, side, price, amount, timestamp]" +
                        " from trades timestamp (timestamp)" +
                        " where timestamp in '2025-05-21') limit 10) orders" +
                        " cross join select" +
                        " [usec_offs, offs]" +
                        " from (select-virtual" +
                        " [offs * 100000 usec_offs, offs]" +
                        " offs * 100000 usec_offs, offs" +
                        " from (select-virtual" +
                        " [x - 51 offs]" +
                        " x - 51 offs" +
                        " from (select [x]" +
                        " from long_sequence(101)))) offsets) orders)" +
                        " orders order by column)" +
                        ") points",
                """
                        WITH
                          offsets AS (
                            SELECT offs*100000 AS usec_offs, offs
                            FROM (
                              SELECT (x-51) AS offs
                              FROM long_sequence(101)
                            )
                          ),
                          orders AS (
                            SELECT * \s
                            FROM trades
                            WHERE timestamp IN '2025-05-21'
                            LIMIT 10
                          ),
                          points AS (
                            SELECT orders.*, offsets.usec_offs*0.001 AS msec_offs, offs, timestamp + usec_offs AS tsXYZ
                            FROM orders CROSS JOIN offsets
                            ORDER BY timestamp + offs ASC
                          )
                        select * from points;""",
                modelOf("trades")
                        .col("symbol", ColumnType.SYMBOL)
                        .col("side", ColumnType.SYMBOL)
                        .col("price", ColumnType.DOUBLE)
                        .col("amount", ColumnType.DOUBLE)
                        .timestamp("timestamp")
        );
    }

    @Test
    public void testGroupByExpressionExistsInProjection() throws SqlException {
        assertQuery(
                "select-choose" +
                        " symbol," +
                        " side," +
                        " price," +
                        " amount," +
                        " timestamp," +
                        " msec_offs," +
                        " offs," +
                        " tsXYZ" +
                        " from (select-virtual" +
                        " [symbol, side, price, amount, timestamp, usec_offs * 0.001 msec_offs, offs, timestamp + usec_offs tsXYZ]" +
                        " symbol, side, price, amount, timestamp, usec_offs * 0.001 msec_offs, offs, timestamp + usec_offs tsXYZ" +
                        " from (select-choose" +
                        " [orders.symbol symbol, orders.side side, orders.price price, orders.amount amount, orders.timestamp timestamp, offsets.usec_offs usec_offs, offs]" +
                        " orders.symbol symbol, orders.side side, orders.price price, orders.amount amount, orders.timestamp timestamp, offsets.usec_offs usec_offs, offs" +
                        " from (select" +
                        " [symbol, side, price, amount, timestamp]" +
                        " from (select-choose" +
                        " [symbol, side, price, amount, timestamp]" +
                        " symbol, side, price, amount, timestamp" +
                        " from (select" +
                        " [symbol, side, price, amount, timestamp]" +
                        " from trades timestamp (timestamp)" +
                        " where timestamp in '2025-05-21') limit 10) orders" +
                        " cross join select" +
                        " [usec_offs, offs]" +
                        " from (select-virtual" +
                        " [offs * 100000 usec_offs, offs]" +
                        " offs * 100000 usec_offs, offs" +
                        " from (select-virtual" +
                        " [x - 51 offs]" +
                        " x - 51 offs" +
                        " from (select" +
                        " [x] from long_sequence(101)))) offsets) orders) orders" +
                        " order by tsXYZ" +
                        ") points",
                """
                        WITH
                          offsets AS (
                            SELECT offs*100000 AS usec_offs, offs
                            FROM (
                              SELECT (x-51) AS offs
                              FROM long_sequence(101)
                            )
                          ),
                          orders AS (
                            SELECT * \s
                            FROM trades
                            WHERE timestamp IN '2025-05-21'
                            LIMIT 10
                          ),
                          points AS (
                            SELECT orders.*, offsets.usec_offs*0.001 AS msec_offs, offs, timestamp + usec_offs AS tsXYZ
                            FROM orders CROSS JOIN offsets
                            ORDER BY timestamp + usec_offs ASC
                          )
                        select * from points;""",
                modelOf("trades")
                        .col("symbol", ColumnType.SYMBOL)
                        .col("side", ColumnType.SYMBOL)
                        .col("price", ColumnType.DOUBLE)
                        .col("amount", ColumnType.DOUBLE)
                        .timestamp("timestamp")
        );
    }

    @Test
    public void testGroupByNotConstant1() throws SqlException {
        assertQuery(
                "select-group-by min(nts) min, 1 + day(nts) * 3 column from (select [nts] from tt timestamp (dts) where nts > '2020-01-01T00:00:00.000000Z')",
                "select min(nts), 1 + day(nts) * 3 from tt where nts > '2020-01-01T00:00:00.000000Z'",
                modelOf("tt").timestamp("dts").col("nts", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testGroupBySansSelect() throws Exception {
        assertQuery(
                "select-choose ts, x from (select-virtual [ts, x] ts, x from (select-group-by [ts, x] x, ts from (select [ts, x] from t1)))",
                "(t1 group by x)",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );
    }

    @Test
    public void testGroupByTimeInSubQuery() throws SqlException {
        assertQuery(
                "select-group-by min(s) min, max(s) max, avg(s) avg from (select-group-by [sum(value) s, ts] ts, sum(value) s from (select [value, ts] from erdem_x timestamp (ts)))",
                "select min(s), max(s), avg(s) from (select ts, sum(value) s from erdem_x)",
                modelOf("erdem_x").timestamp("ts").col("value", ColumnType.LONG)
        );
    }

    @Test
    public void testGroupByWithLimit() throws SqlException {
        assertQuery(
                "select-group-by fromAddress, toAddress, count() count from (select [fromAddress, toAddress] from transactions.csv) limit 10000",
                "select fromAddress, toAddress, count() from 'transactions.csv' limit 10000",
                modelOf("transactions.csv")
                        .col("fromAddress", ColumnType.STRING)
                        .col("toAddress", ColumnType.STRING)
        );
    }

    @Test
    public void testGroupByWithSubQueryLimit() throws SqlException {
        assertQuery(
                "select-group-by fromAddress, toAddress, count() count from (select-choose [fromAddress, toAddress] fromAddress, toAddress from (select [fromAddress, toAddress] from transactions.csv) limit 10000)",
                "select fromAddress, toAddress, count() from ('transactions.csv' limit 10000)",
                modelOf("transactions.csv")
                        .col("fromAddress", ColumnType.STRING)
                        .col("toAddress", ColumnType.STRING)
        );
    }

    @Test
    public void testHints() throws Exception {
        // simple smoke test
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[NEW_HINT(a b), NO_INDEX(a), NO_PARAM_HINT]) hints[NEW_HINT(a b), NO_INDEX(a), NO_PARAM_HINT]",
                "select /*+ NO_INDEX(a) NEW_HINT(a b) NO_PARAM_HINT*/ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // empty hints
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1)",
                "select /*+ */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // hint nested inside outer comment is ignored
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1)",
                "select /* /*+ NO_INDEX(a) */ */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // hint nested in a line comment is ignored
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1)",
                "select -- /*+ NO_INDEX(a) */ \n a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // hints nested inside another hint are ignored
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[NO_INDEX(a)]) hints[NO_INDEX(a)]",
                "select /*+ NO_INDEX(a) /*+ IGNORED */ */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // comment nested inside hint is ignored
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[NO_INDEX(a), AFTER]) hints[NO_INDEX(a), AFTER]",
                "select /*+ NO_INDEX(a) /* THIS IS JUST A REGULAR COMMENT */ AFTER */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // line comment inside hints are honoured
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[NO_INDEX(a)]) hints[NO_INDEX(a)]",
                "select /*+ NO_INDEX(a) -- IGNORED \n */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // bad hint syntax - missing closing bracket
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[NO_INDEX(a)]) hints[NO_INDEX(a)]",
                "select /*+ NO_INDEX(a) SKIPPED(  */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // bad hint syntax - missing opening brackets
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[NO_INDEX(a)]) hints[NO_INDEX(a)]",
                "select /*+ NO_INDEX(a) SKIPPED)  */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // bad hint syntax - missing hint key
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[NO_INDEX(a)]) hints[NO_INDEX(a)]",
                "select /*+ NO_INDEX(a) (param)  */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // nested params
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[NO_INDEX(a)]) hints[NO_INDEX(a)]",
                "select /*+ NO_INDEX(a) SKIPPED(a (b))  */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // empty params
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[NO_INDEX]) hints[NO_INDEX]",
                "select /*+ NO_INDEX()  */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // consecutive parameter-free hints
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[NO_INDEX, MAKE_IT_FAST]) hints[NO_INDEX, MAKE_IT_FAST]",
                "select /*+ NO_INDEX MAKE_IT_FAST  */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // quoted hint name is NOT unquoted!
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[\"NO_INDEX\"]) hints[\"NO_INDEX\"]",
                "select /*+ \"NO_INDEX\"  */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // quoted param - params are unquoted!
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[NO_INDEX(a)]) hints[NO_INDEX(a)]",
                "select /*+ NO_INDEX(\"a\")  */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // dangling quotes in parameter less hint name - we still parse the hint which is right prior to the dangling quote
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[NOT_SKIPPED, NO_INDEX(a)]) hints[NOT_SKIPPED, NO_INDEX(a)]",
                "select /*+ NO_INDEX(a) NOT_SKIPPED\" */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // dangling quote in parameter 1 - right after the opening parenthesis
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[NO_INDEX(a)]) hints[NO_INDEX(a)]",
                "select /*+ NO_INDEX(a) SKIPPED(\"foo) */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // dangling quote in parameter
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from xyz where a = 1 hints[NO_INDEX(a)]) hints[NO_INDEX(a)]",
                "select /*+ NO_INDEX(a) SKIPPED(foo\") */ a,b,c from xyz where a = 1",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // model with joins
        assertQuery(
                "select-choose t.timestamp timestamp, t.tag tag, q.timestamp timestamp1 from (select [timestamp, tag] from trades t timestamp (timestamp) asof join select [timestamp] from quotes q timestamp (timestamp) hints[HINT] where tag = null hints[HINT]) t hints[HINT]",
                "select /*+ HINT*/ * from trades t ASOF JOIN quotes q WHERE tag = null",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL),
                modelOf("quotes").timestamp()
        );

        // model with sample by - simple
        assertQuery(
                "select-group-by timestamp_floor_utc('1d', timestamp, null, '00:00', null) timestamp, count() count from (select [timestamp] from trades timestamp (timestamp) stride 1d hints[HINT]) order by timestamp hints[HINT]",
                "select /*+ HINT*/ timestamp, count(*) from trades sample by 1d",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL)
        );

        // model with sample by - with projection
        // todo: hints currently do not appear in the outer SELECT-CHOOSE, consider adding them?
        assertQuery(
                "select-choose tag, count from (select-group-by [tag, count() count, timestamp_floor_utc('1d', timestamp, null, '00:00', null) timestamp] tag, count() count, timestamp_floor_utc('1d', timestamp, null, '00:00', null) timestamp from (select [tag, timestamp] from trades timestamp (timestamp) stride 1d hints[HINT]) order by timestamp hints[HINT])",
                "select /*+ HINT*/ tag, count(*) from trades sample by 1d",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL)
        );

        // model with union
        assertQuery(
                "select-choose [a, b, c] a, b, c from (select [a, b, c] from xyz where a = 1 hints[HINT_A]) union select-choose [a, b, c] a, b, c from (select [a, b, c] from xyz where a = 2 hints[HINT_A, HINT_B]) hints[HINT_A, HINT_B] hints[HINT_A]",
                "select /*+ HINT_A*/ a,b,c from xyz where a = 1 union select /*+ HINT_B*/ a,b,c from xyz where a = 2",
                modelOf("xyz")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
        );

        // ending with unclosed hint - it reports missing columns instead of missing closing comment
        // this behaviour is consistent with a regular block comments unclosed, except for position
        assertSyntaxError(
                "select /*+ HINT_A",
                17,
                "[distinct] column expected"
        );
        // for a comparison: here the same error with regular (non-hint) comments
        assertSyntaxError(
                "select /* HINT_A",
                7,
                "[distinct] column expected"
        );
    }

    @Test
    public void testHorizonJoinListBadSeparator() throws Exception {
        assertSyntaxError(
                "SELECT avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) LIST (0s 1s) AS h",
                90,
                "',' or ')' expected",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("prices").col("sym", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinListEmpty() throws Exception {
        assertSyntaxError(
                "SELECT avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) LIST () AS h",
                87,
                "at least one offset expression expected",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("prices").col("sym", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinListIntervalLiterals() throws SqlException {
        assertQuery(
                "select-horizon-join avg(p.price) avg from (select [sym] from trades t timestamp (timestamp) horizon join select [price, sym] from prices p timestamp (timestamp) on p.sym = t.sym cross join  h list (0s, 1s, 2s) as h) t",
                "SELECT avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) LIST (0s, 1s, 2s) AS h",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("prices").col("sym", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinListNegativeValues() throws SqlException {
        assertQuery(
                "select-horizon-join avg(p.price) avg from (select [sym] from trades t timestamp (timestamp) horizon join select [price, sym] from prices p timestamp (timestamp) on p.sym = t.sym cross join  h list (-2s, -1s, 0s) as h) t",
                "SELECT avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) LIST (-2s, -1s, 0s) AS h",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("prices").col("sym", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinListUnitlessZero() throws SqlException {
        assertQuery(
                "select-horizon-join avg(p.price) avg from (select [sym] from trades t timestamp (timestamp) horizon join select [price, sym] from prices p timestamp (timestamp) on p.sym = t.sym cross join  h list (0, 1s) as h) t",
                "SELECT avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) LIST (0, 1s) AS h",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("prices").col("sym", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinListVariousUnits() throws SqlException {
        assertQuery(
                "select-horizon-join avg(p.price) avg from (select [sym] from trades t timestamp (timestamp) horizon join select [price, sym] from prices p timestamp (timestamp) on p.sym = t.sym cross join  h list (100T, 1s, 1m, 1h, 1d) as h) t",
                "SELECT avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) LIST (100T, 1s, 1m, 1h, 1d) AS h",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("prices").col("sym", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinListWithNanoAndMicroUnits() throws SqlException {
        assertQuery(
                "select-horizon-join avg(p.price) avg from (select [sym] from trades t timestamp (timestamp) horizon join select [price, sym] from prices p timestamp (timestamp) on p.sym = t.sym cross join  h list (0n, 500n, 1U, 100U) as h) t",
                "SELECT avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) LIST (0n, 500n, 1U, 100U) AS h",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("prices").col("sym", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinMissingRangeOrList() throws Exception {
        assertSyntaxError(
                "SELECT avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) AS h",
                81,
                "unexpected token [AS]",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("prices").col("sym", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinMultiNoRangeOrListOnAny() throws Exception {
        assertSyntaxError(
                "SELECT avg(b.bid) FROM trades AS t HORIZON JOIN bids AS b ON (t.sym = b.sym) HORIZON JOIN asks AS a ON (t.sym = a.sym)",
                35,
                "HORIZON JOIN requires offset configuration (RANGE or LIST)",
                modelOf("trades").col("sym", ColumnType.SYMBOL).timestamp(),
                modelOf("bids").col("sym", ColumnType.SYMBOL).col("bid", ColumnType.DOUBLE).timestamp(),
                modelOf("asks").col("sym", ColumnType.SYMBOL).col("ask", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinMultiNonHorizonAfterHorizon() throws Exception {
        assertSyntaxError(
                "SELECT avg(p.price) FROM trades AS t HORIZON JOIN bids AS b ON (t.sym = b.sym) ASOF JOIN prices AS p ON (t.sym = p.sym) LIST (0s) AS h",
                79,
                "only horizon joins can follow a horizon join",
                modelOf("trades").col("sym", ColumnType.SYMBOL).timestamp(),
                modelOf("bids").col("sym", ColumnType.SYMBOL).col("bid", ColumnType.DOUBLE).timestamp(),
                modelOf("prices").col("sym", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinMultiThreeSlavesList() throws SqlException {
        assertQuery(
                "select-horizon-join avg(b.bid) avg_bid, avg(a.ask) avg_ask, avg(m.mid) avg_mid from (select [sym] from trades t timestamp (timestamp) horizon join select [bid, sym] from bids b timestamp (timestamp) on b.sym = t.sym horizon join select [ask, sym] from asks a timestamp (timestamp) on a.sym = t.sym horizon join select [mid, sym] from mids m timestamp (timestamp) on m.sym = t.sym cross join  h list (0s) as h) t",
                "SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask, avg(m.mid) AS avg_mid FROM trades AS t HORIZON JOIN bids AS b ON (t.sym = b.sym) HORIZON JOIN asks AS a ON (t.sym = a.sym) HORIZON JOIN mids AS m ON (t.sym = m.sym) LIST (0s) AS h",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("bids").col("sym", ColumnType.SYMBOL).col("bid", ColumnType.DOUBLE).timestamp(),
                modelOf("asks").col("sym", ColumnType.SYMBOL).col("ask", ColumnType.DOUBLE).timestamp(),
                modelOf("mids").col("sym", ColumnType.SYMBOL).col("mid", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinMultiTwoSlavesList() throws SqlException {
        assertQuery(
                "select-horizon-join avg(b.bid) avg_bid, avg(a.ask) avg_ask from (select [sym] from trades t timestamp (timestamp) horizon join select [bid, sym] from bids b timestamp (timestamp) on b.sym = t.sym horizon join select [ask, sym] from asks a timestamp (timestamp) on a.sym = t.sym cross join  h list (-1s, 0s, 1s) as h) t",
                "SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask FROM trades AS t HORIZON JOIN bids AS b ON (t.sym = b.sym) HORIZON JOIN asks AS a ON (t.sym = a.sym) LIST (-1s, 0s, 1s) AS h",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("bids").col("sym", ColumnType.SYMBOL).col("bid", ColumnType.DOUBLE).timestamp(),
                modelOf("asks").col("sym", ColumnType.SYMBOL).col("ask", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinMultiTwoSlavesListNotKeyed() throws SqlException {
        assertQuery(
                "select-horizon-join avg(b.bid) avg_bid, avg(a.ask) avg_ask from (trades t timestamp (timestamp) horizon join select [bid] from bids b timestamp (timestamp) horizon join select [ask] from asks a timestamp (timestamp) cross join  h list (0s) as h) t",
                "SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask FROM trades AS t HORIZON JOIN bids AS b HORIZON JOIN asks AS a LIST (0s) AS h",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("bids").col("bid", ColumnType.DOUBLE).timestamp(),
                modelOf("asks").col("ask", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinMultiTwoSlavesRange() throws SqlException {
        assertQuery(
                "select-horizon-join avg(b.bid) avg_bid, avg(a.ask) avg_ask from (select [sym] from trades t timestamp (timestamp) horizon join select [bid, sym] from bids b timestamp (timestamp) on b.sym = t.sym horizon join select [ask, sym] from asks a timestamp (timestamp) on a.sym = t.sym cross join  h range from -1s to 1s step 1s as h) t",
                "SELECT avg(b.bid) AS avg_bid, avg(a.ask) AS avg_ask FROM trades AS t HORIZON JOIN bids AS b ON (t.sym = b.sym) HORIZON JOIN asks AS a ON (t.sym = a.sym) RANGE FROM -1s TO 1s STEP 1s AS h",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("bids").col("sym", ColumnType.SYMBOL).col("bid", ColumnType.DOUBLE).timestamp(),
                modelOf("asks").col("sym", ColumnType.SYMBOL).col("ask", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinRangeBasic() throws SqlException {
        assertQuery(
                "select-horizon-join avg(p.price) avg from (select [sym] from trades t timestamp (timestamp) horizon join select [price, sym] from prices p timestamp (timestamp) on p.sym = t.sym cross join  h range from 0s to 2s step 1s as h) t",
                "SELECT avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) RANGE FROM 0s TO 2s STEP 1s AS h",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("prices").col("sym", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinRangeNegativeFrom() throws SqlException {
        assertQuery(
                "select-horizon-join avg(p.price) avg from (select [sym] from trades t timestamp (timestamp) horizon join select [price, sym] from prices p timestamp (timestamp) on p.sym = t.sym cross join  h range from -1s to 1s step 1s as h) t",
                "SELECT avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) RANGE FROM -1s TO 1s STEP 1s AS h",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("prices").col("sym", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinRangeUnitlessZero() throws SqlException {
        assertQuery(
                "select-horizon-join avg(p.price) avg from (select [sym] from trades t timestamp (timestamp) horizon join select [price, sym] from prices p timestamp (timestamp) on p.sym = t.sym cross join  h range from 0 to 2s step 1s as h) t",
                "SELECT avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) RANGE FROM 0 TO 2s STEP 1s AS h",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("prices").col("sym", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testHorizonJoinRangeVariousUnits() throws SqlException {
        assertQuery(
                "select-horizon-join avg(p.price) avg from (select [sym] from trades t timestamp (timestamp) horizon join select [price, sym] from prices p timestamp (timestamp) on p.sym = t.sym cross join  h range from 0s to 3d step 1h as h) t",
                "SELECT avg(p.price) FROM trades AS t HORIZON JOIN prices AS p ON (t.sym = p.sym) RANGE FROM 0s TO 3d STEP 1h AS h",
                modelOf("trades").col("sym", ColumnType.SYMBOL).col("qty", ColumnType.DOUBLE).timestamp(),
                modelOf("prices").col("sym", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testInnerJoin() throws Exception {
        assertQuery(
                "select-choose a.x x from (select [x] from a a join select [x] from b on b.x = a.x) a",
                "select a.x from a a inner join b on b.x = a.x",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testInnerJoin2() throws Exception {
        assertQuery(
                "select-choose customers.customerId customerId, customers.customerName customerName, orders.customerId customerId1 from (select [customerId, customerName] from customers join select [customerId] from orders on orders.customerId = customers.customerId where customerName ~ 'WTBHZVPVZZ')",
                "customers join orders on customers.customerId = orders.customerId where customerName ~ 'WTBHZVPVZZ'",
                modelOf("customers").col("customerId", ColumnType.INT).col("customerName", ColumnType.STRING),
                modelOf("orders").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testInnerJoinColumnAliasNull() throws SqlException {
        assertQuery(
                "select-choose customerId, kk, count from (select-group-by [customerId, kk, count() count] customerId, kk, count() count from (select-choose [c.customerId customerId, o.customerId kk] c.customerId customerId, o.customerId kk from (select [customerId] from customers c join (select [customerId] from orders o where customerId = null) o on o.customerId = c.customerId) c) c) limit 10",
                "(select c.customerId, o.customerId kk, count() " +
                        "from customers c" +
                        " join orders o on c.customerId = o.customerId) " +
                        " where kk = null limit 10",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testInnerJoinEqualsConstant() throws Exception {
        assertQuery(
                "select-choose customers.customerId customerId, orders.customerId customerId1, orders.productName productName from (select [customerId] from customers join (select [customerId, productName] from orders where productName = 'WTBHZVPVZZ') orders on orders.customerId = customers.customerId)",
                "customers join orders on customers.customerId = orders.customerId where productName = 'WTBHZVPVZZ'",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT).col("productName", ColumnType.STRING)
        );
    }

    @Test
    public void testInnerJoinEqualsConstantLhs() throws Exception {
        assertQuery(
                "select-choose customers.customerId customerId, orders.customerId customerId1, orders.productName productName from (select [customerId] from customers join (select [customerId, productName] from orders where 'WTBHZVPVZZ' = productName) orders on orders.customerId = customers.customerId)",
                "customers join orders on customers.customerId = orders.customerId where 'WTBHZVPVZZ' = productName",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT).col("productName", ColumnType.STRING)
        );
    }

    @Test
    public void testInnerJoinPostFilter() throws SqlException {
        assertQuery(
                "select-virtual c, a, b, d, d - b column from (select-choose [z.c c, x.a a, b, d] z.c c, x.a a, b, d from (select [a, c] from x join (select [b, m] from y where b < 20) y on y.m = x.c join select [c, d] from z on z.c = x.c))",
                "select z.c, x.a, b, d, d-b from x join y on y.m = x.c join z on (c) where y.b < 20",
                modelOf("x")
                        .col("c", ColumnType.INT)
                        .col("a", ColumnType.INT),
                modelOf("y")
                        .col("m", ColumnType.INT)
                        .col("b", ColumnType.INT),
                modelOf("z")
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.INT)
        );
    }

    @Test
    public void testInnerJoinSubQuery() throws Exception {
        assertQuery(
                "select-choose customerName, productName, orderId from (select [customerName, productName, orderId, productId] from (select-choose [customerName, productName, orderId, productId] customerName, orderId, productId, productName from (select [customerName, customerId] from customers join (select [productName, orderId, productId, customerId] from orders where productName ~ 'WTBHZVPVZZ') orders on orders.customerId = customers.customerId)) x join select [productId] from products p on p.productId = x.productId) x",
                "select customerName, productName, orderId from (" +
                        "select \"customerName\", orderId, productId, productName " +
                        "from \"customers\" join orders on \"customers\".\"customerId\" = orders.customerId where productName ~ 'WTBHZVPVZZ'" +
                        ") x" +
                        " join products p on p.productId = x.productId",
                modelOf("customers").col("customerId", ColumnType.INT).col("customerName", ColumnType.STRING),
                modelOf("orders").col("customerId", ColumnType.INT).col("productName", ColumnType.STRING).col("productId", ColumnType.INT).col("orderId", ColumnType.INT),
                modelOf("products").col("productId", ColumnType.INT)
        );

        assertQuery(
                "select-choose customerName, productName, orderId from (select [customerName, customerId] from customers join (select [productName, orderId, customerId, productId] from orders o where productName ~ 'WTBHZVPVZZ') o on o.customerId = customers.customerId join select [productId] from products p on p.productId = o.productId)",
                "select customerName, productName, orderId " +
                        " from customers join orders o on customers.customerId = o.customerId " +
                        " join products p on p.productId = o.productId" +
                        " where productName ~ 'WTBHZVPVZZ'",
                modelOf("customers").col("customerId", ColumnType.INT).col("customerName", ColumnType.STRING),
                modelOf("orders").col("customerId", ColumnType.INT).col("productName", ColumnType.STRING).col("productId", ColumnType.INT).col("orderId", ColumnType.INT),
                modelOf("products").col("productId", ColumnType.INT)
        );
    }

    @Test
    public void testInsertAsSelect() throws SqlException {
        assertModel(
                "insert into x select-choose c, d from (select [c, d] from y)",
                "insert atomic into x select * from y",
                ExecutionModel.INSERT,
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING),
                modelOf("y")
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertAsSelectAtomicMissingIntoKeyword() throws Exception {
        assertSyntaxError(
                "insert atomic tab",
                14,
                "'into' expected",
                modelOf("table").col("ts", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testInsertAsSelectBadBatchSize() throws Exception {
        assertSyntaxError(
                "insert batch 2a lag 100000 into x select * from y",
                13, "bad long integer",
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING),
                modelOf("y")
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertAsSelectBatchSize() throws SqlException {
        assertModel(
                "insert batch 15000 into x select-choose c, d from (select [c, d] from y)",
                "insert batch 15000 into x select * from y",
                ExecutionModel.INSERT,
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING),
                modelOf("y")
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertAsSelectBatchSizeAndLag() throws SqlException {
        assertModel(
                "insert batch 10000 lag 100000 into x select-choose c, d from (select [c, d] from y)",
                "insert batch 10000 o3MaxLag 100ms into x select * from y",
                ExecutionModel.INSERT,
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING),
                modelOf("y")
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertAsSelectColumnCountMismatch() throws Exception {
        assertSyntaxError(
                "insert into x (b) select * from y",
                12, "column count mismatch",
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING),
                modelOf("y")
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertAsSelectColumnList() throws SqlException {
        assertModel(
                "insert into x (a, b) select-choose c, d from (select [c, d] from y)",
                "insert atomic into x (a,b) select * from y",
                ExecutionModel.INSERT,
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING),
                modelOf("y")
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertAsSelectDuplicateColumns() throws Exception {
        assertSyntaxError(
                "insert into x (b,b) select * from y",
                17, "Duplicate column [name=b]",
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING),
                modelOf("y")
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertAsSelectNegativeBatchSize() throws Exception {
        assertSyntaxError(
                "insert batch -25 lag 100000 into x select * from y",
                14, "must be positive",
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING),
                modelOf("y")
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertAsSelectNegativeLag() throws Exception {
        assertSyntaxError(
                "insert batch 2 o3MaxLag -4s into x select * from y",
                25, "invalid interval qualifier -",
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING),
                modelOf("y")
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertColumnValueMismatch() throws Exception {
        assertSyntaxError(
                "insert into x (a,b) values (?)",
                29,
                "value count does not match column count",
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertColumnsAndValues() throws SqlException {
        assertModel(
                "insert into x (a, b) values (3, ?)",
                "insert into x (a,b) values (3, ?)",
                ExecutionModel.INSERT,
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertColumnsAndValuesQuoted() throws SqlException {
        assertModel(
                "insert into x (a, b) values (3, ?)",
                "insert into \"x\" (\"a\",\"b\") values (3, ?)",
                ExecutionModel.INSERT,
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertDanglingValue() throws Exception {
        assertSyntaxError(
                "insert into x(a,b) values(1,)",
                28,
                "Expression expected"
        );
    }

    @Test
    public void testInsertIntoMissing() throws Exception {
        assertSyntaxError(
                "insert onto",
                7,
                "'into'"
        );
    }

    @Test
    public void testInsertMisSpeltValues() throws Exception {
        assertSyntaxError(
                "insert into x(a,b) valuos(1,9)",
                19,
                "'select' or 'values' expected"
        );
    }

    @Test
    public void testInsertMissingClosingBracket() throws Exception {
        assertSyntaxError(
                "insert into x values (?,?",
                25,
                "',' expected",
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertMissingClosingQuote() throws Exception {
        assertSyntaxError(
                "insert into x values ('abc)",
                22,
                "unclosed quoted string?",
                modelOf("x")
                        .col("a", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertMissingColumn() throws Exception {
        assertSyntaxError(
                "insert into x(a,)",
                16,
                "missing column name"
        );
    }

    @Test
    public void testInsertMissingValue() throws Exception {
        assertSyntaxError(
                "insert into x values ()",
                22,
                "Expression expected",
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertMissingValueAfterComma() throws Exception {
        assertSyntaxError(
                "insert into x values (?,",
                24,
                "Expression expected",
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertMissingValues() throws Exception {
        assertSyntaxError(
                "insert into x values",
                20,
                "'(' expected",
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testInsertValues() throws SqlException {
        assertModel(
                "insert into x values (3, 'abc', ?)",
                "insert into x values (3, 'abc', ?)",
                ExecutionModel.INSERT,
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.STRING)
                        .col("c", ColumnType.STRING)
        );
    }

    @Test
    public void testInvalidAlias() throws Exception {
        assertSyntaxError(
                "orders join customers on orders.customerId = c.customerId", 45, "alias",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT).col("productName", ColumnType.STRING).col("productId", ColumnType.INT)
        );
    }

    @Test
    public void testInvalidColumn() throws Exception {
        assertSyntaxError(
                "orders join customers on customerIdx = customerId", 25, "Invalid column",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT).col("productName", ColumnType.STRING).col("productId", ColumnType.INT)
        );
    }

    @Test
    public void testInvalidColumnInExpression() throws Exception {
        assertSyntaxError(
                "select a + b x from tab",
                11,
                "Invalid column",
                modelOf("tab").col("a", ColumnType.INT)
        );
    }

    @Test
    public void testInvalidGeohash() throws Exception {
        assertSyntaxError(
                "SELECT CAST(#d as geohash([))",
                26,
                "invalid GEOHASH size"
        );
    }

    @Test
    public void testInvalidGroupBy1() throws Exception {
        assertSyntaxError("select x, y from tab sample by x,", 32, "one letter sample by period unit expected");
    }

    @Test
    public void testInvalidGroupBy2() throws Exception {
        assertSyntaxError("select x, y from (tab sample by x,)", 33, "one letter sample by period unit expected");
    }

    @Test
    public void testInvalidGroupBy3() throws Exception {
        assertSyntaxError("select x, y from tab sample by x, order by y", 32, "one letter sample by period unit expected");
    }

    @Test
    public void testInvalidInnerJoin1() throws Exception {
        assertSyntaxError("select x from a a inner join b z", 31, "'on'");
    }

    @Test
    public void testInvalidInnerJoin2() throws Exception {
        assertSyntaxError("select x from a a inner join b z on", 33, "Expression");
    }

    @Test
    public void testInvalidIsNotNull() throws Exception {
        assertSyntaxError(
                "a where x is not 12",
                10,
                "IS NOT must be followed by NULL",
                modelOf("a").col("x", ColumnType.INT)
        );
        assertSyntaxError(
                "a where a.x is not 12",
                12,
                "IS NOT must be followed by NULL",
                modelOf("a").col("x", ColumnType.INT)
        );
        assertSyntaxError(
                "a where x is not",
                10,
                "IS NOT must be followed by NULL",
                modelOf("a").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testInvalidIsNull() throws Exception {
        assertSyntaxError(
                "a where x is 12",
                10,
                "IS must be followed by NULL",
                modelOf("a").col("x", ColumnType.INT)
        );
        assertSyntaxError(
                "a where a.x is 12",
                12,
                "IS must be followed by NULL",
                modelOf("a").col("x", ColumnType.INT)
        );
        assertSyntaxError(
                "a where x is",
                10,
                "IS must be followed by [NOT] NULL",
                modelOf("a").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testInvalidOrderBy1() throws Exception {
        assertSyntaxError("select x, y from tab order by x,", 32, "literal expected");
    }

    @Test
    public void testInvalidOrderBy2() throws Exception {
        assertSyntaxError("select x, y from (tab order by x,)", 33, "literal or expression expected");
    }

    @Test
    public void testInvalidOuterJoin1() throws Exception {
        assertSyntaxError("select x from a a left join b z", 30, "'on'");
        assertSyntaxError("select x from a a right join b z", 31, "'on'");
        assertSyntaxError("select x from a a full join b z", 30, "'on'");
    }

    @Test
    public void testInvalidOuterJoin2() throws Exception {
        assertSyntaxError("select x from a a left join b z on", 32, "Expression");
        assertSyntaxError("select x from a a right join b z on", 33, "Expression");
        assertSyntaxError("select x from a a full join b z on", 32, "Expression");
    }

    @Test
    public void testInvalidSelectColumn() throws Exception {
        assertSyntaxError(
                "select c.customerId, orderIdx, o.productId from " +
                        "customers c " +
                        "join (" +
                        "orders where customerId in (`customers where customerName ~ 'PJFSREKEUNMKWOF'`) latest on ts partition by customerId" +
                        ") o on c.customerId = o.customerId", 21, "Invalid column",
                modelOf("customers").col("customerName", ColumnType.STRING).col("customerId", ColumnType.INT),
                modelOf("orders").timestamp("ts").col("orderId", ColumnType.INT).col("customerId", ColumnType.INT)
        );

        assertSyntaxError(
                "select c.customerId, orderId, o.productId2 from " +
                        "customers c " +
                        "join (" +
                        "orders where customerId in (`customers where customerName ~ 'PJFSREKEUNMKWOF'`) latest on ts partition by customerId" +
                        ") o on c.customerId = o.customerId", 30, "Invalid column",
                modelOf("customers").col("customerName", ColumnType.STRING).col("customerId", ColumnType.INT),
                modelOf("orders").timestamp("ts").col("orderId", ColumnType.INT).col("customerId", ColumnType.INT)
        );

        assertSyntaxError(
                "select c.customerId, orderId, o2.productId from " +
                        "customers c " +
                        "join (" +
                        "orders where customerId in (`customers where customerName ~ 'PJFSREKEUNMKWOF'`) latest on ts partition by customerId" +
                        ") o on c.customerId = o.customerId", 30, "Invalid table name",
                modelOf("customers").col("customerName", ColumnType.STRING).col("customerId", ColumnType.INT),
                modelOf("orders").timestamp("ts").col("orderId", ColumnType.INT).col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testInvalidSubQuery() throws Exception {
        assertSyntaxError("select x,y from (tab where x = 100 latest by x)", 42, "'on' expected");
    }

    @Test
    public void testInvalidTableName() throws Exception {
        assertSyntaxError(
                "orders join customer on customerId = customerId", 12, "does not exist",
                modelOf("orders").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testInvalidTypeCast() throws Exception {
        assertSyntaxError(
                "select cast('2005-04-02 12:00:00-07' as timestamp with time z) col from x",
                50,
                "dangling literal",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testInvalidTypeCast2() throws Exception {
        assertSyntaxError(
                "select cast('2005-04-02 12:00:00-07' as timestamp with tz) col from x",
                50,
                "dangling literal",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testInvalidTypeLiteralCast() throws Exception {
        assertSyntaxError(
                "select * from x where t > timestamp_with_time_zone '2005-04-02 12:00:00-07'",
                26,
                "invalid type",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testInvalidTypeUsedAsDesignatedTimestamp() throws Exception {
        assertSyntaxError(
                "CREATE TABLE ts_test ( close_date date ) timestamp(close_date);",
                51,
                "TIMESTAMP column expected [actual=DATE, columnName=close_date]"
        );
    }

    @Test
    public void testJoin1() throws Exception {
        assertQuery(
                "select-choose t1.x x, y from (select [x] from (select-choose [x] x from (select [x] from tab t2 where x > 100 latest on ts partition by x) t2) t1 join select [x] from tab2 xx2 on xx2.x = t1.x join select [y, x] from (select-choose [y, x] x, y from (select [y, x, z, b, a] from tab4 where a > b latest on ts partition by z) where y > 0) x4 on x4.x = t1.x cross join select [b] from tab3 post-join-where xx2.x > tab3.b) t1",
                "select t1.x, y from (select x from tab t2 where x > 100 latest on ts partition by x) t1 " +
                        "join tab2 xx2 on xx2.x = t1.x " +
                        "join tab3 on xx2.x > tab3.b " +
                        "join (select x,y from tab4 where a > b latest on ts partition by z) x4 on x4.x = t1.x " +
                        "where y > 0",
                modelOf("tab").timestamp("ts").col("x", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT),
                modelOf("tab3").col("b", ColumnType.INT),
                modelOf("tab4").timestamp("ts").col("x", ColumnType.INT).col("y", ColumnType.INT).col("z", ColumnType.INT).col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testJoin3() throws Exception {
        assertQuery(
                "select-choose x from (select-choose [tab2.x x] tab2.x x from (select [x] from tab join select [x] from tab2 on tab2.x = tab.x cross join select [x] from tab3 post-join-where f(tab3.x, tab2.x) = tab.x))",
                "select x from (select tab2.x from tab join tab2 on tab.x=tab2.x join tab3 on f(tab3.x,tab2.x) = tab.x)",
                modelOf("tab").col("x", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT),
                modelOf("tab3").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testJoinClauseAlignmentBug() throws SqlException {
        assertQueryWithOuterJoinType(
                "select-virtual NULL TABLE_CAT, TABLE_SCHEM, TABLE_NAME, switch(TABLE_SCHEM ~ '^pg_' or TABLE_SCHEM = 'information_schema', true, case when TABLE_SCHEM = 'pg_catalog' or TABLE_SCHEM = 'information_schema' then switch(relkind, 'r', 'SYSTEM TABLE', 'v', 'SYSTEM VIEW', 'i', 'SYSTEM INDEX', NULL) when TABLE_SCHEM = 'pg_toast' then switch(relkind, 'r', 'SYSTEM TOAST TABLE', 'i', 'SYSTEM TOAST INDEX', NULL) else switch(relkind, 'r', 'TEMPORARY TABLE', 'p', 'TEMPORARY TABLE', 'i', 'TEMPORARY INDEX', 'S', 'TEMPORARY SEQUENCE', 'v', 'TEMPORARY VIEW', NULL) end, false, switch(relkind, 'r', 'TABLE', 'p', 'PARTITIONED TABLE', 'i', 'INDEX', 'S', 'SEQUENCE', 'v', 'VIEW', 'c', 'TYPE', 'f', 'FOREIGN TABLE', 'm', 'MATERIALIZED VIEW', NULL), NULL) TABLE_TYPE, REMARKS, '' TYPE_CAT, '' TYPE_SCHEM, '' TYPE_NAME, '' SELF_REFERENCING_COL_NAME, '' REF_GENERATION from (select-choose [n.nspname TABLE_SCHEM, c.relname TABLE_NAME, c.relkind relkind, d.description REMARKS] n.nspname TABLE_SCHEM, c.relname TABLE_NAME, c.relkind relkind, d.description REMARKS from (select [nspname, oid] from pg_catalog.pg_namespace() n join (select [relname, relkind, relnamespace, oid] from pg_catalog.pg_class() c where relname like 'quickstart-events2') c on c.relnamespace = n.oid post-join-where false or c.relkind = 'r' and n.nspname !~ '^pg_' and n.nspname != 'information_schema' #OUTER_JOIN_TYPE join select [description, objoid, objsubid, classoid] from pg_catalog.pg_description() d on d.objoid = c.oid outer-join-expression d.objsubid = 0 #OUTER_JOIN_TYPE join select [oid, relname, relnamespace] from pg_catalog.pg_class() dc on dc.oid = d.classoid outer-join-expression dc.relname = 'pg_class' #OUTER_JOIN_TYPE join select [oid, nspname] from pg_catalog.pg_namespace() dn on dn.oid = dc.relnamespace outer-join-expression dn.nspname = 'pg_catalog') n) n order by TABLE_TYPE, TABLE_SCHEM, TABLE_NAME",
                "select-virtual NULL TABLE_CAT, TABLE_SCHEM, TABLE_NAME, switch(TABLE_SCHEM ~ '^pg_' or TABLE_SCHEM = 'information_schema', true, case when TABLE_SCHEM = 'pg_catalog' or TABLE_SCHEM = 'information_schema' then switch(relkind, 'r', 'SYSTEM TABLE', 'v', 'SYSTEM VIEW', 'i', 'SYSTEM INDEX', NULL) when TABLE_SCHEM = 'pg_toast' then switch(relkind, 'r', 'SYSTEM TOAST TABLE', 'i', 'SYSTEM TOAST INDEX', NULL) else switch(relkind, 'r', 'TEMPORARY TABLE', 'p', 'TEMPORARY TABLE', 'i', 'TEMPORARY INDEX', 'S', 'TEMPORARY SEQUENCE', 'v', 'TEMPORARY VIEW', NULL) end, false, switch(relkind, 'r', 'TABLE', 'p', 'PARTITIONED TABLE', 'i', 'INDEX', 'S', 'SEQUENCE', 'v', 'VIEW', 'c', 'TYPE', 'f', 'FOREIGN TABLE', 'm', 'MATERIALIZED VIEW', NULL), NULL) TABLE_TYPE, REMARKS, '' TYPE_CAT, '' TYPE_SCHEM, '' TYPE_NAME, '' SELF_REFERENCING_COL_NAME, '' REF_GENERATION from (select-choose [n.nspname TABLE_SCHEM, c.relname TABLE_NAME, c.relkind relkind, d.description REMARKS] n.nspname TABLE_SCHEM, c.relname TABLE_NAME, c.relkind relkind, d.description REMARKS from (select [nspname, oid] from pg_catalog.pg_namespace() n cross join select [relname, relkind, oid, relnamespace] from pg_catalog.pg_class() c #OUTER_JOIN_TYPE join select [description, objoid, objsubid, classoid] from pg_catalog.pg_description() d on d.objoid = c.oid outer-join-expression d.objsubid = 0 #OUTER_JOIN_TYPE join select [oid, relname, relnamespace] from pg_catalog.pg_class() dc on dc.oid = d.classoid outer-join-expression dc.relname = 'pg_class' #OUTER_JOIN_TYPE join select [oid, nspname] from pg_catalog.pg_namespace() dn on dn.oid = dc.relnamespace outer-join-expression dn.nspname = 'pg_catalog' post-join-where c.relname like 'quickstart-events2' post-join-where c.relnamespace = n.oid and (false or c.relkind = 'r' and n.nspname !~ '^pg_' and n.nspname != 'information_schema')) n) n order by TABLE_TYPE, TABLE_SCHEM, TABLE_NAME",
                """
                        SELECT\s
                             NULL AS TABLE_CAT,\s
                             n.nspname AS TABLE_SCHEM,\s
                            \s
                             c.relname AS TABLE_NAME, \s
                             CASE n.nspname ~ '^pg_' OR n.nspname = 'information_schema' \s
                                WHEN true THEN\s
                                   CASE \s
                                        WHEN n.nspname = 'pg_catalog' OR n.nspname = 'information_schema' THEN\s
                                            CASE c.relkind  \s
                                                WHEN 'r' THEN 'SYSTEM TABLE'\s
                                                WHEN 'v' THEN 'SYSTEM VIEW'
                                                WHEN 'i' THEN 'SYSTEM INDEX'
                                                ELSE NULL  \s
                                            END
                                        WHEN n.nspname = 'pg_toast' THEN\s
                                            CASE c.relkind  \s
                                                WHEN 'r' THEN 'SYSTEM TOAST TABLE'
                                                WHEN 'i' THEN 'SYSTEM TOAST INDEX'
                                                ELSE NULL  \s
                                            END
                                        ELSE\s
                                            CASE c.relkind
                                                WHEN 'r' THEN 'TEMPORARY TABLE'
                                                WHEN 'p' THEN 'TEMPORARY TABLE'
                                                WHEN 'i' THEN 'TEMPORARY INDEX'
                                                WHEN 'S' THEN 'TEMPORARY SEQUENCE'
                                                WHEN 'v' THEN 'TEMPORARY VIEW'
                                                ELSE NULL  \s
                                            END \s
                                    END \s
                                WHEN false THEN\s
                                    CASE c.relkind \s
                                        WHEN 'r' THEN 'TABLE' \s
                                        WHEN 'p' THEN 'PARTITIONED TABLE' \s
                                        WHEN 'i' THEN 'INDEX' \s
                                        WHEN 'S' THEN 'SEQUENCE' \s
                                        WHEN 'v' THEN 'VIEW' \s
                                        WHEN 'c' THEN 'TYPE' \s
                                        WHEN 'f' THEN 'FOREIGN TABLE' \s
                                        WHEN 'm' THEN 'MATERIALIZED VIEW' \s
                                        ELSE NULL \s
                                    END \s
                                ELSE NULL \s
                            END AS TABLE_TYPE,\s
                            d.description AS REMARKS,
                            '' as TYPE_CAT,
                            '' as TYPE_SCHEM,
                            '' as TYPE_NAME,
                            '' AS SELF_REFERENCING_COL_NAME,
                            '' AS REF_GENERATION
                        FROM\s
                            pg_catalog.pg_namespace n,\s
                            pg_catalog.pg_class c \s
                            #OUTER_JOIN_TYPE join pg_catalog.pg_description d ON (c.oid = d.objoid AND d.objsubid = 0)\s
                            #OUTER_JOIN_TYPE join pg_catalog.pg_class dc ON (d.classoid=dc.oid AND dc.relname='pg_class')
                            #OUTER_JOIN_TYPE join pg_catalog.pg_namespace dn ON (dn.oid=dc.relnamespace AND dn.nspname='pg_catalog')
                        WHERE\s
                            c.relnamespace = n.oid \s
                            AND c.relname LIKE 'quickstart-events2'\s
                            AND (
                                false \s
                                OR  ( c.relkind = 'r' AND n.nspname !~ '^pg_' AND n.nspname <> 'information_schema' )\s
                                )\s
                        ORDER BY TABLE_TYPE,TABLE_SCHEM,TABLE_NAME"""
        );
    }

    @Test
    public void testJoinColumnPropagation() throws SqlException {
        assertQuery(
                "select-group-by city, max(temp) max from (select-choose [city, readings.temp temp] city, readings.temp temp from (select [temp, sensorId] from readings timestamp (ts) join select [city, sensId] from (select-choose [city, ID sensId] ID sensId, city from (select [city, ID] from sensors)) _xQdbA1 on sensId = readings.sensorId))",
                """
                        SELECT city, max(temp)
                        FROM readings
                        JOIN(
                            SELECT ID sensId, city
                            FROM sensors)
                        ON readings.sensorId = sensId""",
                modelOf("sensors")
                        .col("ID", ColumnType.LONG)
                        .col("make", ColumnType.STRING)
                        .col("city", ColumnType.STRING),
                modelOf("readings")
                        .col("ID", ColumnType.LONG)
                        .timestamp("ts")
                        .col("temp", ColumnType.DOUBLE)
                        .col("sensorId", ColumnType.LONG)
        );
    }

    @Test
    public void testJoinColumnResolutionOnSubQuery() throws SqlException {
        assertQuery(
                "select-group-by sum(timestamp) sum from (select-choose [_xQdbA1.timestamp timestamp] _xQdbA1.timestamp timestamp from (select [timestamp] from (select-choose [timestamp] ccy, timestamp from (select [timestamp] from y)) _xQdbA1 cross join (select-choose ccy from (select [ccy] from x)) _xQdbA2))",
                "select sum(timestamp) from (select * from y) cross join (x)",
                modelOf("x").col("ccy", ColumnType.SYMBOL),
                modelOf("y").col("ccy", ColumnType.SYMBOL).col("timestamp", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testJoinColumnResolutionOnSubQuery2() throws SqlException {
        assertQuery(
                "select-group-by sum(timestamp) sum from (select-choose [_xQdbA1.timestamp timestamp] _xQdbA1.timestamp timestamp from (select [timestamp, ccy, sym] from (select-choose [timestamp, ccy, sym] ccy, timestamp, sym from (select [timestamp, ccy, sym] from y)) _xQdbA1 join select [ccy, sym] from (select-choose [ccy, sym] ccy, sym from (select [ccy, sym] from x)) _xQdbA2 on _xQdbA2.ccy = _xQdbA1.ccy and _xQdbA2.sym = _xQdbA1.sym))",
                "select sum(timestamp) from (select * from y) join (select * from x) on (ccy, sym)",
                modelOf("x").col("ccy", ColumnType.SYMBOL).col("sym", ColumnType.INT),
                modelOf("y").col("ccy", ColumnType.SYMBOL).col("timestamp", ColumnType.TIMESTAMP).col("sym", ColumnType.INT)
        );
    }

    @Test
    public void testJoinColumnResolutionOnSubQuery3() throws SqlException {
        assertQuery(
                "select-group-by sum(timestamp) sum from (select-choose [_xQdbA1.timestamp timestamp] _xQdbA1.timestamp timestamp from (select [timestamp] from (select-choose [timestamp] ccy, timestamp from (select [timestamp] from y)) _xQdbA1 cross join x))",
                "select sum(timestamp) from (select * from y) cross join x",
                modelOf("x").col("ccy", ColumnType.SYMBOL),
                modelOf("y").col("ccy", ColumnType.SYMBOL).col("timestamp", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testJoinCycle() throws Exception {
        assertQuery(
                "select-choose" +
                        " orders.customerId customerId," +
                        " orders.orderId orderId," +
                        " customers.customerId customerId1," +
                        " d.orderId orderId1," +
                        " d.productId productId," +
                        " suppliers.supplier supplier," +
                        " products.productId productId1," +
                        " products.supplier supplier1 " +
                        "from (" +
                        "select [customerId, orderId] from orders" +
                        " join select [customerId] from customers on customers.customerId = orders.customerId" +
                        " join (select [orderId, productId] from orderDetails d where orderId = productId) d on d.productId = orders.orderId" +
                        " join select [supplier] from suppliers on suppliers.supplier = orders.orderId" +
                        " join select [productId, supplier] from products on products.productId = orders.orderId and products.supplier = suppliers.supplier" +
                        ")",
                "orders" +
                        " join customers on orders.customerId = customers.customerId" +
                        " join orderDetails d on d.orderId = orders.orderId and orders.orderId = products.productId" +
                        " join suppliers on products.supplier = suppliers.supplier" +
                        " join products on d.productId = products.productId and orders.orderId = products.productId" +
                        " where orders.orderId = suppliers.supplier",
                modelOf("orders").col("customerId", ColumnType.INT).col("orderId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orderDetails").col("orderId", ColumnType.INT).col("productId", ColumnType.INT),
                modelOf("products").col("productId", ColumnType.INT).col("supplier", ColumnType.SYMBOL),
                modelOf("suppliers").col("supplier", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testJoinCycle2() throws Exception {
        assertQuery(
                "select-choose orders.customerId customerId, orders.orderId orderId, customers.customerId customerId1, d.orderId orderId1, d.productId productId, suppliers.supplier supplier, suppliers.x x, products.productId productId1, products.supplier supplier1 from (select [customerId, orderId] from orders join select [customerId] from customers on customers.customerId = orders.customerId join select [orderId, productId] from orderDetails d on d.productId = orders.orderId join select [supplier, x] from suppliers on suppliers.x = d.orderId and suppliers.supplier = orders.orderId join select [productId, supplier] from products on products.productId = orders.orderId and products.supplier = suppliers.supplier)",
                "orders" +
                        " join customers on orders.orderId = products.productId" +
                        " join orderDetails d on products.supplier = suppliers.supplier" +
                        " join suppliers on orders.customerId = customers.customerId" +
                        " join products on d.productId = products.productId and orders.orderId = products.productId" +
                        " where orders.orderId = suppliers.supplier and d.orderId = suppliers.x",
                modelOf("orders").col("customerId", ColumnType.INT).col("orderId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orderDetails").col("orderId", ColumnType.INT).col("productId", ColumnType.INT),
                modelOf("products").col("productId", ColumnType.INT).col("supplier", ColumnType.SYMBOL),
                modelOf("suppliers").col("supplier", ColumnType.SYMBOL).col("x", ColumnType.INT)
        );
    }

    @Test
    public void testJoinDuplicateTables() throws Exception {
        assertSyntaxError(
                "select * from tab cross join tab",
                29,
                "Duplicate table or alias: tab",
                modelOf("tab").col("y", ColumnType.INT)
        );
    }

    @Test
    public void testJoinFunction() throws SqlException {
        assertQuery(
                "select-choose tab.x x, t.y y, t1.z z from (select [x] from tab cross join select [y] from t post-join-where f(x) = f(y) cross join select [z] from t1 post-join-where z = f(x) const-where 1 = 1)",
                "select * from tab join t on f(x)=f(y) join t1 on 1=1 where z=f(x)",
                modelOf("tab").col("x", ColumnType.INT),
                modelOf("t").col("y", ColumnType.INT),
                modelOf("t1").col("z", ColumnType.INT)
        );
    }

    @Test
    public void testJoinGroupBy() throws Exception {
        assertQuery(
                "select-group-by country, sum(quantity) sum from (select-choose [country, d.quantity quantity] country, d.quantity quantity from (select [customerId, orderId] from orders o join (select [country, customerId] from customers c where country ~ '^Z') c on c.customerId = o.customerId join select [quantity, orderId] from orderDetails d on d.orderId = o.orderId) o) o",
                "select country, sum(quantity) from orders o " +
                        "join customers c on c.customerId = o.customerId " +
                        "join orderDetails d on o.orderId = d.orderId" +
                        " where country ~ '^Z'",
                modelOf("orders").col("customerId", ColumnType.INT).col("orderId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT).col("country", ColumnType.SYMBOL),
                modelOf("orderDetails").col("orderId", ColumnType.INT).col("quantity", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testJoinGroupByFilter() throws Exception {
        assertQuery(
                "select-choose country, sum from (select-group-by [country, sum(quantity) sum] country, sum(quantity) sum from (select-choose [country, o.quantity quantity] country, o.quantity quantity from (select [quantity, customerId, orderId] from orders o join (select [country, customerId] from customers c where country ~ '^Z') c on c.customerId = o.customerId join select [orderId] from orderDetails d on d.orderId = o.orderId) o) o where sum > 2)",
                "(select country, sum(quantity) sum " +
                        "from orders o " +
                        "join customers c on c.customerId = o.customerId " +
                        "join orderDetails d on o.orderId = d.orderId " +
                        "where country ~ '^Z') where sum > 2",
                modelOf("orders").col("customerId", ColumnType.INT).col("orderId", ColumnType.INT).col("quantity", ColumnType.DOUBLE),
                modelOf("customers").col("customerId", ColumnType.INT).col("country", ColumnType.SYMBOL),
                modelOf("orderDetails").col("orderId", ColumnType.INT).col("comment", ColumnType.STRING)
        );
    }

    @Test
    public void testJoinImpliedCrosses() throws Exception {
        assertQuery(
                "select-choose orders.customerId customerId, orders.orderId orderId, customers.customerId customerId1, d.orderId orderId1, d.productId productId, products.productId productId1, products.supplier supplier, suppliers.supplier supplier1 from (select [customerId, orderId] from orders cross join select [productId, supplier] from products join select [supplier] from suppliers on suppliers.supplier = products.supplier cross join select [customerId] from customers cross join select [orderId, productId] from orderDetails d const-where 1 = 1 and 2 = 2 and 3 = 3)",
                "orders" +
                        " join customers on 1=1" +
                        " join orderDetails d on 2=2" +
                        " join products on 3=3" +
                        " join suppliers on products.supplier = suppliers.supplier",
                modelOf("orders").col("customerId", ColumnType.INT).col("orderId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orderDetails").col("orderId", ColumnType.INT).col("productId", ColumnType.INT),
                modelOf("products").col("productId", ColumnType.INT).col("supplier", ColumnType.SYMBOL),
                modelOf("suppliers").col("supplier", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testJoinMultipleFields() throws Exception {
        assertQuery(
                "select-choose orders.customerId customerId, orders.orderId orderId, customers.customerId customerId1, d.orderId orderId1, d.productId productId, products.productId productId1, products.supplier supplier, suppliers.supplier supplier1 from (select [customerId, orderId] from orders join select [customerId] from customers on customers.customerId = orders.customerId join (select [orderId, productId] from orderDetails d where productId = orderId) d on d.productId = customers.customerId and d.orderId = orders.orderId join select [productId, supplier] from products on products.productId = d.productId join select [supplier] from suppliers on suppliers.supplier = products.supplier)",
                "orders" +
                        " join customers on orders.customerId = customers.customerId" +
                        " join orderDetails d on d.orderId = orders.orderId and d.productId = customers.customerId" +
                        " join products on d.productId = products.productId" +
                        " join suppliers on products.supplier = suppliers.supplier" +
                        " where d.productId = d.orderId",
                modelOf("orders").col("customerId", ColumnType.INT).col("orderId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orderDetails").col("orderId", ColumnType.INT).col("productId", ColumnType.INT),
                modelOf("products").col("productId", ColumnType.INT).col("supplier", ColumnType.SYMBOL),
                modelOf("suppliers").col("supplier", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testJoinOfJoin() throws SqlException {
        assertQuery(
                "select-choose tt.x x, tt.y y, tt.x1 x1, tt.z z, tab2.z z1, tab2.k k from (select [x, y, x1, z] from (select-choose [tab.x x, tab.y y, tab1.x x1, tab1.z z] tab.x x, tab.y y, tab1.x x1, tab1.z z from (select [x, y] from tab join select [x, z] from tab1 on tab1.x = tab.x)) tt join select [z, k] from tab2 on tab2.z = tt.z) tt",
                "select * from (select * from tab join tab1 on (x)) tt join tab2 on(z)",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT),
                modelOf("tab1")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.INT),
                modelOf("tab2")
                        .col("z", ColumnType.INT)
                        .col("k", ColumnType.INT)
        );
    }

    @Test
    public void testJoinOnCase() throws Exception {
        assertQuery(
                "select-choose a.x x from (select [x] from a a cross join b where switch(x, 1, 10, 15)) a",
                "select a.x from a a join b on (CASE WHEN a.x = 1 THEN 10 ELSE 15 END)",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testJoinOnCaseDanglingThen() throws Exception {
        assertSyntaxError(
                "select a.x from a a join b on (CASE WHEN a.x THEN 10 10+4 ELSE 15 END)",
                53,
                "dangling expression",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testJoinOnColumns() throws SqlException {
        assertQuery(
                "select-choose a.x x, b.y y from (select [x, z] from tab1 a join select [y, z] from tab2 b on b.z = a.z) a",
                "select a.x, b.y from tab1 a join tab2 b on (z)",
                modelOf("tab1")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.INT),
                modelOf("tab2")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
                        .col("s", ColumnType.INT)
        );
    }

    @Test
    public void testJoinOnEqCondition() throws SqlException {
        final String expectedLeftFull = "select-choose a.id id, b.id id1, b.c c, b.m m from (select [id] from a #OUTER_JOIN_TYPE join select [id, c, m] from b on b.id = a.id outer-join-expression c = 2 post-join-where m > 20)";
        assertQueryWithOuterJoinType(
                expectedLeftFull,
                "select-choose a.id id, b.id id1, b.c c, b.m m from (select [id] from a right join (select [id, c, m] from b where m > 20) b on b.id = a.id outer-join-expression c = 2)",
                expectedLeftFull,
                "select * from a #OUTER_JOIN_TYPE join b on ( a.id=b.id and c = 2) where m > 20",
                modelOf("a").col("id", ColumnType.INT),
                modelOf("b").col("id", ColumnType.INT).col("c", ColumnType.INT).col("m", ColumnType.INT)
        );
    }

    @Test
    public void testJoinOnExpression() throws Exception {
        assertSyntaxError(
                "a join b on (x,x+1)",
                18,
                "Column name expected",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testJoinOnExpression2() throws SqlException {
        assertQuery(
                "select-choose a.x x, b.x x1 from (select [x] from a cross join (select [x] from b where x) b where x + 1)",
                "a join b on a.x+1 and b.x",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testJoinOnOrCondition() throws SqlException {
        final String expectedLeftFull = "select-choose a.id id, b.id id1, b.c c, b.m m from (select [id] from a #OUTER_JOIN_TYPE join select [id, c, m] from b on b.id = a.id outer-join-expression c = 2 or c = 10 post-join-where m > 20)";
        assertQueryWithOuterJoinType(
                expectedLeftFull,
                "select-choose a.id id, b.id id1, b.c c, b.m m from (select [id] from a right join (select [id, c, m] from b where m > 20) b on b.id = a.id outer-join-expression c = 2 or c = 10)",
                expectedLeftFull,
                "select * from a #OUTER_JOIN_TYPE join b on (a.id=b.id and (c = 2 or c = 10)) where m > 20",
                modelOf("a").col("id", ColumnType.INT),
                modelOf("b").col("id", ColumnType.INT).col("c", ColumnType.INT).col("m", ColumnType.INT)
        );
    }

    @Test
    public void testJoinOnOtherCondition() throws SqlException {
        final String expectedLeftFull = "select-choose a.id id, b.id id1, b.c c, b.m m from (select [id] from a #OUTER_JOIN_TYPE join select [id, c, m] from b on b.id = a.id outer-join-expression c > 0 post-join-where m > 20)";
        assertQueryWithOuterJoinType(
                expectedLeftFull,
                "select-choose a.id id, b.id id1, b.c c, b.m m from (select [id] from a right join (select [id, c, m] from b where m > 20) b on b.id = a.id outer-join-expression c > 0)",
                expectedLeftFull,
                "select * from a #OUTER_JOIN_TYPE join b on ( a.id=b.id and c > 0) where m > 20",
                modelOf("a").col("id", ColumnType.INT),
                modelOf("b").col("id", ColumnType.INT).col("c", ColumnType.INT).col("m", ColumnType.INT)
        );
    }

    @Test
    public void testJoinOneFieldToTwoAcross2() throws Exception {
        assertQuery(
                "select-choose orders.orderId orderId, orders.customerId customerId, customers.customerId customerId1, d.orderId orderId1, d.productId productId, products.productId productId1, products.supplier supplier, suppliers.supplier supplier1 from (select [orderId, customerId] from orders join select [customerId] from customers on customers.customerId = orders.orderId join (select [orderId, productId] from orderDetails d where productId = orderId) d on d.orderId = orders.orderId join select [productId, supplier] from products on products.productId = d.productId join select [supplier] from suppliers on suppliers.supplier = products.supplier where customerId = orderId)",
                "orders" +
                        " join customers on orders.customerId = customers.customerId" +
                        " join orderDetails d on d.orderId = customers.customerId and orders.orderId = d.orderId" +
                        " join products on d.productId = products.productId" +
                        " join suppliers on products.supplier = suppliers.supplier" +
                        " where d.productId = d.orderId",
                modelOf("orders").col("orderId", ColumnType.INT).col("customerId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orderDetails").col("orderId", ColumnType.INT).col("productId", ColumnType.INT),
                modelOf("products").col("productId", ColumnType.INT).col("supplier", ColumnType.INT),
                modelOf("suppliers").col("supplier", ColumnType.INT)
        );
    }

    @Test
    public void testJoinOneFieldToTwoReorder() throws Exception {
        assertQuery(
                "select-choose orders.orderId orderId, orders.customerId customerId, d.orderId orderId1, d.productId productId, customers.customerId customerId1, products.productId productId1, products.supplier supplier, suppliers.supplier supplier1 from (select [orderId, customerId] from orders join (select [orderId, productId] from orderDetails d where productId = orderId) d on d.orderId = orders.customerId join select [customerId] from customers on customers.customerId = orders.customerId join select [productId, supplier] from products on products.productId = d.productId join select [supplier] from suppliers on suppliers.supplier = products.supplier where orderId = customerId)",
                "orders" +
                        " join orderDetails d on d.orderId = orders.orderId and d.orderId = customers.customerId" +
                        " join customers on orders.customerId = customers.customerId" +
                        " join products on d.productId = products.productId" +
                        " join suppliers on products.supplier = suppliers.supplier" +
                        " where d.productId = d.orderId",
                modelOf("orders").col("orderId", ColumnType.INT).col("customerId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orderDetails").col("orderId", ColumnType.INT).col("productId", ColumnType.INT),
                modelOf("products").col("productId", ColumnType.INT).col("supplier", ColumnType.INT),
                modelOf("suppliers").col("supplier", ColumnType.INT)
        );
    }

    @Test
    public void testJoinOrder4() throws SqlException {
        assertQuery(
                "select-choose a.o o, b.id id, c.x x, d.y y, e.id id1 from (select [o] from a cross join select [id] from b asof join select [y] from d join select [id] from e on e.id = b.id cross join select [x] from c)",
                "a" +
                        " cross join b cross join c" +
                        " asof join d inner join e on b.id = e.id",
                modelOf("a").col("o", ColumnType.DOUBLE),
                modelOf("b").col("id", ColumnType.INT),
                modelOf("c").col("x", ColumnType.INT),
                modelOf("d").col("y", ColumnType.LONG),
                modelOf("e").col("id", ColumnType.INT)
        );
    }

    @Test
    public void testJoinReorder() throws Exception {
        assertQuery(
                "select-choose" +
                        " orders.orderId orderId," +
                        " customers.customerId customerId," +
                        " d.orderId orderId1," +
                        " d.productId productId," +
                        " products.productId productId1," +
                        " products.supplier supplier," +
                        " suppliers.supplier supplier1 " +
                        "from (" +
                        "select [orderId] from orders" +
                        " join (select [orderId, productId] from orderDetails d where productId = orderId) d on d.orderId = orders.orderId" +
                        " join select [customerId] from customers on customers.customerId = d.productId" +
                        " join select [productId, supplier] from products on products.productId = d.productId" +
                        " join select [supplier] from suppliers on suppliers.supplier = products.supplier" +
                        " const-where 1 = 1)",
                "orders" +
                        " join customers on 1=1" +
                        " join orderDetails d on d.orderId = orders.orderId and d.productId = customers.customerId" +
                        " join products on d.productId = products.productId" +
                        " join suppliers on products.supplier = suppliers.supplier" +
                        " where d.productId = d.orderId",
                modelOf("orders").col("orderId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orderDetails").col("orderId", ColumnType.INT).col("productId", ColumnType.INT),
                modelOf("products").col("productId", ColumnType.INT).col("supplier", ColumnType.INT),
                modelOf("suppliers").col("supplier", ColumnType.INT)
        );
    }

    @Test
    public void testJoinReorder3() throws Exception {
        assertQueryWithOuterJoinType(
                // LEFT keeps every master row, so the col=col WHERE on inner-joined d pushes into d.
                "select-choose orders.orderId orderId, customers.customerId customerId, shippers.shipper shipper, d.orderId orderId1, d.productId productId, suppliers.supplier supplier, products.productId productId1, products.supplier supplier1 " +
                        "from (select [orderId] from orders " +
                        "join select [shipper] from shippers on shippers.shipper = orders.orderId " +
                        "join (select [orderId, productId] from orderDetails d where productId = orderId) d on d.productId = shippers.shipper and d.orderId = orders.orderId " +
                        "join select [productId, supplier] from products on products.productId = d.productId " +
                        "join select [supplier] from suppliers on suppliers.supplier = products.supplier " +
                        "join select [customerId] from customers outer-join-expression 1 = 1)",
                // RIGHT/FULL keep the non-equi customers join in its written place: the later INNER joins
                // consume its NULL-extended rows, so they run after it. d is then never NULL-extended, so
                // the WHERE pushes into d as it does for LEFT.
                "select-choose orders.orderId orderId, customers.customerId customerId, shippers.shipper shipper, d.orderId orderId1, d.productId productId, suppliers.supplier supplier, products.productId productId1, products.supplier supplier1 " +
                        "from (select [orderId] from orders " +
                        "join select [customerId] from customers outer-join-expression 1 = 1 " +
                        "join select [shipper] from shippers on shippers.shipper = orders.orderId " +
                        "join (select [orderId, productId] from orderDetails d where productId = orderId) d on d.productId = shippers.shipper and d.orderId = orders.orderId " +
                        "join select [productId, supplier] from products on products.productId = d.productId " +
                        "join select [supplier] from suppliers on suppliers.supplier = products.supplier)",
                "orders" +
                        " #OUTER_JOIN_TYPE join customers on 1=1" +
                        " join shippers on shippers.shipper = orders.orderId" +
                        " join orderDetails d on d.orderId = orders.orderId and d.productId = shippers.shipper" +
                        " join suppliers on products.supplier = suppliers.supplier" +
                        " join products on d.productId = products.productId" +
                        " where d.productId = d.orderId",
                modelOf("orders").col("orderId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orderDetails").col("orderId", ColumnType.INT).col("productId", ColumnType.INT),
                modelOf("products").col("productId", ColumnType.INT).col("supplier", ColumnType.INT),
                modelOf("suppliers").col("supplier", ColumnType.INT),
                modelOf("shippers").col("shipper", ColumnType.INT)
        );
    }

    @Test
    public void testJoinReorderRoot() throws Exception {
        assertQuery(
                "select-choose customers.customerId customerId, orders.orderId orderId, d.orderId orderId1, d.productId productId, products.productId productId1, products.supplier supplier, suppliers.supplier supplier1 from (select [customerId] from customers join (select [orderId, productId] from orderDetails d where productId = orderId) d on d.productId = customers.customerId join select [orderId] from orders on orders.orderId = d.orderId join select [productId, supplier] from products on products.productId = d.productId join select [supplier] from suppliers on suppliers.supplier = products.supplier)",
                "customers" +
                        " cross join orders" +
                        " join orderDetails d on d.orderId = orders.orderId and d.productId = customers.customerId" +
                        " join products on d.productId = products.productId" +
                        " join suppliers on products.supplier = suppliers.supplier" +
                        " where d.productId = d.orderId",

                modelOf("orders").col("orderId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orderDetails").col("orderId", ColumnType.INT).col("productId", ColumnType.INT),
                modelOf("products").col("productId", ColumnType.INT).col("supplier", ColumnType.INT),
                modelOf("suppliers").col("supplier", ColumnType.INT)
        );
    }

    @Test
    public void testJoinReorderRoot2() throws Exception {
        assertQueryWithOuterJoinType(
                // LEFT keeps every master row, so the col=col WHERE on inner-joined d pushes into d.
                "select-choose orders.orderId orderId, customers.customerId customerId, shippers.shipper shipper, d.orderId orderId1, d.productId productId, products.productId productId1, products.supplier supplier, suppliers.supplier supplier1 " +
                        "from (select [orderId] from orders " +
                        "join select [shipper] from shippers on shippers.shipper = orders.orderId join " +
                        "(select [orderId, productId] from orderDetails d where productId = orderId) d on d.productId = shippers.shipper and d.orderId = orders.orderId " +
                        "join select [productId, supplier] from products on products.productId = d.productId " +
                        "join select [supplier] from suppliers on suppliers.supplier = products.supplier " +
                        "join select [customerId] from customers outer-join-expression 1 = 1)",
                // RIGHT/FULL keep the non-equi customers join in its written place: the later INNER joins
                // consume its NULL-extended rows, so they run after it. d is then never NULL-extended, so
                // the WHERE pushes into d as it does for LEFT.
                "select-choose orders.orderId orderId, customers.customerId customerId, shippers.shipper shipper, d.orderId orderId1, d.productId productId, products.productId productId1, products.supplier supplier, suppliers.supplier supplier1 " +
                        "from (select [orderId] from orders " +
                        "join select [customerId] from customers outer-join-expression 1 = 1 " +
                        "join select [shipper] from shippers on shippers.shipper = orders.orderId " +
                        "join (select [orderId, productId] from orderDetails d where productId = orderId) d on d.productId = shippers.shipper and d.orderId = orders.orderId " +
                        "join select [productId, supplier] from products on products.productId = d.productId " +
                        "join select [supplier] from suppliers on suppliers.supplier = products.supplier)",
                "orders" +
                        " #OUTER_JOIN_TYPE join customers on 1=1" +
                        " join shippers on shippers.shipper = orders.orderId" +
                        " join orderDetails d on d.orderId = orders.orderId and d.productId = shippers.shipper" +
                        " join products on d.productId = products.productId" +
                        " join suppliers on products.supplier = suppliers.supplier" +
                        " where d.productId = d.orderId",
                modelOf("orders").col("orderId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orderDetails").col("orderId", ColumnType.INT).col("productId", ColumnType.INT),
                modelOf("products").col("productId", ColumnType.INT).col("supplier", ColumnType.INT),
                modelOf("suppliers").col("supplier", ColumnType.INT),
                modelOf("shippers").col("shipper", ColumnType.INT)
        );
    }

    @Test
    public void testJoinSansSelect() throws Exception {
        assertQuery(
                "select-choose t1.ts ts, t1.x x, t2.ts ts1, t2.x x1 from (select [ts, x] from t1 join select [ts, x] from t2 on t2.x = t1.x)",
                "(t1 join t2 on x)",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT),
                modelOf("t2").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );
    }

    @Test
    public void testJoinSubQuery() throws Exception {
        assertQuery(
                "select-choose" +
                        " orders.orderId orderId," +
                        " _xQdbA1.customerId customerId," +
                        " _xQdbA1.customerName customerName " +
                        "from (" +
                        "select [orderId] from orders" +
                        " join select [customerId, customerName] from (select-choose [customerId, customerName] customerId, customerName from (select [customerId, customerName] from customers where customerName ~ 'X')) _xQdbA1 on customerName = orderId)",
                "orders" +
                        " cross join (select customerId, customerName from customers where customerName ~ 'X')" +
                        " where orderId = customerName",
                modelOf("orders").col("orderId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT).col("customerName", ColumnType.STRING)
        );
    }

    @Test
    public void testJoinSubQueryConstantWhere() throws Exception {
        assertQueryWithOuterJoinType(
                "select-choose o.customerId customerId from (select [cid] from (select-choose [customerId cid] customerId cid from (select [customerId] from customers where 100 = customerId)) c #OUTER_JOIN_TYPE join (select [customerId] from orders o where customerId = 100) o on o.customerId = c.cid const-where 10 = 9) c",
                "select-choose o.customerId customerId from (select [cid] from (select-choose [customerId cid] customerId cid from (select [customerId] from customers)) c #OUTER_JOIN_TYPE join (select [customerId] from orders o where customerId = 100) o on o.customerId = c.cid post-join-where 100 = c.cid const-where 10 = 9) c",
                "select o.customerId from (select customerId cid from customers) c" +
                        " #OUTER_JOIN_TYPE join orders o on c.cid = o.customerId" +
                        " where 100 = c.cid and 10=9",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testJoinSubQueryWherePosition() throws Exception {
        assertQueryWithOuterJoinType(
                "select-choose o.customerId customerId from (select [cid] from (select-choose [customerId cid] customerId cid from (select [customerId] from customers where 100 = customerId)) c #OUTER_JOIN_TYPE join (select [customerId] from orders o where customerId = 100) o on o.customerId = c.cid) c",
                "select-choose o.customerId customerId from (select [cid] from (select-choose [customerId cid] customerId cid from (select [customerId] from customers)) c #OUTER_JOIN_TYPE join (select [customerId] from orders o where customerId = 100) o on o.customerId = c.cid post-join-where 100 = c.cid) c",
                "select o.customerId from (select customerId cid from customers) c" +
                        " #OUTER_JOIN_TYPE join orders o on c.cid = o.customerId" +
                        " where 100 = c.cid",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testJoinSyntaxError() throws Exception {
        assertSyntaxError(
                "select a.x from a a join b on (a + case when a.x = 1 then 10 else end)",
                66,
                "missing argument",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testJoinTableMissing() throws Exception {
        assertSyntaxError(
                "select a from tab join",
                22,
                "table name or sub-query expected"
        );
    }

    @Test
    public void testJoinTimestampPropagation() throws SqlException {
        assertQuery(
                "select-choose ts_stop, id, ts_start, id1 from (select-choose [a.created ts_stop, a.id id, b.created ts_start, b.id id1] a.created ts_stop, a.id id, b.created ts_start, b.id id1 from (select [created, id] from (select-choose [created, id] id, created, event, timestamp from (select-choose [created, id] id, created, event, timestamp from (select [created, id, event] from telemetry_users timestamp (timestamp) where event = 101 and id != '0x05ab1e873d165b00000005743f2c17') order by created) timestamp (created)) a lt join select [created, id] from (select-choose [created, id] id, created, event, timestamp from (select-choose [created, id] id, created, event, timestamp from (select [created, id, event] from telemetry_users timestamp (timestamp) where event = 100) order by created) timestamp (created)) b on b.id = a.id post-join-where a.created - b.created > 10000000000) a)",
                """
                        with\s
                            starts as ((telemetry_users where event = 100 order by created) timestamp(created)),
                            stops as ((telemetry_users where event = 101 order by created) timestamp(created))
                        
                        select * from (select a.created ts_stop, a.id, b.created ts_start, b.id from stops a lt join starts b on (id)) where id <> '0x05ab1e873d165b00000005743f2c17' and ts_stop - ts_start > 10000000000
                        """,
                modelOf("telemetry_users")
                        .col("id", ColumnType.LONG256)
                        .col("created", ColumnType.TIMESTAMP)
                        .col("event", ColumnType.SHORT)
                        .timestamp()
        );
    }

    @Test
    public void testJoinTimestampPropagationWhenTimestampNotSelected() throws SqlException {
        assertQuery(
                "select-choose id from (select-group-by [id] id, count() count from (select-choose [a.id id] a.created ts_stop, a.id id, b.created ts_start, b.id id1 from (select [id, created] from (select-choose [id, created] id, created, event, timestamp from (select-choose [id, created] id, created, event, timestamp from (select [id, created, event] from telemetry_users timestamp (timestamp) where event = 101 and id != '0x05ab1e873d165b00000005743f2c17') order by created) timestamp (created)) a lt join select [id, created] from (select-choose [id, created] id, created, event, timestamp from (select-choose [id, created] id, created, event, timestamp from (select [id, created, event] from telemetry_users timestamp (timestamp) where event = 100) order by created) timestamp (created)) b on b.id = a.id post-join-where a.created - b.created > 10000000000) a))",
                """
                        with\s
                            starts as ((telemetry_users where event = 100 order by created) timestamp(created)),
                            stops as ((telemetry_users where event = 101 order by created) timestamp(created))
                        
                        select distinct id from (select a.created ts_stop, a.id, b.created ts_start, b.id \
                        from stops a \
                        lt join starts b on (id)) \
                        where id <> '0x05ab1e873d165b00000005743f2c17' \
                        and ts_stop - ts_start > 10000000000
                        """,
                modelOf("telemetry_users")
                        .col("id", ColumnType.LONG256)
                        .col("created", ColumnType.TIMESTAMP)
                        .col("event", ColumnType.SHORT)
                        .timestamp()
        );
    }

    @Test
    public void testJoinTriangle() throws Exception {
        assertQuery(
                "select-choose o.a a, o.b b, o.c c, c.c c1, c.d d, c.e e, d.b b1, d.d d1, d.quantity quantity from (select [a, b, c] from orders o join select [c, d, e] from customers c on c.c = o.c join select [b, d, quantity] from orderDetails d on d.d = c.d and d.b = o.b) o",
                "orders o" +
                        " join customers c on(c)" +
                        " join orderDetails d on o.b = d.b and c.d = d.d",

                modelOf("orders")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.LONG),
                modelOf("customers")
                        .col("c", ColumnType.LONG)
                        .col("d", ColumnType.INT)
                        .col("e", ColumnType.INT),
                modelOf("orderDetails")
                        .col("b", ColumnType.INT)
                        .col("d", ColumnType.INT)
                        .col("quantity", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testJoinWith() throws SqlException {
        assertQuery(
                "select-choose x.y y, x1.y y1, x2.y y2 from (select [y] from (select-choose [y] y from (select [y] from tab)) x cross join select [y] from (select-choose [y] y from (select [y] from tab)) x1 cross join select [y] from (select-choose [y] y from (select [y] from tab)) x2) x",
                "with x as (select * from tab) select * from x cross join x x1 cross join x x2",
                modelOf("tab").col("y", ColumnType.INT)
        );
    }

    @Test
    public void testJoinWithClausesDefaultAlias() throws SqlException {
        final String expectedLeftFull = "select-choose cust.customerId customerId, cust.name name, ord.customerId customerId1 from (select [customerId, name] from (select-choose [customerId, name] customerId, name from (select [customerId, name] from customers where name ~ 'X')) cust #OUTER_JOIN_TYPE join select [customerId] from (select-choose [customerId] customerId from (select [customerId, amount] from orders where amount > 100)) ord on ord.customerId = cust.customerId post-join-where ord.customerId != null) cust limit 10";
        assertQueryWithOuterJoinType(
                expectedLeftFull,
                "select-choose cust.customerId customerId, cust.name name, ord.customerId customerId1 from (select [customerId, name] from (select-choose [customerId, name] customerId, name from (select [customerId, name] from customers where name ~ 'X')) cust right join select [customerId] from (select-choose [customerId] customerId from (select [customerId, amount] from orders where amount > 100 and customerId != null)) ord on ord.customerId = cust.customerId) cust limit 10",
                expectedLeftFull,
                "with" +
                        " cust as (customers where name ~ 'X')," +
                        " ord as (select customerId from orders where amount > 100)" +
                        " select * from cust #OUTER_JOIN_TYPE join ord on (customerId) " +
                        " where ord.customerId != null" +
                        " limit 10",
                modelOf("customers").col("customerId", ColumnType.INT).col("name", ColumnType.STRING),
                modelOf("orders").col("customerId", ColumnType.INT).col("amount", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testJoinWithClausesExplicitAlias() throws SqlException {
        final String expectedLeftFull = "select-choose c.customerId customerId, c.name name, o.customerId customerId1 from (select [customerId, name] from (select-choose [customerId, name] customerId, name from (select [customerId, name] from customers where name ~ 'X')) c #OUTER_JOIN_TYPE join select [customerId] from (select-choose [customerId] customerId from (select [customerId, amount] from orders where amount > 100)) o on o.customerId = c.customerId post-join-where o.customerId != null) c limit 10";
        assertQueryWithOuterJoinType(
                expectedLeftFull,
                "select-choose c.customerId customerId, c.name name, o.customerId customerId1 from (select [customerId, name] from (select-choose [customerId, name] customerId, name from (select [customerId, name] from customers where name ~ 'X')) c right join select [customerId] from (select-choose [customerId] customerId from (select [customerId, amount] from orders where amount > 100 and customerId != null)) o on o.customerId = c.customerId) c limit 10",
                expectedLeftFull,
                "with" +
                        " cust as (customers where name ~ 'X')," +
                        " ord as (select customerId from orders where amount > 100)" +
                        " select * from cust c #OUTER_JOIN_TYPE join ord o on (customerId) " +
                        " where o.customerId != null" +
                        " limit 10",
                modelOf("customers").col("customerId", ColumnType.INT).col("name", ColumnType.STRING),
                modelOf("orders").col("customerId", ColumnType.INT).col("amount", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testJoinWithFilter() throws Exception {
        assertQuery(
                "select-choose" +
                        " customers.customerId customerId," +
                        " orders.orderId orderId," +
                        " d.orderId orderId1," +
                        " d.productId productId," +
                        " d.quantity quantity," +
                        " products.productId productId1," +
                        " products.supplier supplier," +
                        " products.price price," +
                        " suppliers.supplier supplier1" +
                        " from (" +
                        "select [customerId] from customers" +
                        " join (select [orderId, productId, quantity] from orderDetails d where productId = orderId) d on d.productId = customers.customerId" +
                        " join select [orderId] from orders on orders.orderId = d.orderId post-join-where d.quantity < orders.orderId" +
                        " join select [productId, supplier, price] from products on products.productId = d.productId post-join-where products.price > d.quantity or d.orderId = orders.orderId" +
                        " join select [supplier] from suppliers on suppliers.supplier = products.supplier" +
                        ")",
                "customers" +
                        " cross join orders" +
                        " join orderDetails d on d.orderId = orders.orderId and d.productId = customers.customerId" +
                        " join products on d.productId = products.productId" +
                        " join suppliers on products.supplier = suppliers.supplier" +
                        " where d.productId = d.orderId" +
                        " and (products.price > d.quantity or d.orderId = orders.orderId) and d.quantity < orders.orderId",

                modelOf("orders").col("orderId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orderDetails")
                        .col("orderId", ColumnType.INT)
                        .col("productId", ColumnType.INT)
                        .col("quantity", ColumnType.DOUBLE),
                modelOf("products").col("productId", ColumnType.INT)
                        .col("supplier", ColumnType.INT)
                        .col("price", ColumnType.DOUBLE),
                modelOf("suppliers").col("supplier", ColumnType.INT)
        );
    }

    @Test
    public void testJoinWithFunction() throws SqlException {
        assertQuery(
                "select-choose x1.a a, x1.s s, x2.a a1, x2.s s1 from (select [a, s] from (select-virtual [rnd_int() a, rnd_symbol(4, 4, 4, 2) s] rnd_int() a, rnd_symbol(4, 4, 4, 2) s from (long_sequence(10))) x1 join select [a, s] from (select-virtual [rnd_int() a, rnd_symbol(4, 4, 4, 2) s] rnd_int() a, rnd_symbol(4, 4, 4, 2) s from (long_sequence(10))) x2 on x2.s = x1.s) x1",
                "with x as (select rnd_int() a, rnd_symbol(4,4,4,2) s from long_sequence(10)) " +
                        "select * from x x1 join x x2 on (s)"
        );
    }

    @Test
    public void testJoin_ToleranceAndOnClausesSwitched() throws Exception {
        assertSyntaxError("select * from tab asof join tab TOLERANCE 1h on sym;",
                45,
                "'ON' clause must precede 'TOLERANCE' clause. Hint: put the ON condition right after the JOIN, then add TOLERANCE, e.g. … ASOF JOIN t2 ON t1.ts = t2.ts TOLERANCE 1h",
                modelOf("tab").col("sym", ColumnType.SYMBOL).timestamp("ts")
        );
    }

    @Test
    public void testLateralJoinCross() throws SqlException {
        assertQuery(
                "select-choose t1.x x, t.y y from (select [x] from tab1 t1 join select [y, __qdb_outer_ref__0_x] from (select-choose [y, x __qdb_outer_ref__0_x] y, x __qdb_outer_ref__0_x from (select [y, x] from tab2)) t on t.__qdb_outer_ref__0_x = t1.x) t1",
                "select t1.x, t.y from tab1 t1 cross join lateral (select y from tab2 where x = t1.x) t",
                modelOf("tab1").col("x", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("y", ColumnType.INT)
        );
    }

    @Test
    public void testLateralJoinInner() throws SqlException {
        assertQuery(
                "select-choose t1.x x, t.y y from (select [x] from tab1 t1 join select [y] from (select-choose [y] y, x __qdb_outer_ref__0_x from (select [y, x] from tab2 where x = y)) t on y = t1.x) t1",
                "select t1.x, t.y from tab1 t1 join lateral (select y from tab2 where x = t1.x) t on t.y = t1.x",
                modelOf("tab1").col("x", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("y", ColumnType.INT)
        );
    }

    @Test
    public void testLateralJoinLeft() throws SqlException {
        assertQuery(
                "select-choose t1.x x, t.y y from (select [x] from tab1 t1 left join select [y] from (select-choose [y] y, x __qdb_outer_ref__0_x from (select [y, x] from tab2 where x = y)) t on y = t1.x) t1",
                "select t1.x, t.y from tab1 t1 left join lateral (select y from tab2 where x = t1.x) t on t.y = t1.x",
                modelOf("tab1").col("x", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("y", ColumnType.INT)
        );
    }

    @Test
    public void testLateralJoinRequiresSubquery() throws Exception {
        assertSyntaxError(
                "select * from tab1 t1 join lateral tab2 t on t.x = t1.x",
                35,
                "LATERAL requires a subquery",
                modelOf("tab1").col("x", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testLateralJoinStandalone() throws SqlException {
        assertQuery(
                "select-choose t1.x x, t.y y from (select [x] from tab1 t1 join select [y, __qdb_outer_ref__0_x] from (select-choose [y, x __qdb_outer_ref__0_x] y, x __qdb_outer_ref__0_x from (select [y, x] from tab2)) t on t.__qdb_outer_ref__0_x = t1.x) t1",
                "select t1.x, t.y from tab1 t1, lateral (select y from tab2 where x = t1.x) t",
                modelOf("tab1").col("x", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("y", ColumnType.INT)
        );
    }

    @Test
    public void testLateralJoinUnsupportedRightJoin() throws Exception {
        assertSyntaxError(
                "select * from tab1 t1 right join lateral (select * from tab2) t on t.x = t1.x",
                33,
                "LATERAL is only supported with INNER, LEFT, or CROSS joins",
                modelOf("tab1").col("x", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testLatestByDeprecatedKeepWhereOutside() throws SqlException {
        assertQuery(
                "select-choose a, b from (select [a, b] from x latest by b where b = 'PEHN' and a < 22 and test_match())",
                "select * from x latest by b where b = 'PEHN' and a < 22 and test_match()",
                modelOf("x").col("a", ColumnType.INT).col("b", ColumnType.STRING)
        );
    }

    @Test
    public void testLatestByDeprecatedMultipleColumns() throws SqlException {
        assertQuery(
                "select-group-by ts, market_type, avg(bid_price) avg from (select [ts, market_type, bid_price] from market_updates timestamp (ts) latest by ts,market_type) sample by 1s",
                "select ts, market_type, avg(bid_price) FROM market_updates LATEST BY ts, market_type SAMPLE BY 1s ALIGN TO FIRST OBSERVATION",
                modelOf("market_updates").timestamp("ts").col("market_type", ColumnType.SYMBOL).col("bid_price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testLatestByDeprecatedNonSelectedColumn() throws Exception {
        assertQuery(
                "select-choose x, y from (select-choose [x, y] x, y from (select [x, y, z] from tab t2 latest by z where x > 100) t2 where y > 0) t1",
                "select x, y from (select x, y from tab t2 latest by z where x > 100) t1 where y > 0",
                modelOf("tab").col("x", ColumnType.INT).col("y", ColumnType.INT).col("z", ColumnType.STRING)
        );
    }

    @Test
    public void testLatestByDeprecatedSyntax() throws Exception {
        assertSyntaxError(
                "select * from tab latest by x, ",
                30,
                "literal expected"
        );
    }

    @Test
    public void testLatestByDeprecatedSyntax2() throws Exception {
        assertSyntaxError(
                "select * from tab latest by",
                27,
                "literal expected"
        );
    }

    @Test
    public void testLatestByDeprecatedSyntax3() throws Exception {
        assertSyntaxError(
                "select * from tab latest by x+1",
                29,
                "unexpected token [+]"
        );
    }

    @Test
    public void testLatestByDeprecatedWithOuterFilter() throws SqlException {
        assertQuery(
                "select-choose time, uuid from (select-choose [time, uuid] time, uuid from (select [time, uuid] from positions timestamp (time) latest by uuid where time < '2021-05-11T14:00') where uuid = '006cb7c6-e0d5-3fea-87f2-83cf4a75bc28')",
                "(positions latest by uuid where time < '2021-05-11T14:00') where uuid = '006cb7c6-e0d5-3fea-87f2-83cf4a75bc28'",
                modelOf("positions").timestamp("time").col("uuid", ColumnType.SYMBOL)

        );
    }

    @Test
    public void testLatestByMultipleColumns() throws SqlException {
        assertQuery(
                "select-group-by ts, market_type, avg(bid_price) avg from (select [ts, market_type, bid_price, country] from market_updates latest on ts partition by market_type,country) sample by 1s",
                "select ts, market_type, avg(bid_price) FROM market_updates latest on ts partition by market_type, country sample by 1s align to first observation",
                modelOf("market_updates").timestamp("ts").col("market_type", ColumnType.SYMBOL).col("country", ColumnType.SYMBOL).col("bid_price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testLatestByNoWhere() throws SqlException {
        assertQuery(
                "select-choose ts, a from (select [ts, a] from x latest on ts partition by a)",
                "select * from x latest on ts partition by a",
                modelOf("x").timestamp("ts").col("a", ColumnType.STRING)
        );
    }

    @Test
    public void testLatestByNonSelectedColumn() throws Exception {
        assertQuery(
                "select-choose x, y from (select-choose [x, y] x, y from (select [x, y, z] from tab t2 where x > 100 latest on ts partition by z) t2 where y > 0) t1",
                "select x, y from (select x, y from tab t2 where x > 100 latest on ts partition by z) t1 where y > 0",
                modelOf("tab").timestamp("ts").col("x", ColumnType.INT).col("y", ColumnType.INT).col("z", ColumnType.STRING)
        );
    }

    @Test
    public void testLatestByOnDesignatedTimestampWithSubQuery() throws SqlException {
        assertQuery(
                "select-choose ts, x, y, z from (select [ts, x, y, z] from (select-choose [ts, x, y, z] ts, x, y, z from (select [ts, x, y, z] from tab timestamp (ts)) order by ts) _xQdbA1 latest on ts partition by z)",
                "select * from (tab order by ts) latest on ts partition by z",
                modelOf("tab").timestamp("ts").col("x", ColumnType.INT).col("y", ColumnType.INT).col("z", ColumnType.STRING)
        );
    }

    @Test
    public void testLatestByOnNonDesignatedTimestampWithSubQuery() throws SqlException {
        assertQuery(
                "select-choose ts, another_ts, x, y, z from (select [ts, another_ts, x, y, z] from (select-choose [ts, another_ts, x, y, z] ts, another_ts, x, y, z from (select [ts, another_ts, x, y, z] from tab timestamp (ts)) order by another_ts) _xQdbA1 latest on another_ts partition by z)",
                "(tab order by another_ts) latest on another_ts partition by z",
                modelOf("tab").timestamp("ts").col("another_ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT).col("y", ColumnType.INT).col("z", ColumnType.STRING)
        );
    }

    @Test
    public void testLatestBySansSelect() throws Exception {
        assertQuery(
                "select-choose ts, x from (select-choose [ts, x] ts, x from (select [ts, x] from t1 latest by x))",
                "(t1 latest by x)",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );
    }

    @Test
    public void testLatestBySyntax() throws Exception {
        assertSyntaxError(
                "select * from tab latest",
                18,
                "'by' expected"
        );
    }

    @Test
    public void testLatestBySyntax2() throws Exception {
        assertSyntaxError(
                "select * from tab latest on ts, ",
                30,
                "'partition' expected"
        );
    }

    @Test
    public void testLatestBySyntax3() throws Exception {
        assertSyntaxError(
                "select * from tab latest on",
                27,
                "literal expected"
        );
    }

    @Test
    public void testLatestBySyntax4() throws Exception {
        assertSyntaxError(
                "select * from tab latest on ts+1",
                30,
                "'partition' expected"
        );
    }

    @Test
    public void testLatestBySyntax5() throws Exception {
        assertSyntaxError(
                "select * from tab latest on ts partition",
                40,
                "'by' expected"
        );
    }

    @Test
    public void testLatestBySyntax6() throws Exception {
        assertSyntaxError(
                "select * from tab latest on ts partition by",
                43,
                "literal expected"
        );
    }

    @Test
    public void testLatestBySyntax7() throws Exception {
        assertSyntaxError(
                "select * from tab latest on ts partition by x,",
                46,
                "literal expected"
        );
    }

    @Test
    public void testLatestBySyntax8() throws Exception {
        assertSyntaxError(
                "select * from tab latest on ts partition by x+1",
                45,
                "unexpected token [+]"
        );
    }

    @Test
    public void testLatestBySyntax9() throws Exception {
        assertSyntaxError(
                "select * from tab latest on ts partition by x where y > 0",
                46,
                "unexpected where clause after 'latest on'"
        );
    }

    @Test
    public void testLatestByWhereInside() throws SqlException {
        assertQuery(
                "select-choose ts, a, b from (select [ts, a, b] from x where b = 'PEHN' and a < 22 and test_match() latest on ts partition by b)",
                "select * from x where b = 'PEHN' and a < 22 and test_match() latest on ts partition by b",
                modelOf("x").timestamp("ts").col("a", ColumnType.INT).col("b", ColumnType.STRING)
        );
    }

    @Test
    public void testLatestByWithFilterAndSubQuery() throws SqlException {
        assertQuery(
                "select-choose x, ts from (select [x, ts, z] from (select-choose [x, ts, z] ts, x, y, z from (select [x, ts, z] from tab timestamp (ts) where x > 0) order by ts) _xQdbA1 latest on ts partition by z)",
                "select x, ts from (tab order by ts) where x > 0 latest on ts partition by z",
                modelOf("tab").timestamp("ts").col("x", ColumnType.INT).col("y", ColumnType.INT).col("z", ColumnType.STRING)
        );
    }

    @Test
    public void testLatestByWithOuterFilter() throws SqlException {
        assertQuery(
                "select-choose time, uuid from (select-choose [time, uuid] time, uuid from (select [time, uuid] from positions where time < '2021-05-11T14:00' latest on time partition by uuid) where uuid = '006cb7c6-e0d5-3fea-87f2-83cf4a75bc28')",
                "(positions where time < '2021-05-11T14:00' latest on time partition by uuid) where uuid = '006cb7c6-e0d5-3fea-87f2-83cf4a75bc28'",
                modelOf("positions").timestamp("time").col("uuid", ColumnType.SYMBOL)

        );
    }

    @Test
    public void testLeftOuterJoin() throws Exception {
        assertQueryWithOuterJoinType(
                "select-choose a.x x from (select [x] from a a #OUTER_JOIN_TYPE join select [x] from b on b.x = a.x) a",
                "select a.x from a a #OUTER_JOIN_TYPE join b on b.x = a.x",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testLeftOuterJoinSlaveOnlyPredicateInOnPreserved() throws Exception {
        // Regression: when a LEFT OUTER ON clause contains a predicate whose
        // both sides reference only the slave table (e.g. y.a = y.b), the
        // join optimiser used to drop the predicate silently. With it dropped,
        // y.id=1 would match both y(1,1,1) AND y(1,1,2). The predicate must
        // be preserved as an outer-join post predicate so that y(1,1,2) is
        // excluded.
        assertMemoryLeak(() -> {
            execute("create table x (id int)");
            execute("insert into x values (1), (2)");
            execute("create table y (id int, a int, b int)");
            execute("insert into y values (1, 1, 1), (1, 1, 2)");
            assertQuery("select x.id, y.id, y.a, y.b from x left join y on x.id = y.id and y.a = y.b order by x.id")
                    .noLeakCheck()
                    .returns("""
                            id\tid1\ta\tb
                            1\t1\t1\t1
                            2\tnull\tnull\tnull
                            """);
        });
    }

    @Test
    public void testLexerReset() throws Exception {
        assertMemoryLeak(() -> {
            for (int i = 0; i < 10; i++) {
                try {
                    select(
                            """
                                    select\s
                                    -- ltod(Date)
                                    count()\s
                                    -- from acc
                                    from acc(Date) sample by 1d
                                    -- where x = 10
                                    """
                    ).close();
                    Assert.fail();
                } catch (SqlException e) {
                    // we now allow column reference from SQL although column access will fail
                    TestUtils.assertEquals("unknown function name: acc(LONG)", e.getFlyweightMessage());
                }
            }
        });
    }

    @Test
    public void testLimitSansSelect() throws SqlException {
        assertQuery(
                "select-choose ts, x from (select-choose [ts, x] ts, x from (select [ts, x] from t1) limit 5)",
                "(t1 limit 5)",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );
    }

    @Test
    public void testLineCommentAtEnd() throws Exception {
        assertQuery(
                "select-choose x, a from (select-choose [x, a] x, a from (select [x, a] from x where a > 1 and x > 1)) 'b a'",
                "(x where a > 1) 'b a' where x > 1\n--this is comment",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .col("a", ColumnType.INT)
        );
    }

    @Test
    public void testLineCommentAtMiddle() throws Exception {
        assertQuery(
                "select-choose x, a from (select-choose [x, a] x, a from (select [x, a] from x where a > 1 and x > 1)) 'b a'",
                """
                        (x where a > 1)\s
                         -- this is a comment\s
                        'b a' where x > 1""",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .col("a", ColumnType.INT)
        );
    }

    @Test
    public void testLineCommentAtStart() throws Exception {
        assertQuery(
                "select-choose x, a from (select-choose [x, a] x, a from (select [x, a] from x where a > 1 and x > 1)) 'b a'",
                "-- hello, this is a comment\n (x where a > 1) 'b a' where x > 1",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .col("a", ColumnType.INT)
        );
    }

    @Test
    public void testLiteralIsNotNull() throws Exception {
        assertQuery(
                "select-choose tab1.ts ts, tab1.x x, tab2.y y from (select [ts, x] from tab1 timestamp (ts) join select [y] from tab2 on tab2.y = tab1.x where x != null)",
                "tab1 join tab2 on tab1.x = tab2.y where tab1.x is not null",
                modelOf("tab1").timestamp("ts").col("x", ColumnType.INT),
                modelOf("tab2").col("y", ColumnType.INT)
        );
    }

    @Test
    public void testLiteralIsNull() throws Exception {
        assertQuery(
                "select-choose tab1.ts ts, tab1.x x, tab2.y y from (select [ts, x] from tab1 timestamp (ts) join select [y] from tab2 on tab2.y = tab1.x where x = null)",
                "tab1 join tab2 on tab1.x = tab2.y where tab1.x is null",
                modelOf("tab1").timestamp("ts").col("x", ColumnType.INT),
                modelOf("tab2").col("y", ColumnType.INT)
        );
    }

    @Test
    public void testMissingArgument() throws Exception {
        assertSyntaxError(
                "select x from tab where not (x != 1 and)",
                36,
                "too few arguments for 'and' [found=1,expected=2]",
                modelOf("tab").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testMissingExpressionInOrderByThrowsCorrectErrorMessage() throws Exception {
        assertSyntaxError("SELECT a,b,c FROM t1 ORDER BY col1,,col2;", 35,
                "literal or expression expected"
        );

        assertSyntaxError(
                """
                        SELECT  a,
                          CASE\s
                            WHEN col10 > '3975' THEN col7\s
                            WHEN col5 < '4045' FILL -3754167527262084558\s
                          END
                        FROM t1\s
                        ORDER BY col1,,col2;""", 77,
                "'then' expected"
        );

        // the same statement with THEN in place of the stray FILL
        assertSyntaxError(
                """
                        SELECT  a,
                          CASE\s
                            WHEN col10 > '3975' THEN col7\s
                            WHEN col5 < '4045' THEN -3754167527262084558\s
                          END
                        FROM t1\s
                        ORDER BY col1,,col2;""", 133,
                "literal or expression expected"
        );
    }

    @Test
    public void testMissingTable() throws Exception {
        assertSyntaxError(
                "select a from",
                13,
                "table name or sub-query expected"
        );
    }

    @Test
    public void testMissingTableInSubQuery() throws Exception {
        assertSyntaxError(
                "with x as (select a from) x",
                25,
                "table name or sub-query expected",
                modelOf("tab").col("b", ColumnType.INT)
        );
    }

    @Test
    public void testMissingWhere() throws Exception {
        assertMemoryLeak(() -> {
            try {
                select("select id, x + 10, x from tab id ~ 'HBRO'").close();
                Assert.fail("Exception expected");
            } catch (SqlException e) {
                Assert.assertEquals(33, e.getPosition());
            }
        });
    }

    @Test
    public void testMixedFieldsSubQuery() throws Exception {
        assertQuery(
                "select-choose x, y from (select-virtual [x, z + x y] x, z + x y from (select [x, z] from tab t2 where x > 100 latest on ts partition by x) t2 where y > 0) t1",
                "select x, y from (select x,z + x y from tab t2 where x > 100 latest on ts partition by x) t1 where y > 0",
                modelOf("tab").timestamp("ts").col("x", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testMostRecentWhereClause() throws Exception {
        assertQuery(
                "select-virtual x, sum + 25 ohoh from (select-group-by [a + b * c x, sum(z) sum] a + b * c x, sum(z) sum from (select [a, c, b, z, x, y] from zyzy where a in (x, y) and b = 10 latest on ts partition by x))",
                "select a+b*c x, sum(z)+25 ohoh from zyzy where a in (x,y) and b = 10 latest on ts partition by x",
                modelOf("zyzy")
                        .timestamp("ts")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
        );
    }

    @Test
    public void testMoveOrderByFlat() throws Exception {
        assertQuery(
                "select-choose transaction_id from (select-virtual [transactionid::varchar::bigint transaction_id, pg_catalog.age(transactionid) age] transactionid::varchar::bigint transaction_id, pg_catalog.age(transactionid) age from (select [transactionid] from pg_catalog.pg_locks() L where transactionid != null) L order by age desc limit 1)",
                """
                        select L.transactionid::varchar::bigint as transaction_id
                        from pg_catalog.pg_locks L
                        where L.transactionid is not null
                        order by pg_catalog.age(L.transactionid) desc
                        limit 1"""
        );
    }

    @Test
    public void testMoveOrderByFlatInUnion() throws Exception {
        assertQuery(
                // "age" column should not be included in the final selection list
                // we also expect limit to be moved to the outer query
                "select-choose locktype, database, relation, page, tuple, virtualxid, transactionid, classid, objid, objsubid, virtualtransaction, pid, mode, granted, fastpath, waitstart from (select-virtual [locktype, database, relation, page, tuple, virtualxid, transactionid, classid, objid, objsubid, virtualtransaction, pid, mode, granted, fastpath, waitstart, pg_catalog.age(transactionid) age] locktype, database, relation, page, tuple, virtualxid, transactionid, classid, objid, objsubid, virtualtransaction, pid, mode, granted, fastpath, waitstart, pg_catalog.age(transactionid) age from (select-choose [locktype, database, relation, page, tuple, virtualxid, transactionid, classid, objid, objsubid, virtualtransaction, pid, mode, granted, fastpath, waitstart] locktype, database, relation, page, tuple, virtualxid, transactionid, classid, objid, objsubid, virtualtransaction, pid, mode, granted, fastpath, waitstart from (select [locktype, database, relation, page, tuple, virtualxid, transactionid, classid, objid, objsubid, virtualtransaction, pid, mode, granted, fastpath, waitstart] from pg_catalog.pg_locks() l1) l1 union all select-choose [locktype, database, relation, page, tuple, virtualxid, transactionid, classid, objid, objsubid, virtualtransaction, pid, mode, granted, fastpath, waitstart] locktype, database, relation, page, tuple, virtualxid, transactionid, classid, objid, objsubid, virtualtransaction, pid, mode, granted, fastpath, waitstart from (select [locktype, database, relation, page, tuple, virtualxid, transactionid, classid, objid, objsubid, virtualtransaction, pid, mode, granted, fastpath, waitstart] from pg_catalog.pg_locks() L where transactionid != null) L) order by age desc limit 1)",
                """
                        select * from pg_catalog.pg_locks l1 \
                        union all \
                        select *
                        from pg_catalog.pg_locks L
                        where L.transactionid is not null
                        order by pg_catalog.age(transactionid) desc
                        limit 1"""
        );
    }

    @Test
    public void testMoveOrderByFlatWildcard() throws Exception {
        assertQuery(
                // "age" column should not be included in the final selection list
                "select-choose" +
                        " locktype," +
                        " database," +
                        " relation," +
                        " page," +
                        " tuple," +
                        " virtualxid," +
                        " transactionid," +
                        " classid," +
                        " objid," +
                        " objsubid," +
                        " virtualtransaction," +
                        " pid," +
                        " mode," +
                        " granted," +
                        " fastpath," +
                        " waitstart " +
                        "from (" +
                        "select-virtual" +
                        " [locktype," +
                        " database," +
                        " relation," +
                        " page," +
                        " tuple," +
                        " virtualxid," +
                        " transactionid," +
                        " classid," +
                        " objid," +
                        " objsubid," +
                        " virtualtransaction," +
                        " pid," +
                        " mode," +
                        " granted," +
                        " fastpath," +
                        " waitstart," +
                        " pg_catalog.age(transactionid) age]" +
                        " locktype," +
                        " database," +
                        " relation," +
                        " page," +
                        " tuple," +
                        " virtualxid," +
                        " transactionid," +
                        " classid," +
                        " objid," +
                        " objsubid," +
                        " virtualtransaction," +
                        " pid," +
                        " mode," +
                        " granted," +
                        " fastpath," +
                        " waitstart," +
                        " pg_catalog.age(transactionid) age " +
                        "from (select [locktype, database, relation, page, tuple, virtualxid, transactionid, classid, objid, objsubid, virtualtransaction, pid, mode, granted, fastpath, waitstart] from pg_catalog.pg_locks() L where transactionid != null) L" +
                        " order by age desc limit 1" +
                        ")",
                """
                        select *
                        from pg_catalog.pg_locks L
                        where L.transactionid is not null
                        order by pg_catalog.age(L.transactionid) desc
                        limit 1"""
        );
    }

    @Test
    public void testMoveOrderBySubQuery() throws Exception {
        assertQuery(
                "select-virtual transaction_id + 1 column from (select-choose [transaction_id] transaction_id from (select-virtual [transactionid::varchar::bigint transaction_id, pg_catalog.age(transactionid) age] transactionid::varchar::bigint transaction_id, pg_catalog.age(transactionid) age from (select [transactionid] from pg_catalog.pg_locks() L where transactionid != null) L order by age desc limit 1))",
                """
                        select transaction_id + 1 from (select L.transactionid::varchar::bigint as transaction_id
                        from pg_catalog.pg_locks L
                        where L.transactionid is not null
                        order by pg_catalog.age(L.transactionid) desc
                        limit 1)"""
        );
    }

    @Test
    public void testMultipleExpressions() throws Exception {
        assertQuery(
                "select-virtual x, sum + 25 ohoh from (select-group-by [a + b * c x, sum(z) sum] a + b * c x, sum(z) sum from (select [a, c, b, z] from zyzy))",
                "select a+b*c x, sum(z)+25 ohoh from zyzy",
                modelOf("zyzy")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
        );
    }

    @Test
    public void testNestedCast() throws SqlException {
        assertQuery(
                "select-virtual ((1 + x) / 2)::int::timestamp ts from (select [x] from long_sequence(1000))",
                "select cast(cast((1 + x) / 2 as int) as timestamp) ts from long_sequence(1000)",
                modelOf("ts").col("ts", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testNestedJoinReorder() throws Exception {
        assertQuery(
                "select-choose x.orderId orderId, x.productId productId, y.orderId orderId1, y.customerId customerId, y.customerId1 customerId1, y.orderId1 orderId11, y.productId productId1, y.supplier supplier, y.productId1 productId11, y.supplier1 supplier1 from (select [orderId, productId] from (select-choose [orders.orderId orderId, products.productId productId] orders.orderId orderId, products.productId productId from (select [orderId, customerId] from orders join (select [orderId, productId] from orderDetails d where productId = orderId) d on d.orderId = orders.customerId join select [customerId] from customers on customers.customerId = orders.customerId join select [productId, supplier] from products on products.productId = d.productId join select [supplier] from suppliers on suppliers.supplier = products.supplier where orderId = customerId)) x cross join select [orderId, customerId, customerId1, orderId1, productId, supplier, productId1, supplier1] from (select-choose [orders.orderId orderId, orders.customerId customerId, customers.customerId customerId1, d.orderId orderId1, d.productId productId, suppliers.supplier supplier, products.productId productId1, products.supplier supplier1] orders.orderId orderId, orders.customerId customerId, customers.customerId customerId1, d.orderId orderId1, d.productId productId, suppliers.supplier supplier, products.productId productId1, products.supplier supplier1 from (select [orderId, customerId] from orders join select [customerId] from customers on customers.customerId = orders.customerId join (select [orderId, productId] from orderDetails d where orderId = productId) d on d.productId = orders.orderId join select [supplier] from suppliers on suppliers.supplier = orders.orderId join select [productId, supplier] from products on products.productId = orders.orderId and products.supplier = suppliers.supplier)) y) x",
                "with x as (select orders.orderId, products.productId from " +
                        "orders" +
                        " join orderDetails d on d.orderId = orders.orderId and d.orderId = customers.customerId" +
                        " join customers on orders.customerId = customers.customerId" +
                        " join products on d.productId = products.productId" +
                        " join suppliers on products.supplier = suppliers.supplier" +
                        " where d.productId = d.orderId), " +
                        " y as (" +
                        "orders" +
                        " join customers on orders.customerId = customers.customerId" +
                        " join orderDetails d on d.orderId = orders.orderId and orders.orderId = products.productId" +
                        " join suppliers on products.supplier = suppliers.supplier" +
                        " join products on d.productId = products.productId and orders.orderId = products.productId" +
                        " where orders.orderId = suppliers.supplier)" +
                        " select * from x cross join y",
                modelOf("orders").col("orderId", ColumnType.INT).col("customerId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orderDetails").col("orderId", ColumnType.INT).col("productId", ColumnType.INT),
                modelOf("products").col("productId", ColumnType.INT).col("supplier", ColumnType.INT),
                modelOf("suppliers").col("supplier", ColumnType.INT),
                modelOf("shippers").col("shipper", ColumnType.INT)
        );
    }

    @Test
    public void testNestedSubQueryParseErrorIsPositioned() throws Exception {
        // A parse error inside a sub-query nested two lambda levels deep throws from a parseExpr
        // frame whose scope-stack bottom was raised by the enclosing lambdas. The error-unwind path
        // used to restore that stale bottom over an already-cleared stack and leak an internal
        // "Tried to set bottom beyond the top of the stack" IllegalStateException, masking the real
        // positioned error. The user must still see the original syntax error.
        assertSyntaxError(
                "select * from x where a in " +
                        "(select a from x where a in " +
                        "(select a from x where b > ))",
                80,
                "too few arguments for '>'",
                modelOf("x").col("a", ColumnType.SYMBOL).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testNestedWindowFrameParseErrorIsPositioned() throws Exception {
        // The window-expression sibling of testNestedSubQueryParseErrorIsPositioned. A parse error in
        // a window frame bound, nested inside a lambda sub-query, unwinds through parseWindowExpr's
        // finally, which restores the op/paramCount/argStackDepth bottoms raised by the enclosing
        // lambda. Without the clamp those restores ran over the already-cleared stacks and leaked an
        // internal "Tried to set bottom beyond the top of the stack" IllegalStateException, masking
        // the real positioned error. The user must still see the original syntax error.
        assertSyntaxError(
                "select * from t where a in " +
                        "(select sum(a) over (order by y rows between (a + ) preceding and current row) from t)",
                75,
                "too few arguments for '+'",
                modelOf("t").col("a", ColumnType.INT).col("y", ColumnType.LONG)
        );
    }

    @Test
    public void testNonAggFunctionWithAggFunctionSampleBy() throws SqlException {
        assertQuery(
                "select-virtual day(ts) day, isin, last from (select-group-by [ts, isin, last(start_price) last] ts, isin, last(start_price) last from (select [ts, isin, start_price] from xetra timestamp (ts) where isin = 'DE000A0KRJS4') sample by 1d)",
                "select day(ts), isin, last(start_price) from xetra where isin='DE000A0KRJS4' sample by 1d align to first observation",
                modelOf("xetra")
                        .timestamp("ts")
                        .col("isin", ColumnType.SYMBOL)
                        .col("start_price", ColumnType.DOUBLE)
        );

        assertQuery(
                "select-choose day, isin, last from (select-virtual [day(ts) day, isin, last, ts] day(ts) day, isin, last, ts from (select-choose [ts, isin, last] ts, isin, last from (select-group-by [timestamp_floor_utc('1d', ts, null, '00:00', null) ts, isin, last(start_price) last] isin, last(start_price) last, timestamp_floor_utc('1d', ts, null, '00:00', null) ts from (select [ts, isin, start_price] from xetra timestamp (ts) where isin = 'DE000A0KRJS4' stride 1d))) order by ts)",
                "select day(ts), isin, last(start_price) from xetra where isin='DE000A0KRJS4' sample by 1d",
                modelOf("xetra")
                        .timestamp("ts")
                        .col("isin", ColumnType.SYMBOL)
                        .col("start_price", ColumnType.DOUBLE)
        );

        assertQuery(
                "select-choose day, isin, last from (select-virtual [day(ts) day, isin, last, ts] day(ts) day, isin, last, ts from (select-choose [ts, isin, last] ts, isin, last from (select-group-by [timestamp_floor_utc('1d', ts, null, '00:00', null) ts, isin, last(start_price) last] isin, last(start_price) last, timestamp_floor_utc('1d', ts, null, '00:00', null) ts from (select [ts, isin, start_price] from xetra timestamp (ts) where isin = 'DE000A0KRJS4' stride 1d))) order by ts)",
                "select day(ts), isin, last(start_price) from xetra where isin='DE000A0KRJS4' sample by 1d align to calendar",
                modelOf("xetra")
                        .timestamp("ts")
                        .col("isin", ColumnType.SYMBOL)
                        .col("start_price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testNonWindowFunctionInWindowContext() throws Exception {
        assertQuery("select nsum(price) over (partition by symbol) from trades")
                .ddl("create table trades " +
                        "(" +
                        " price double," +
                        " symbol symbol," +
                        " ts timestamp" +
                        ") timestamp(ts) partition by day")
                .fails(7, "non-window function called in window context");
    }

    @Test
    public void testNoopGroupBy() throws SqlException {
        assertQuery(
                "select-group-by sym, avg(bid) avgBid from (select [sym, bid] from x timestamp (ts) where sym in ('AA', 'BB'))",
                "select sym, avg(bid) avgBid from x where sym in ('AA', 'BB' ) group by sym",
                modelOf("x")
                        .col("sym", ColumnType.SYMBOL)
                        .col("bid", ColumnType.INT)
                        .col("ask", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testNoopGroupByAfterFrom() throws Exception {
        assertQuery(
                "select-group-by sym, avg(bid) avgBid from (select [sym, bid] from x timestamp (ts))",
                "select sym, avg(bid) avgBid from x group by sym",
                modelOf("x")
                        .col("sym", ColumnType.SYMBOL)
                        .col("bid", ColumnType.INT)
                        .col("ask", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testNoopGroupByFailureWhenMissingColumn() throws Exception {
        assertQuery("select sym, avg(bid) avgBid from x where sym in ('AA', 'BB' ) group by ")
                .ddl("""
                        create table x (
                            sym symbol,
                            bid int,
                            ask int
                        )""")
                .fails(71, "literal expected");
    }

    /*
        Tests bug in 'NOT' parsing (see https://github.com/questdb/questdb/pull/4441)
        Previously, "NOT" part in "NOT [SET OPERATION]" construct was parsed slightly differently from the regular "NOT" operator meaning that the compiled output varied depending on whether 'NOT' was capitalized.
        This test checks that regardless of the capitalization the query model uses an internal representation of the token and doesn't take it directly from the input query (note that expected model representation always has "not" in lowercase)
     */
    @Test
    public void testNotInTimestamp() throws Exception {
        assertQuery(
                "select-choose timestamp from (select [timestamp] from trades where not(timestamp in '2015-01-02'))",
                "SELECT * FROM trades WHERE timestamp NOT IN '2015-01-02'",
                modelOf("trades").col("timestamp", ColumnType.TIMESTAMP)
        );
        assertQuery(
                "select-choose timestamp from (select [timestamp] from trades where not(timestamp in '2015-01-02'))",
                "select * from trades where timestamp not in '2015-01-02'",
                modelOf("trades").col("timestamp", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testNotMoveWhereIntoDistinct() throws SqlException {
        assertQuery(
                "select-choose a from (select-choose [a] a from (select-group-by [a] a, count() count from (select [a] from tab where a = 10)))",
                "(select distinct a from tab) where a = 10",
                modelOf("tab").col("a", ColumnType.INT)
        );
    }

    @Test
    public void testNullChecks() throws SqlException {
        // the dangling select parses into a tokenless sub-query conjunct; it is
        // retained in the model (and rejected later by filter compilation) instead
        // of being silently dropped from the WHERE clause
        assertQuery(
                "select-choose a from (select [a, time] from x timestamp (time) where time in ('2020-08-01T17:00:00.305314Z', '2020-09-20T17:00:00.312334Z') and (select-choose x from (select [x] from long_sequence(1))))",
                """
                        SELECT\s
                        a
                        FROM x WHERE b = 'H' AND time in('2020-08-01T17:00:00.305314Z' , '2020-09-20T17:00:00.312334Z')
                        select * from long_sequence(1)""",
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.SYMBOL)
                        .timestamp("time")
        );
    }

    @Test
    public void testOfOrderByOnMultipleColumnsWhenColumnIsMissing() throws Exception {
        assertQuery(
                "select-choose z from (select-choose [y z, x] y z, x from (select [y, x] from tab) order by z desc, x)",
                "select y z  from tab order by z desc, x",
                modelOf("tab")
                        .col("x", ColumnType.DOUBLE)
                        .col("y", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testOneWindowColumn() throws Exception {
        assertQuery(
                "select-window a, b, f(c) f over (partition by b order by ts) from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts) from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testOneWindowColumnAndLimit() throws Exception {
        assertQuery(
                "select-window a, b, f(c) f over (partition by b order by ts) " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts))) limit 200",
                "select a,b, f(c) over (partition by b order by ts) from xyz limit 200",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testOneWindowColumnPrefixed() throws Exception {
        // Single-table: qualified "z.b" resolves to bare "b", no rename needed.
        assertQuery(
                "select-window a, b, row_number() row_number over (partition by b order by ts) from (select-choose [a, b, ts] a, b, ts from (select [a, b, ts] from xyz z timestamp (ts)) z) z",
                "select a,b, row_number() over (partition by z.b order by z.ts) from xyz z",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testOptimiseNotAnd() throws SqlException {
        assertQuery(
                "select-choose a, b from (select [a, b] from tab where a != b or b != a)",
                "select a, b from tab where not (a = b and b = a)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOptimiseNotEqual() throws SqlException {
        assertQuery(
                "select-choose a, b from (select [a, b] from tab where a != b)",
                "select a, b from tab where not (a = b)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOptimiseNotGreater() throws SqlException {
        assertQuery(
                "select-choose a, b from (select [a, b] from tab where a <= b)",
                "select a, b from tab where not (a > b)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOptimiseNotGreaterOrEqual() throws SqlException {
        assertQuery(
                "select-choose a, b from (select [a, b] from tab where a < b)",
                "select a, b from tab where not (a >= b)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOptimiseNotInUnionAll() throws SqlException {
        // optimiseBooleanNot must descend into the union branch so that NOT(a > b)
        // is rewritten to (a <= b) on BOTH sides of the union.
        assertQuery(
                "select-choose a, b from (select [a, b] from t1 where a <= b) " +
                        "union all " +
                        "select-choose a, b from (select [a, b] from t2 where a <= b)",
                "select a, b from t1 where not (a > b) " +
                        "union all " +
                        "select a, b from t2 where not (a > b)",
                modelOf("t1")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT),
                modelOf("t2")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOptimiseNotLess() throws SqlException {
        assertQuery(
                "select-choose a, b from (select [a, b] from tab where a >= b)",
                "select a, b from tab where not (a < b)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOptimiseNotLessOrEqual() throws SqlException {
        assertQuery(
                "select-choose a, b from (select [a, b] from tab where a > b)",
                "select a, b from tab where not (a <= b)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOptimiseNotLiteral() throws SqlException {
        assertQuery(
                "select-choose a, b from (select [a, b] from tab where not(a))",
                "select a, b from tab where not (a)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOptimiseNotLiteralOr() throws SqlException {
        assertQuery(
                "select-choose a, b from (select [a, b] from tab where not(a) and b != a)",
                "select a, b from tab where not (a or b = a)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOptimiseNotNotEqual() throws SqlException {
        assertQuery(
                "select-choose a, b from (select [a, b] from tab where a = b)",
                "select a, b from tab where not (a != b)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOptimiseNotNotNotEqual() throws SqlException {
        assertQuery(
                "select-choose a, b from (select [a, b] from tab where a != b)",
                "select a, b from tab where not(not (a != b))",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOptimiseNotOr() throws SqlException {
        assertQuery(
                "select-choose a, b from (select [a, b] from tab where a != b and b != a)",
                "select a, b from tab where not (a = b or b = a)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOptimiseNotOrLiterals() throws SqlException {
        assertQuery(
                "select-choose a, b from (select [a, b] from tab where not(a) and not(b))",
                "select a, b from tab where not (a or b)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOptionalSelect() throws Exception {
        assertQuery(
                "select-choose ts, x from (select [ts, x] from tab t2 where x > 100 latest on ts partition by x) t2",
                "tab t2 where x > 100 latest on ts partition by x",
                modelOf("tab").timestamp("ts").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testOrderBy1() throws Exception {
        assertQuery(
                "select-choose x, y from (select-choose [x, y, z] x, y, z from (select [x, y, z] from tab) order by x, y, z)",
                "select x,y from tab order by x,y,z",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByAmbiguousColumn() throws Exception {
        assertSyntaxError(
                "select tab1.x from tab1 join tab2 on (x) order by y",
                50,
                "Ambiguous",
                modelOf("tab1").col("x", ColumnType.INT).col("y", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByGroupByCol() throws SqlException {
        assertQuery(
                "select-group-by a, sum(b) b from (select [a, b] from tab) order by b",
                "select a, sum(b) b from tab order by b",
                modelOf("tab").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByGroupByCol2() throws SqlException {
        assertQuery(
                "select-group-by a, sum(b) b from (select [a, b] from tab) order by a",
                "select a, sum(b) b from tab order by a",
                modelOf("tab").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByGroupByColPrefixed() throws SqlException {
        assertQuery(
                "select-group-by a, sum(b) b from (select [a, b] from tab) order by a",
                "select a, sum(b) b from tab order by tab.a",
                modelOf("tab").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByGroupByColWithAliasDifferentToColumnName() throws SqlException {
        assertQuery(
                "select-group-by a, max(b) x from (select [a, b] from tab) order by x",
                "select a, max(b) x from tab order by x",
                modelOf("tab").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByIssue1() throws SqlException {
        assertQuery(
                "select-virtual to_date(timestamp) t from (select [timestamp] from blocks.csv) order by t",
                "select to_date(timestamp) t from 'blocks.csv' order by t",
                modelOf("blocks.csv").col("timestamp", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testOrderByOnAliasedColumn() throws SqlException {
        assertQuery(
                "select-choose y from (select [y] from tab) order by y",
                "select y from tab order by tab.y",
                modelOf("tab")
                        .col("x", ColumnType.DOUBLE)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByOnExpression() throws SqlException {
        assertQuery(
                "select-virtual y + x z from (select [x, y] from tab) order by z",
                "select y+x z from tab order by z",
                modelOf("tab")
                        .col("x", ColumnType.DOUBLE)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByOnJoinSubQuery() throws SqlException {
        assertQuery(
                "select-choose a.x x, b.y y, b.s s from (select [x, z] from (select-choose [x, z] x, z from (select [x, z] from tab1 where x = 'Z')) a join select [y, s, z] from (select-choose [y, s, z] x, y, z, s from (select [y, s, z] from tab2 where s ~ 'K')) b on b.z = a.z) a order by s",
                "select a.x, b.y, b.s from (select x,z from tab1 where x = 'Z' order by x) a join (tab2 where s ~ 'K') b on a.z=b.z order by b.s",
                modelOf("tab1")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.INT),
                modelOf("tab2")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
                        .col("s", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByOnJoinSubQuery2() throws SqlException {
        assertQuery(
                "select-choose a.x x, b.y y from (select [x, z] from (select-choose [x, z] x, z from (select-choose [x, z, p] x, z, p from (select [x, z, p] from tab1 where x = 'Z') order by p)) a join select [y, z] from (select-choose [y, z] x, y, z, s from (select [y, z, s] from tab2 where s ~ 'K')) b on b.z = a.z) a",
                "select a.x, b.y from (select x,z from tab1 where x = 'Z' order by p) a join (tab2 where s ~ 'K') b on a.z=b.z",
                modelOf("tab1")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.INT)
                        .col("p", ColumnType.INT),
                modelOf("tab2")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
                        .col("s", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByOnJoinSubQuery3() throws SqlException {
        assertQuery(
                "select-choose a.x x, b.y y from " +
                        "(select [x] from " +
                        "(select-choose [x, z] x, z from " +
                        "(select [x, z] from tab1 where x = 'Z') order by z) a " +
                        "asof join select [y, z] from " +
                        "(select-choose [y, z, s] y, z, s from (select [y, z, s] from tab2 where s ~ 'K') order by s) b " +
                        "post-join-where a.x = b.z) a",
                //select-choose a.x x, b.y y from (select [x] from (select-choose [x, z] x, z from (select [x, z] from tab1 where x = 'Z') order by z) a asof join select [y, z] from (select-choose [y, s] y, z, s from (select [y, s] from tab2 where s ~ 'K') order by s) b post-join-where a.x = b.z) a
                "select a.x, b.y from (select x,z from tab1 where x = 'Z' order by z) a " +
                        "asof join (select y,z,s from tab2 where s ~ 'K' order by s) b where a.x = b.z",
                modelOf("tab1")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.INT),
                modelOf("tab2")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
                        .col("s", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByOnJoinTableReference() throws SqlException {
        assertQuery(
                "select-choose a.x x, b.y y, b.s s from (select [x, z] from tab1 a join select [y, s, z] from tab2 b on b.z = a.z) a order by s",
                "select a.x, b.y, b.s from tab1 a join tab2 b on a.z = b.z order by b.s",
                modelOf("tab1")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.INT),
                modelOf("tab2")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
                        .col("s", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByOnMultipleColumns() throws SqlException {
        assertQuery(
                "select-choose y z, x from (select [y, x] from tab) order by z desc, x",
                "select y z, x from tab order by z desc, x",
                modelOf("tab")
                        .col("x", ColumnType.DOUBLE)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByOnNonSelectedColumn() throws Exception {
        assertQuery(
                "select-choose y from (select-choose [y, x] y, x from (select [y, x] from tab) order by x)",
                "select y from tab order by x",
                modelOf("tab")
                        .col("y", ColumnType.DOUBLE)
                        .col("x", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testOrderByOnNonSelectedColumn2() throws Exception {
        assertQuery(
                "select-virtual 2 * y + x column, 3 / x xx from (select [x, y] from tab) order by xx",
                "select 2*y+x, 3/x xx from tab order by xx",
                modelOf("tab")
                        .col("x", ColumnType.DOUBLE)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByOnOuterResult() throws SqlException {
        assertQuery(
                "select-virtual x, sum1 + sum z from (select-group-by [x, sum(3 / x) sum, sum(2 * y + x) sum1] x, sum(3 / x) sum, sum(2 * y + x) sum1 from (select [x, y] from tab)) order by z",
                "select x, sum(2*y+x) + sum(3/x) z from tab order by z asc",
                modelOf("tab")
                        .col("x", ColumnType.DOUBLE)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByOnSelectedAlias() throws SqlException {
        assertQuery(
                "select-choose y z from (select [y] from tab) order by z",
                "select y z from tab order by z",
                modelOf("tab")
                        .col("x", ColumnType.DOUBLE)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testOrderByPosition() throws Exception {
        assertQuery(
                "select-choose x, y from (select [x, y] from tab) order by y, x",
                "select x,y from tab order by 2,1",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByPositionColumnAliases() throws Exception {
        assertQuery(
                "select-choose x c1, y c2 from (select [x, y] from tab) order by c2, c1",
                "select x c1, y c2 from tab order by 2,1",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByPositionCorrupt() throws Exception {
        assertSyntaxError(
                "tab order by 3a, 1",
                13,
                "Invalid column: 3a",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByPositionNoSelect() throws Exception {
        assertQuery(
                "select-choose x, y, z from (select [x, y, z] from tab) order by z desc, x",
                "tab order by 3 desc,1",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByPositionOutOfRange1() throws Exception {
        assertSyntaxError(
                "tab order by 0, 1",
                13,
                "order column position is out of range",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)

        );
    }

    @Test
    public void testOrderByPositionOutOfRange2() throws Exception {
        assertSyntaxError(
                "tab order by 2, 4",
                16,
                "order column position is out of range",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)

        );
    }

    @Test
    public void testOrderByPositionWithAggregateColumn() throws Exception {
        assertQuery(
                "select-group-by x, y, count() count from (select [x, y] from tab) order by count, y, x",
                "select x, y, count() from tab order by 3,2,1",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByPositionWithColumnAliasesAndAggregateColumn() throws Exception {
        assertQuery(
                "select-group-by x c1, y c2, count() c3 from (select [x, y] from tab) order by c3, c2, c1",
                "select x c1, y c2, count() c3 from tab order by 3,2,1",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByPositionWithColumnAliasesAndVirtualColumn() throws Exception {
        assertQuery(
                "select-virtual c1, c2, c1 + c2 c3 from (select-choose [x c1, y c2] x c1, y c2 from (select [x, y] from tab)) order by c3, c2, c1",
                "select x c1, y c2, x+y c3 from tab order by 3,2,1",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByPositionWithVirtualColumn() throws Exception {
        assertQuery(
                "select-virtual x, y, x + y column from (select [x, y] from tab) order by column, y, x",
                "select x, y, x+y from tab order by 3,2,1",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByPropagation() throws SqlException {
        assertQuery(
                "select-choose id, customName, name, email, country_name, country_code, city, region, emoji_flag, latitude, longitude, isNotReal, notRealType from (select-choose [C.contactId id, contactlist.customName customName, contactlist.name name, contactlist.email email, contactlist.country_name country_name, contactlist.country_code country_code, contactlist.city city, contactlist.region region, contactlist.emoji_flag emoji_flag, contactlist.latitude latitude, contactlist.longitude longitude, contactlist.isNotReal isNotReal, contactlist.notRealType notRealType, timestamp] C.contactId id, contactlist.customName customName, contactlist.name name, contactlist.email email, contactlist.country_name country_name, contactlist.country_code country_code, contactlist.city city, contactlist.region region, contactlist.emoji_flag emoji_flag, contactlist.latitude latitude, contactlist.longitude longitude, contactlist.isNotReal isNotReal, contactlist.notRealType notRealType, timestamp from (select [contactId] from (select-choose [contactId] contactId from (select-group-by [contactId] contactId, count() count from (select-choose [contactId, groupId] contactId, groupId, timestamp from (select [contactId, groupId] from contact_events latest on timestamp partition by contactId) where groupId = 'qIqlX6qESMtTQXikQA46') eventlist) eventlist except select-choose [_id contactId] _id contactId from (select-choose [_id, notRealType] _id, customName, name, email, country_name, country_code, city, region, emoji_flag, latitude, longitude, isNotReal, notRealType, timestamp from (select [_id, notRealType] from contacts latest on timestamp partition by _id) where notRealType = 'bot') contactlist) C join select [customName, name, email, country_name, country_code, city, region, emoji_flag, latitude, longitude, isNotReal, notRealType, timestamp, _id] from (select-choose [customName, name, email, country_name, country_code, city, region, emoji_flag, latitude, longitude, isNotReal, notRealType, timestamp, _id] _id, customName, name, email, country_name, country_code, city, region, emoji_flag, latitude, longitude, isNotReal, notRealType, timestamp from (select [customName, name, email, country_name, country_code, city, region, emoji_flag, latitude, longitude, isNotReal, notRealType, timestamp, _id] from contacts latest on timestamp partition by _id) order by timestamp) contactlist on contactlist._id = C.contactId) C order by timestamp desc)",
                """
                        WITH\s
                        contactlist AS (SELECT * FROM contacts LATEST ON timestamp PARTITION BY _id ORDER BY timestamp),
                        eventlist AS (SELECT * FROM contact_events LATEST ON timestamp PARTITION BY contactId ORDER BY timestamp),
                        C AS (
                            SELECT DISTINCT contactId FROM eventlist WHERE groupId = 'qIqlX6qESMtTQXikQA46'
                            EXCEPT
                            SELECT _id as contactId FROM contactlist WHERE notRealType = 'bot'
                        )
                          SELECT\s
                            C.contactId as id,\s
                            contactlist.customName,
                            contactlist.name,
                            contactlist.email,
                            contactlist.country_name,
                            contactlist.country_code,
                            contactlist.city,
                            contactlist.region,
                            contactlist.emoji_flag,
                            contactlist.latitude,
                            contactlist.longitude,
                            contactlist.isNotReal,
                            contactlist.notRealType
                          FROM C\s
                          JOIN contactlist ON contactlist._id = C.contactId
                          ORDER BY timestamp DESC
                        """,
                modelOf("contacts")
                        .col("_id", ColumnType.SYMBOL)
                        .col("customName", ColumnType.STRING)
                        .col("name", ColumnType.SYMBOL)
                        .col("email", ColumnType.STRING)
                        .col("country_name", ColumnType.SYMBOL)
                        .col("country_code", ColumnType.SYMBOL)
                        .col("city", ColumnType.SYMBOL)
                        .col("region", ColumnType.SYMBOL)
                        .col("emoji_flag", ColumnType.STRING)
                        .col("latitude", ColumnType.DOUBLE)
                        .col("longitude", ColumnType.DOUBLE)
                        .col("isNotReal", ColumnType.SYMBOL)
                        .col("notRealType", ColumnType.SYMBOL)
                        .timestamp(),
                modelOf("contact_events")
                        .col("contactId", ColumnType.SYMBOL)
                        .col("groupId", ColumnType.SYMBOL)
                        .timestamp()
        );
    }

    @Test
    public void testOrderByWithColumnAliasesAndAggregateColumn() throws Exception {
        assertQuery(
                "select-group-by x c1, y c2, count() c3 from (select [x, y] from tab) order by c3, c2, c1",
                "select x c1, y c2, count() c3 from tab order by c3,c2,c1",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByWithColumnAliasesAndVirtualColumn() throws Exception {
        assertQuery(
                "select-virtual c1, c2, c1 + c2 c3 from (select-choose [x c1, y c2] x c1, y c2 from (select [x, y] from tab)) order by c3, c2, c1",
                "select x c1, y c2, x+y c3 from tab order by c3,c2,c1",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOrderByWithLatestBy() throws Exception {
        assertQuery(
                "select-choose id, vendor, pickup_datetime from (select [id, vendor, pickup_datetime] from trips where pickup_datetime < '2009-01-01T00:02:19.000000Z' latest on pickup_datetime partition by vendor_id) order by pickup_datetime",
                """
                        SELECT * FROM trips
                        WHERE pickup_datetime < '2009-01-01T00:02:19.000000Z'
                        latest on pickup_datetime partition by vendor_id
                        ORDER BY pickup_datetime""",
                modelOf("trips")
                        .col("id", ColumnType.INT)
                        .col("vendor", ColumnType.SYMBOL)
                        .timestamp("pickup_datetime")
        );
    }

    @Test
    public void testOrderByWithLatestByDeprecated() throws Exception {
        assertQuery(
                "select-choose id, vendor, pickup_datetime from (select [id, vendor, pickup_datetime] from trips timestamp (pickup_datetime) latest by vendor_id where pickup_datetime < '2009-01-01T00:02:19.000000Z') order by pickup_datetime",
                """
                        SELECT * FROM trips
                        latest by vendor_id
                        WHERE pickup_datetime < '2009-01-01T00:02:19.000000Z'
                        ORDER BY pickup_datetime""",
                modelOf("trips")
                        .col("id", ColumnType.INT)
                        .col("vendor", ColumnType.SYMBOL)
                        .timestamp("pickup_datetime")
        );
    }

    @Test
    public void testOrderByWithSampleBy() throws SqlException {
        assertQuery(
                "select-group-by a, sum(b) sum from (select-choose [a, b, t] a, b, t from (select [a, b, t] from tab) order by t) timestamp (t) sample by 2m order by a",
                "select a, sum(b) from (tab order by t) timestamp(t) sample by 2m align to first observation order by a",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose a, sum from (select-group-by [a, sum(b) sum, timestamp_floor_utc('2m', t, null, '00:00', null) t] a, sum(b) sum, timestamp_floor_utc('2m', t, null, '00:00', null) t from (select-choose [a, b, t] a, b, t from (select [a, b, t] from tab) order by t) timestamp (t) order by a)",
                "select a, sum(b) from (tab order by t) timestamp(t) sample by 2m order by a",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose a, sum from (select-group-by [a, sum(b) sum, timestamp_floor_utc('2m', t, null, '00:00', null) t] a, sum(b) sum, timestamp_floor_utc('2m', t, null, '00:00', null) t from (select-choose [a, b, t] a, b, t from (select [a, b, t] from tab) order by t) timestamp (t) order by a)",
                "select a, sum(b) from (tab order by t) timestamp(t) sample by 2m align to calendar order by a",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose a, sum from (select-group-by [a, sum(b) sum, timestamp_floor_utc('2m', t, null, '00:00', 'Europe/Paris') t] a, sum(b) sum, timestamp_floor_utc('2m', t, null, '00:00', 'Europe/Paris') t from (select-choose [a, b, t] a, b, t from (select [a, b, t] from tab) order by t) timestamp (t) order by a)",
                "select a, sum(b) from (tab order by t) timestamp(t) sample by 2m align to calendar time zone 'Europe/Paris' order by a",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose a, sum from (select-group-by [a, sum(b) sum, timestamp_floor_utc('2m', t, null, '00:00', 'Europe/Paris') t] a, sum(b) sum, timestamp_floor_utc('2m', t, null, '00:00', 'Europe/Paris') t from (select-choose [a, b, t] a, b, t from (select [a, b, t] from tab) order by t) timestamp (t) order by a desc)",
                "select a, sum(b) from (tab order by t) timestamp(t) sample by 2m align to calendar time zone 'Europe/Paris' order by 1 desc",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose a10, sum from (select-group-by [10 * a a10, sum(b) sum, timestamp_floor_utc('2m', t, null, '00:00', 'Europe/Paris') t] 10 * a a10, sum(b) sum, timestamp_floor_utc('2m', t, null, '00:00', 'Europe/Paris') t from (select-choose [a, b, t] a, b, t from (select [a, b, t] from tab) order by t) timestamp (t) order by a10)",
                "select 10*a as a10, sum(b) from (tab order by t) timestamp(t) sample by 2m align to calendar time zone 'Europe/Paris' order by a10",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose a0, sum from (select-choose [a0, sum] a0, sum, t from (select-group-by [a0, sum(b) sum, timestamp_floor_utc('2m', t, null, '00:00', 'Europe/Paris') t, 10 * a0 column] a0, sum(b) sum, timestamp_floor_utc('2m', t, null, '00:00', 'Europe/Paris') t, 10 * a0 column from (select-choose [a a0, b, t] a a0, b, t from (select-choose [a, b, t] a, b, t from (select [a, b, t] from tab) order by t) timestamp (t)) order by column desc, a0))",
                "select a as a0, sum(b) from (tab order by t) timestamp(t) sample by 2m align to calendar time zone 'Europe/Paris' order by 10*a desc, 1 asc",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testOrderByWithSampleBy2() throws SqlException {
        assertQuery(
                "select-group-by a, sum(b) sum from (select-group-by [a, sum(b) b] a, sum(b) b from (select-choose [a, b, t] a, b, t from (select [a, b, t] from tab) order by t) timestamp (t) sample by 10m) order by a",
                "select a, sum(b) from (select a,sum(b) b from (tab order by t) timestamp(t) sample by 10m align to first observation order by b) order by a",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-group-by a, sum(b) sum from (select-choose [a, b] a, b from (select-group-by [a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t] a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t from (select-choose [a, b, t] a, b, t from (select [a, b, t] from tab) order by t) timestamp (t))) order by a",
                "select a, sum(b) from (select a,sum(b) b from (tab order by t) timestamp(t) sample by 10m order by b) order by a",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-group-by a, sum(b) sum from (select-choose [a, b] a, b from (select-group-by [a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t] a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t from (select-choose [a, b, t] a, b, t from (select [a, b, t] from tab) order by t) timestamp (t))) order by a",
                "select a, sum(b) from (select a,sum(b) b from (tab order by t) timestamp(t) sample by 10m align to calendar order by b) order by a",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testOrderByWithSampleBy3() throws SqlException {
        assertQuery(
                "select-group-by a, sum(b) sum from (select-group-by [a, sum(b) b] a, sum(b) b from (select-choose [a, b, t] a, b, t from (select [a, b, t] from tab timestamp (t)) order by t) sample by 10m) order by a",
                "select a, sum(b) from (select a,sum(b) b from (tab order by t) sample by 10m align to first observation order by b) order by a",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .timestamp("t")
        );

        assertQuery(
                "select-group-by a, sum(b) sum from (select-group-by [a, sum(b) b] a, sum(b) b from (select-choose [a, b, t] a, b, t from (select [a, b, t] from tab timestamp (t)) order by t) sample by 10m align to calendar with offset '00:00') order by a",
                "select a, sum(b) from (select a,sum(b) b from (tab order by t) sample by 10m order by b) order by a",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .timestamp("t")
        );

        assertQuery(
                "select-group-by a, sum(b) sum from (select-group-by [a, sum(b) b] a, sum(b) b from (select-choose [a, b, t] a, b, t from (select [a, b, t] from tab timestamp (t)) order by t) sample by 10m align to calendar with offset '00:00') order by a",
                "select a, sum(b) from (select a,sum(b) b from (tab order by t) sample by 10m align to calendar order by b) order by a",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .timestamp("t")
        );
    }

    @Test
    public void testOrderByWithWildcardAndVirtualColumn() throws Exception {
        assertQuery(
                "select-virtual x, y, x + y c3 from (select [x, y] from tab) order by c3, y, x",
                "select *, x+y c3 from tab order by 3,2,1",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOuterJoin() throws Exception {
        assertQueryWithOuterJoinType(
                "select-choose a.x x from (select [x] from a a #OUTER_JOIN_TYPE join select [x] from b on b.x = a.x) a",
                "select a.x from a a #OUTER_JOIN_TYPE join b on b.x = a.x",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testOuterJoinColumnAlias() throws SqlException {
        final String expectedLeftFull = "select-choose customerId, kk, count from (select-group-by [customerId, kk, count() count] customerId, kk, count() count from (select-choose [c.customerId customerId, o.customerId kk] c.customerId customerId, o.customerId kk from (select [customerId] from customers c #OUTER_JOIN_TYPE join select [customerId] from orders o on o.customerId = c.customerId post-join-where o.customerId = NaN) c) c) limit 10";
        assertQueryWithOuterJoinType(
                expectedLeftFull,
                "select-choose customerId, kk, count from (select-group-by [customerId, kk, count() count] customerId, kk, count() count from (select-choose [c.customerId customerId, o.customerId kk] c.customerId customerId, o.customerId kk from (select [customerId] from customers c right join (select [customerId] from orders o where customerId = NaN) o on o.customerId = c.customerId) c) c) limit 10",
                expectedLeftFull,
                "(select c.customerId, o.customerId kk, count() from customers c" +
                        " #OUTER_JOIN_TYPE join orders o on c.customerId = o.customerId) " +
                        " where kk = NaN limit 10",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testOuterJoinColumnAliasConst() throws SqlException {
        final String expectedLeftFull = "select-choose customerId, kk, count from (select-group-by [customerId, kk, count() count] customerId, kk, count() count " +
                "from (select-choose [c.customerId customerId, o.customerId kk] c.customerId customerId, o.customerId kk " +
                "from (select [customerId] " +
                "from customers c " +
                "#OUTER_JOIN_TYPE join select [customerId] from orders o on o.customerId = c.customerId post-join-where o.customerId = 10) c) c) limit 10";
        assertQueryWithOuterJoinType(
                expectedLeftFull,
                "select-choose customerId, kk, count from (select-group-by [customerId, kk, count() count] customerId, kk, count() count from (select-choose [c.customerId customerId, o.customerId kk] c.customerId customerId, o.customerId kk from (select [customerId] from customers c right join (select [customerId] from orders o where customerId = 10) o on o.customerId = c.customerId) c) c) limit 10",
                expectedLeftFull,
                "(select c.customerId, o.customerId kk, count() " +
                        "from customers c " +
                        "#OUTER_JOIN_TYPE join orders o on c.customerId = o.customerId) " +
                        "where kk = 10 " +
                        "limit 10",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testOuterJoinColumnAliasNull() throws SqlException {
        final String expectedLeftFull = "select-choose customerId, kk, count from (select-group-by [customerId, kk, count() count] customerId, kk, count() count from (select-choose [c.customerId customerId, o.customerId kk] c.customerId customerId, o.customerId kk from (select [customerId] from customers c #OUTER_JOIN_TYPE join select [customerId] from orders o on o.customerId = c.customerId post-join-where o.customerId = null) c) c) limit 10";
        assertQueryWithOuterJoinType(
                expectedLeftFull,
                "select-choose customerId, kk, count from (select-group-by [customerId, kk, count() count] customerId, kk, count() count from (select-choose [c.customerId customerId, o.customerId kk] c.customerId customerId, o.customerId kk from (select [customerId] from customers c right join (select [customerId] from orders o where customerId = null) o on o.customerId = c.customerId) c) c) limit 10",
                expectedLeftFull,
                "(select c.customerId, o.customerId kk, count() from customers c" +
                        " #OUTER_JOIN_TYPE join orders o on c.customerId = o.customerId) " +
                        " where kk = null limit 10",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testOuterJoinRightPredicate() throws SqlException {
        final String expectedLeftFull = "select-choose x, y from (select [x] from l #OUTER_JOIN_TYPE join select [y] from r on r.y = l.x post-join-where y > 0)";
        assertQueryWithOuterJoinType(
                expectedLeftFull,
                "select-choose x, y from (select [x] from l right join (select [y] from r where y > 0) r on r.y = l.x)",
                expectedLeftFull,
                """
                        select x, y
                        from l #OUTER_JOIN_TYPE join r on l.x = r.y
                        where y > 0""",
                modelOf("l").col("x", ColumnType.INT),
                modelOf("r").col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOuterJoinRightPredicate1() throws SqlException {
        final String expectedLeftFull = "select-choose x, y from (select [x] from l #OUTER_JOIN_TYPE join select [y] from r on r.y = l.x post-join-where y > 0 or y > 10)";
        assertQueryWithOuterJoinType(
                expectedLeftFull,
                "select-choose x, y from (select [x] from l right join (select [y] from r where y > 0 or y > 10) r on r.y = l.x)",
                expectedLeftFull,
                """
                        select x, y
                        from l #OUTER_JOIN_TYPE join r on l.x = r.y
                        where y > 0 or y > 10""",
                modelOf("l").col("x", ColumnType.INT),
                modelOf("r").col("y", ColumnType.INT)
        );
    }

    @Test
    public void testOverKeywordAtEndOfExpression() throws Exception {
        final String keywordError = "table and column names that are SQL keywords have to be enclosed in double quotes, such as \"over\"";
        final String[][] queries = {
                // 'over' starts an operand: the literal reaches the keyword check
                {"select x from tab order by over", "27", keywordError},
                {"select x from tab order by OVER", "27", "table and column names that are SQL keywords have to be enclosed in double quotes, such as \"OVER\""},
                {"select x from tab order by over ", "27", keywordError},
                {"select x from tab order by over\n", "27", keywordError},
                {"select x from tab order by over -- comment", "27", keywordError},
                {"select x from tab order by over /* comment */", "27", keywordError},
                {"select x from tab order by over;", "27", keywordError},
                {"select x from tab order by x, over", "30", keywordError},
                {"select x from tab where x > over", "28", keywordError},
                {"select x from tab where x > over ", "28", keywordError},
                {"select x from tab where x > over -- comment", "28", keywordError},
                {"select x from tab where (x > over", "29", keywordError},
                {"select x from tab where x in (1, over", "33", keywordError},
                {"select x from tab group by over", "27", keywordError},
                {"select x from tab limit over", "24", keywordError},
                {"select x from tab a join tab b on a.x = over", "40", keywordError},
                {"select * from (select x from tab order by over", "42", keywordError},
                {"select over", "7", keywordError},
                {"select over ", "7", keywordError},
                {"select x + over", "11", keywordError},
                {"select -over", "8", keywordError},
                {"select abs(over", "11", keywordError},
                // 'over' follows a complete operand: the caller rejects the token
                {"select x from tab order by x over", "29", "unexpected token [over]"},
                {"select x from tab order by x OVER", "29", "unexpected token [OVER]"},
                {"select x from tab order by x over ", "29", "unexpected token [over]"},
                {"select x from tab order by x over\n", "29", "unexpected token [over]"},
                {"select x from tab order by x over -- comment", "29", "unexpected token [over]"},
                {"select x from tab order by x over /* comment */", "29", "unexpected token [over]"},
                {"select x from tab where x > 1 over", "30", "unexpected token [over]"},
                {"select x from tab where x > 1 over ", "30", "unexpected token [over]"},
                {"select x from tab group by x over", "29", "unexpected token [over]"},
                {"select x from tab a join tab b on a.x = b.x over", "44", "unexpected token [over]"},
                {"select x from tab where (x over", "27", "dangling literal"},
        };
        for (String[] query : queries) {
            assertSyntaxError(
                    query[0],
                    Integer.parseInt(query[1]),
                    query[2],
                    modelOf("tab").col("x", ColumnType.INT).col("over", ColumnType.LONG)
            );
        }
    }

    @Test
    public void testOverKeywordBeforeAnotherToken() throws Exception {
        // the error names 'over', not the token after it
        final String keywordError = "table and column names that are SQL keywords have to be enclosed in double quotes, such as \"over\"";
        final String[][] queries = {
                {"select x from tab order by over limit 1", "27", keywordError},
                {"select x from tab order by over desc", "27", keywordError},
                {"select x from tab order by over, x", "27", keywordError},
                {"select x from tab where x > over limit 1", "28", keywordError},
                {"select x from tab where x > over order by x", "28", keywordError},
                {"select over from tab", "7", keywordError},
                {"select x, over from tab", "10", keywordError},
                {"select x from tab order by over(", "27", "Nested window functions are not currently supported."},
                {"select x from tab order by x over (", "29", "Nested window functions' context are not currently supported."},
        };
        for (String[] query : queries) {
            assertSyntaxError(
                    query[0],
                    Integer.parseInt(query[1]),
                    query[2],
                    modelOf("tab").col("x", ColumnType.INT).col("over", ColumnType.LONG)
            );
        }
    }

    @Test
    public void testOverKeywordQuotedAsColumnName() throws Exception {
        assertQuery("select x from tab where x > \"over\" order by \"over\"")
                .ddl("create table tab as (select x::int x, 2 - x \"over\" from long_sequence(3))")
                .returns("""
                        x
                        3
                        2
                        """);
    }

    @Test
    public void testPGCastToDate() throws Exception {
        assertQuery("select '2021-01-26'::date")
                .expectSize()
                .returns("""
                        cast
                        2021-01-26T00:00:00.000Z
                        """);
    }

    @Test
    public void testPGCastToFloat4() throws SqlException {
        assertQuery(
                "select-virtual 123::FLOAT x from (long_sequence(1))",
                "select 123::float4 x"
        );
    }

    @Test
    public void testPGCastToFloat8() throws SqlException {
        assertQuery(
                "select-virtual 123::DOUBLE x from (long_sequence(1))",
                "select 123::float8 x"
        );
    }

    @Test
    @Ignore
    public void testPGColumnListQuery() throws SqlException {
        assertQueryWithOuterJoinType(
                "",
                """
                        SELECT c.oid,
                          n.nspname,
                          c.relname
                        FROM pg_catalog.pg_class c
                             #OUTER_JOIN_TYPE join pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                        WHERE c.relname OPERATOR(pg_catalog.~) E'^(movies\\\\.csv)$'
                          AND pg_catalog.pg_table_is_visible(c.oid)
                        ORDER BY 2, 3;"""
        );
    }

    @Test
    public void testPGTableListQuery() throws SqlException {
        assertQueryWithOuterJoinType(
                "select-virtual Schema, Name, switch(relkind, 'r', 'table', 'v', 'view', 'm', 'materialized view', 'i', 'index', 'S', 'sequence', 's', 'special', 'f', 'foreign table', 'p', 'table', 'I', 'index') Type, pg_catalog.pg_get_userbyid(relowner) Owner from (select-choose [n.nspname Schema, c.relname Name, c.relkind relkind, c.relowner relowner] n.nspname Schema, c.relname Name, c.relkind relkind, c.relowner relowner from (select [relname, relkind, relowner, relnamespace, oid] from pg_catalog.pg_class() c #OUTER_JOIN_TYPE join select [nspname, oid] from pg_catalog.pg_namespace() n on n.oid = c.relnamespace post-join-where n.nspname != 'pg_catalog' and n.nspname != 'information_schema' and n.nspname !~ '^pg_toast' where relkind in ('r', 'p', 'v', 'm', 'S', 'f', '') and pg_catalog.pg_table_is_visible(oid)) c) c order by Schema, Name",
                "select-virtual Schema, Name, switch(relkind, 'r', 'table', 'v', 'view', 'm', 'materialized view', 'i', 'index', 'S', 'sequence', 's', 'special', 'f', 'foreign table', 'p', 'table', 'I', 'index') Type, pg_catalog.pg_get_userbyid(relowner) Owner from (select-choose [n.nspname Schema, c.relname Name, c.relkind relkind, c.relowner relowner] n.nspname Schema, c.relname Name, c.relkind relkind, c.relowner relowner from (select [relname, relkind, relowner, relnamespace, oid] from pg_catalog.pg_class() c right join (select [nspname, oid] from pg_catalog.pg_namespace() n where nspname != 'pg_catalog' and nspname != 'information_schema' and nspname !~ '^pg_toast') n on n.oid = c.relnamespace post-join-where c.relkind in ('r', 'p', 'v', 'm', 'S', 'f', '') and pg_catalog.pg_table_is_visible(c.oid)) c) c order by Schema, Name",
                "select-virtual Schema, Name, switch(relkind, 'r', 'table', 'v', 'view', 'm', 'materialized view', 'i', 'index', 'S', 'sequence', 's', 'special', 'f', 'foreign table', 'p', 'table', 'I', 'index') Type, pg_catalog.pg_get_userbyid(relowner) Owner from (select-choose [n.nspname Schema, c.relname Name, c.relkind relkind, c.relowner relowner] n.nspname Schema, c.relname Name, c.relkind relkind, c.relowner relowner from (select [relname, relkind, relowner, relnamespace, oid] from pg_catalog.pg_class() c #OUTER_JOIN_TYPE join select [nspname, oid] from pg_catalog.pg_namespace() n on n.oid = c.relnamespace post-join-where c.relkind in ('r', 'p', 'v', 'm', 'S', 'f', '') and pg_catalog.pg_table_is_visible(c.oid) and n.nspname != 'pg_catalog' and n.nspname != 'information_schema' and n.nspname !~ '^pg_toast') c) c order by Schema, Name",
                """
                        SELECT n.nspname                              as "Schema",
                               c.relname                              as "Name",
                               CASE c.relkind
                                   WHEN 'r' THEN 'table'
                                   WHEN 'v' THEN 'view'
                                   WHEN 'm' THEN 'materialized view'
                                   WHEN 'i' THEN 'index'
                                   WHEN 'S' THEN 'sequence'
                                   WHEN 's' THEN 'special'
                                   WHEN 'f' THEN 'foreign table'
                                   WHEN 'p' THEN 'table'
                                   WHEN 'I' THEN 'index' END          as "Type",
                               pg_catalog.pg_get_userbyid(c.relowner) as "Owner"
                        FROM pg_catalog.pg_class c
                                 #OUTER_JOIN_TYPE join pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                        WHERE c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f', '')
                          AND n.nspname != 'pg_catalog'
                          AND n.nspname != 'information_schema'
                          AND n.nspname !~ '^pg_toast'
                          AND pg_catalog.pg_table_is_visible(c.oid)
                        ORDER BY 1, 2"""
        );
    }

    @Test
    public void testPartitionByOrderByAcceptsAsc() throws SqlException {
        assertPartitionByOverOrderByAcceptsDirection("asc", "");
    }

    @Test
    public void testPartitionByOrderByAcceptsDefault() throws SqlException {
        assertPartitionByOverOrderByAcceptsDirection("", "");
    }

    @Test
    public void testPartitionByOrderByAcceptsDesc() throws SqlException {
        assertPartitionByOverOrderByAcceptsDirection("desc", " desc");
    }

    @Test
    public void testPgCastRewrite() throws Exception {
        assertQuery(
                "select-virtual t::varchar cast from (select [t] from x)",
                "select t::varchar from x",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testPipeConcatInJoin() throws SqlException {
        assertQuery(
                "select-virtual 1 1, x from (select [x] from tab cross join select [y] from bap post-join-where concat(tab.x, '1') = concat('2', substring(bap.y, 0, 5)))",
                "select 1, x from tab join bap on tab.x || '1' = '2' || substring(bap.y, 0, 5)",
                modelOf("tab").col("x", ColumnType.STRING),
                modelOf("bap").col("y", ColumnType.STRING)
        );
    }

    @Test
    public void testPipeConcatInWhere() throws SqlException {
        assertQuery(
                "select-virtual 1 1, x from (select [x, z, y] from tab where concat(x, '-', y) = z)",
                "select 1, x from tab where x || '-' || y = z",
                modelOf("tab").col("x", ColumnType.STRING)
                        .col("y", ColumnType.STRING)
                        .col("z", ColumnType.STRING)
        );
    }

    @Test
    public void testPipeConcatNested() throws SqlException {
        assertQuery(
                "select-virtual 1 1, x, concat('2', x, '3') concat from (select [x] from tab)",
                "select 1, x, '2' || x || '3' from tab",
                modelOf("tab").col("x", ColumnType.STRING)
        );
    }

    @Test
    public void testPipeConcatNested4() throws SqlException {
        assertQuery(
                "select-virtual 1 1, x, concat('2', x, '3', y) concat from (select [x, y] from tab)",
                "select 1, x, '2' || x || '3' || y from tab",
                modelOf("tab").col("x", ColumnType.STRING).col("y", ColumnType.STRING)
        );
    }

    @Test
    public void testPipeConcatWithFunctionConcatOnLeft() throws SqlException {
        assertQuery(
                "select-virtual 1 1, x, concat('2', (x + 1)::string, '3') concat from (select [x] from tab)",
                "select 1, x, concat('2', cast(x + 1 as string)) || '3' from tab",
                modelOf("tab").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testPipeConcatWithFunctionConcatOnRight() throws SqlException {
        assertQuery(
                "select-virtual 1 1, x, concat('2', (x + 1)::string, '3') concat from (select [x] from tab)",
                "select 1, x, '2' || concat(cast(x + 1 as string), '3') from tab",
                modelOf("tab").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testPipeConcatWithNestedCast() throws SqlException {
        assertQuery(
                "select-virtual 1 1, x, concat('2', (x + 1)::string, '3') concat from (select [x] from tab)",
                "select 1, x, '2' || cast(x + 1 as string) || '3' from tab",
                modelOf("tab").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testPipeConcatWithSingleArgFunctionConcatOnLeft() throws SqlException {
        assertQuery(
                "select-virtual 1 1, x, concat((x + 1)::string, '3') concat from (select [x] from tab)",
                "select 1, x, concat(cast(x + 1 as string)) || '3' from tab",
                modelOf("tab").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testPipeConcatWithSingleArgFunctionConcatOnRight() throws SqlException {
        assertQuery(
                "select-virtual 1 1, x, concat('2', (x + 1)::string) concat from (select [x] from tab)",
                "select 1, x, '2' || concat(cast(x + 1 as string)) from tab",
                modelOf("tab").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testPipeConcatWithSingleArgFunctionConcatOnRightNested() throws SqlException {
        assertQuery(
                "select-virtual 1 1, x, concat('2', (x + 1)::string, '3') concat from (select [x] from tab)",
                "select 1, x, '2' || concat(cast(x + 1 as string)) || '3' from tab",
                modelOf("tab").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testPivotAggregateNameNoParam() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum", 14, "expected aggregate function [col=sum]", getCitiesModel()
        );
    }

    @Test
    public void testPivotAggregateNameParamNoCloseBracket() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population", 17, "unbalanced (", getCitiesModel()
        );
    }

    @Test
    public void testPivotAsSubquery() throws Exception {
        assertQuery(
                "select-virtual '2000' + 1 column from (select-choose 2000, 2010 from (select-group-by [first_not_null(switch(year, 2000, sum(population), null)) 2000, first_not_null(switch(year, 2010, sum(population), null)) 2010] first_not_null(switch(year, 2000, sum(population), null)) 2000, first_not_null(switch(year, 2010, sum(population), null)) 2010 from (select-group-by [sum(population) sum(population), year] year, sum(population) sum(population) from (select [population, year] from cities where year IN (2000, 2010)))))",
                "select '2000' + 1 from (cities PIVOT (sum(population) FOR year IN (2000,2010)))",
                getCitiesModel()
        );
    }

    @Test
    public void testPivotDuplicateAlias() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN (2000 AS y, 2010 AS y))", 62, "duplicate alias in PIVOT IN list: y", getCitiesModel()
        );
    }

    @Test
    public void testPivotDuplicateValue() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN (2000, 2000))", 49, "duplicate value in PIVOT IN list: 2000", getCitiesModel()
        );
    }

    @Test
    public void testPivotDuplicateValueAlias() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN (2000 AS y, 2010 AS y))", 62, "duplicate alias in PIVOT IN list: y", getCitiesModel()
        );
    }

    @Test
    public void testPivotExpectedFor() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) sum_a sum_b for year IN (2000,2010) )", 36, "expected FOR", getCitiesModel()
        );
    }

    @Test
    public void testPivotForColumnExpression() throws Exception {
        assertQuery(
                "select-choose true, false from (select-group-by [first_not_null(switch(year > 2005, true, sum(population), null)) true, first_not_null(switch(year > 2005, false, sum(population), null)) false] first_not_null(switch(year > 2005, true, sum(population), null)) true, first_not_null(switch(year > 2005, false, sum(population), null)) false from (select-group-by [sum(population) sum(population), year > 2005 'year > 2005'] year > 2005 'year > 2005', sum(population) sum(population) from (select [population, year] from cities where year > 2005 IN (true, false))))",
                "cities PIVOT (sum(population) FOR year > 2005 IN (true, false))",
                getCitiesModel()
        );
    }

    @Test
    public void testPivotForColumnUseExpression() throws Exception {
        assertQuery(
                "select-choose true, false from (select-group-by [first_not_null(switch(year in (2000, 2010), true, sum(population), null)) true, first_not_null(switch(year in (2000, 2010), false, sum(population), null)) false] first_not_null(switch(year in (2000, 2010), true, sum(population), null)) true, first_not_null(switch(year in (2000, 2010), false, sum(population), null)) false from (select-group-by [sum(population) sum(population), year in (2000, 2010) 'year in (2000, 2010)'] year in (2000, 2010) 'year in (2000, 2010)', sum(population) sum(population) from (select [population, year] from cities where year in (2000, 2010) IN (true, false))))",
                "cities PIVOT (sum(population) FOR (year IN (2000,2010)) IN (true, false))",
                getCitiesModel()
        );
    }

    @Test
    public void testPivotForColumnWithAggregateFunction() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR sum(year) + 1 IN (2000, 2010))", 44, "aggregate functions are not supported in PIVOT FOR expressions", getCitiesModel()
        );
    }

    @Test
    public void testPivotForMissingCloseParenAfterIn() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN (2000", 47, "')' expected", getCitiesModel()
        );
    }

    @Test
    public void testPivotFull() throws Exception {
        assertQuery(
                "select-choose 2000, 2010 from (select-group-by [first_not_null(switch(year, 2000, sum(population), null)) 2000, first_not_null(switch(year, 2010, sum(population), null)) 2010] first_not_null(switch(year, 2000, sum(population), null)) 2000, first_not_null(switch(year, 2010, sum(population), null)) 2010 from (select-group-by [sum(population) sum(population), year] year, sum(population) sum(population) from (select [population, year] from cities where year IN (2000, 2010))))",
                "cities PIVOT (sum(population) FOR year IN (2000,2010))",
                getCitiesModel()
        );
    }

    @Test
    public void testPivotFullAggregateAndFor() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR)", 33, "expected IN expression", getCitiesModel()
        );
    }

    @Test
    public void testPivotFullAggregateAndForComplete() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR first(year) IN (2000,2010))", 34, "aggregate functions are not supported in PIVOT FOR expressions", getCitiesModel()
        );
    }

    @Test
    public void testPivotFullAggregateAndForWithName() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year)", 38, "'in' expected", getCitiesModel()
        );
    }

    @Test
    public void testPivotFullAggregateAndForWithNameAndIn() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN)", 41, "'(' expected", getCitiesModel()
        );
    }

    @Test
    public void testPivotFullAggregateAndForWithNameAndInOpenBracket() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN (", 43, "'select' or constant expected", getCitiesModel()
        );
    }

    @Test
    public void testPivotFullAggregateAndForWithNameAndInOpenBracketAndValue() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN (2000", 47, "',' or ')' expected", getCitiesModel()
        );
    }

    @Test
    public void testPivotFullAggregateAndForWithNameAndInOpenBracketAndValueAndComma() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN (2000,", 47, "missing constant", getCitiesModel()
        );
    }

    @Test
    public void testPivotFullAggregateAndForWithNameAndPartialIn() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year I)", 39, "'in' expected", getCitiesModel()
        );
    }

    @Test
    public void testPivotFullAggregateCloseBracket() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population))", 29, "expected FOR", getCitiesModel()
        );
    }

    @Test
    public void testPivotFullAggregateCommaAndCloseBracket() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population),)", 30, "missing aggregate function expression", getCitiesModel()
        );
    }

    @Test
    public void testPivotFullAggregateFullAlias() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) as total)", 38, "expected FOR", getCitiesModel()
        );
    }

    @Test
    public void testPivotFullAggregateFullAliasNoAs() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) total)", 35, "expected FOR", getCitiesModel()
        );
    }

    @Test
    public void testPivotFullAggregateNoCloseBracket() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population)", 29, "'FOR' or ',' or ')' expected", getCitiesModel()
        );
    }

    @Test
    public void testPivotFullAggregatePartialAlias() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) as)", 32, "identifier should start with a letter or '_'", getCitiesModel()
        );
    }

    @Test
    public void testPivotGroupByExpressionExpected() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN (2000, 2010) GROUP BY)", 63, "group by expression expected", getCitiesModel()
        );
    }

    @Test
    public void testPivotInListMissingRightParen() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN (2000, 2010", 53, "',' or ')' expected", getCitiesModel()
        );
    }

    @Test
    public void testPivotMissingCloseParen() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN (2000, 2010)", 53, "')' expected", getCitiesModel()
        );
    }

    @Test
    public void testPivotMultipleAggregates() throws Exception {
        assertQuery(
                "select-choose 2000_sum, 2000_avg, 2010_sum, 2010_avg from (select-group-by [first_not_null(switch(year, 2000, sum, null)) 2000_sum, first_not_null(switch(year, 2000, avg, null)) 2000_avg, first_not_null(switch(year, 2010, sum, null)) 2010_sum, first_not_null(switch(year, 2010, avg, null)) 2010_avg] first_not_null(switch(year, 2000, sum, null)) 2000_sum, first_not_null(switch(year, 2000, avg, null)) 2000_avg, first_not_null(switch(year, 2010, sum, null)) 2010_sum, first_not_null(switch(year, 2010, avg, null)) 2010_avg from (select-group-by [sum(population) sum, year, avg(population) avg] year, sum(population) sum, avg(population) avg from (select [population, year] from cities where year IN (2000, 2010))))",
                "cities PIVOT (sum(population) as sum, avg(population) as avg FOR year IN (2000, 2010))",
                getCitiesModel()
        );
    }

    @Test
    public void testPivotMultipleForColumns() throws Exception {
        assertQuery(
                "select-choose 2000_NL, 2000_US, 2010_NL, 2010_US from (select-group-by [first_not_null(case when year = 2000 and (country = 'NL') then sum(population) else null end) 2000_NL, first_not_null(case when year = 2000 and (country = 'US') then sum(population) else null end) 2000_US, first_not_null(case when year = 2010 and (country = 'NL') then sum(population) else null end) 2010_NL, first_not_null(case when year = 2010 and (country = 'US') then sum(population) else null end) 2010_US] first_not_null(case when year = 2000 and (country = 'NL') then sum(population) else null end) 2000_NL, first_not_null(case when year = 2000 and (country = 'US') then sum(population) else null end) 2000_US, first_not_null(case when year = 2010 and (country = 'NL') then sum(population) else null end) 2010_NL, first_not_null(case when year = 2010 and (country = 'US') then sum(population) else null end) 2010_US from (select-group-by [sum(population) sum(population), year, country] year, country, sum(population) sum(population) from (select [population, year, country] from cities where year IN (2000, 2010) and country IN ('NL', 'US'))))",
                "cities PIVOT (sum(population) FOR year IN (2000, 2010) country IN ('NL', 'US'))",
                getCitiesModel()
        );
    }

    @Test
    public void testPivotNoBody() throws Exception {
        assertSyntaxError(
                "cities PIVOT", 12, "'(' expected", getCitiesModel()
        );
    }

    @Test
    public void testPivotOpenBracketNoBody() throws Exception {
        assertSyntaxError(
                "cities PIVOT (", 13, "missing aggregate function expression", getCitiesModel()
        );
    }

    @Test
    public void testPivotPartialAggregateName() throws Exception {
        assertSyntaxError(
                "cities PIVOT (su", 14, "expected aggregate function [col=su]", getCitiesModel()
        );
    }

    @Test
    public void testPivotUnexpectedTokenAfterFor() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN (2000, 2010)", 53, "')' expected", getCitiesModel()
        );
    }

    @Test
    public void testPivotValueAliasDot() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN (2000 .alias))", 48, "'.' is not allowed here", getCitiesModel()
        );
    }

    @Test
    public void testPivotValueAliasKeywordNotQuoted() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN (2000 AS select))", 51, "table and column names that are SQL keywords have to be enclosed in double quotes, such as \"select\"", getCitiesModel()
        );
    }

    @Test
    public void testPivotValueWithAliasNoAs() throws Exception {
        assertQuery(
                "select-choose y2000, y2010 from (select-group-by [first_not_null(switch(year, 2000, sum(population), null)) y2000, first_not_null(switch(year, 2010, sum(population), null)) y2010] first_not_null(switch(year, 2000, sum(population), null)) y2000, first_not_null(switch(year, 2010, sum(population), null)) y2010 from (select-group-by [sum(population) sum(population), year] year, sum(population) sum(population) from (select [population, year] from cities where year IN (2000, 2010))))",
                "cities PIVOT (sum(population) FOR year IN (2000 y2000, 2010 y2010))",
                getCitiesModel()
        );
    }

    @Test
    public void testPivotValueWithAsAlias() throws Exception {
        assertQuery(
                "select-choose y2000, y2010 from (select-group-by [first_not_null(switch(year, 2000, sum(population), null)) y2000, first_not_null(switch(year, 2010, sum(population), null)) y2010] first_not_null(switch(year, 2000, sum(population), null)) y2000, first_not_null(switch(year, 2010, sum(population), null)) y2010 from (select-group-by [sum(population) sum(population), year] year, sum(population) sum(population) from (select [population, year] from cities where year IN (2000, 2010))))",
                "cities PIVOT (sum(population) FOR year IN (2000 AS y2000, 2010 AS y2010))",
                getCitiesModel()
        );
    }

    @Test
    public void testPivotWithAlias() throws Exception {
        assertQuery(
                "select-choose 2000, 2010 from (select-group-by [first_not_null(switch(year, 2000, sum(population), null)) 2000, first_not_null(switch(year, 2010, sum(population), null)) 2010] first_not_null(switch(year, 2000, sum(population), null)) 2000, first_not_null(switch(year, 2010, sum(population), null)) 2010 from (select-group-by [sum(population) sum(population), year] year, sum(population) sum(population) from (select [population, year] from cities where year IN (2000, 2010)))) p",
                "cities PIVOT (sum(population) FOR year IN (2000, 2010)) p",
                getCitiesModel()
        );
    }

    @Test
    public void testPivotWithGroupBy() throws Exception {
        assertQuery(
                "select-choose country, 2000, 2010 from (select-group-by [country, first_not_null(switch(year, 2000, sum(population), null)) 2000, first_not_null(switch(year, 2010, sum(population), null)) 2010] country, first_not_null(switch(year, 2000, sum(population), null)) 2000, first_not_null(switch(year, 2010, sum(population), null)) 2010 from (select-group-by [country, sum(population) sum(population), year] country, year, sum(population) sum(population) from (select [country, population, year] from cities where year IN (2000, 2010))))",
                "cities PIVOT (sum(population) FOR year IN (2000, 2010) GROUP BY country)",
                getCitiesModel()
        );
    }

    @Test
    public void testPivotWithGroupByExpression() throws Exception {
        assertQuery(
                "select-choose concat(country, name), 2000, 2010 from (select-group-by [concat(country, name), first_not_null(switch(year, 2000, sum(population), null)) 2000, first_not_null(switch(year, 2010, sum(population), null)) 2010] concat(country, name), first_not_null(switch(year, 2000, sum(population), null)) 2000, first_not_null(switch(year, 2010, sum(population), null)) 2010 from (select-group-by [concat(country, name) 'concat(country, name)', sum(population) sum(population), year] concat(country, name) 'concat(country, name)', year, sum(population) sum(population) from (select [name, country, population, year] from cities where year IN (2000, 2010))))",
                "cities PIVOT (sum(population) FOR year IN (2000, 2010) GROUP BY concat(country, name))",
                getCitiesModel()
        );
    }

    @Test
    public void testPivotWithGroupByMultipleColumns() throws Exception {
        assertQuery(
                "select-choose country, name, 2000, 2010 from (select-group-by [country, name, first_not_null(switch(year, 2000, sum(population), null)) 2000, first_not_null(switch(year, 2010, sum(population), null)) 2010] country, name, first_not_null(switch(year, 2000, sum(population), null)) 2000, first_not_null(switch(year, 2010, sum(population), null)) 2010 from (select-group-by [country, name, sum(population) sum(population), year] country, name, year, sum(population) sum(population) from (select [country, name, population, year] from cities where year IN (2000, 2010))))",
                "cities PIVOT (sum(population) FOR year IN (2000, 2010) GROUP BY country, name)",
                getCitiesModel()
        );
    }

    @Test
    public void testPivotWithNonAggregateFunction() throws Exception {
        assertSyntaxError(
                "cities PIVOT (now() FOR county IN ('NL', 'US'));", 14, "expected aggregate function [col=now()]", getCitiesModel()
        );
    }

    @Test
    public void testPivotWithNonAggregateFunction2() throws Exception {
        assertSyntaxError(
                "cities PIVOT (FOR county IN ('NL', 'US'));", 14, "expected aggregate function [col=FOR]", getCitiesModel()
        );
    }

    @Test
    public void testPivotWithSubquery() throws Exception {
        assertQuery(
                "select-choose 2000, 2010 from (select-group-by [first_not_null(switch(year, 2000, sum(population), null)) 2000, first_not_null(switch(year, 2010, sum(population), null)) 2010] first_not_null(switch(year, 2000, sum(population), null)) 2000, first_not_null(switch(year, 2010, sum(population), null)) 2010 from (select-group-by [sum(population) sum(population), year] year, sum(population) sum(population) from (select [population, year] from cities where year IN (2000, 2010))))",
                "cities PIVOT (sum(population) FOR year IN (select 2000 union select 2010))",
                getCitiesModel()
        );
    }

    @Test
    public void testPivotWithSubqueryMissing() throws Exception {
        assertSyntaxError(
                "cities PIVOT (sum(population) FOR year IN (select))", 50, "[distinct] column expected", getCitiesModel()
        );
    }

    @Test
    public void testProjectionCanReferenceOwnFunctions2() throws SqlException {
        assertQuery(
                "select-virtual rnd_double_array(2, 0, 0, 2, 10) a from (long_sequence(100))",
                "select rnd_double_array(2, 0, 0, 2, 10) a from long_sequence(100);"
        );
    }

    @Test
    @Ignore("referencing projection in group-by expressions is not yet fully supported in the generator")
    public void testProjectionCanReferenceOwnFunctionsArithmetic() throws SqlException {
        assertQuery(
                "select-group-by rnd_double_array(2,0,0,2,10) a, a + 3 c, sum(a) sum from (long_sequence(100))",
                "select rnd_double_array(2, 0, 0, 2, 10) a, a + 3 c, sum(a) from long_sequence(100);"
        );
    }

    @Test
    public void testProjectionCanReferenceOwnFunctionsGroupByKey() throws SqlException {
        assertQuery(
                "select-group-by rnd_double_array(2, 0, 0, 2, 10) a, a[0][0] c, sum(x) sum from (select [x] from long_sequence(100))",
                "select rnd_double_array(2, 0, 0, 2, 10) a, a[0][0] c, sum(x) from long_sequence(100);"
        );
    }

    @Test
    @Ignore("referencing projection in group-by expressions is not yet fully supported in the generator")
    public void testProjectionCanReferenceOwnFunctionsGroupByValue() throws SqlException {
        assertQuery(
                "select-group-by rnd_double_array(2,0,0,2,10) a, []([](a,0),0) c, sum(a) sum from (long_sequence(100))",
                "select rnd_double_array(2, 0, 0, 2, 10) a, a[0][0] c, sum(a) from long_sequence(100);"
        );
    }

    @Test
    public void testProjectionCanReferenceOwnFunctionsOrderBy() throws SqlException {
        assertQuery(
                "select-virtual rnd_double_array(2, 0, 0, 2, 10) a, a + 3 c from (long_sequence(100)) order by c, a",
                "select rnd_double_array(2, 0, 0, 2, 10) a, a + 3 c from long_sequence(100) order by c, a;"
        );
    }

    @Test
    public void testProjectionCanReferenceOwnFunctionsSampleBy() throws SqlException {
        assertQuery(
                "select-choose c, column, sum" +
                        " from (select-group-by" +
                        " [f(a) c, c + 1 column, sum(b) sum, timestamp_floor_utc('1h', ts, null, '00:00', null) ts]" +
                        " f(a) c, c + 1 column, sum(b) sum, timestamp_floor_utc('1h', ts, null, '00:00', null) ts" +
                        " from (select [a, b, ts] from tab timestamp (ts) stride 1h) order by ts)",
                "select f(a) c, c + 1, sum(b) from tab sample by 1h",
                modelOf("tab")
                        .col("a", ColumnType.encodeArrayType(ColumnType.DOUBLE, 2))
                        .col("b", ColumnType.DOUBLE)
                        .timestamp("ts")
        );
    }

    @Test
    public void testProjectionCanReferenceOwnFunctionsVanilla() throws SqlException {
        assertQuery(
                "select-virtual rnd_double_array(2, 0, 0, 2, 10) a, a[0][0] c from (long_sequence(100))",
                "select rnd_double_array(2, 0, 0, 2, 10) a, a[0][0] c from long_sequence(100);"
        );
    }

    @Test
    public void testProjectionCanReferenceOwnFunctionsWindowFunction() throws SqlException {
        assertQuery(
                "select-window c, lag(c1) lag over () from (select-virtual [f(a) c, c c1] f(a) c, c c1 from (select-choose [a] a, c c1 from (select [a] from tab timestamp (ts)))) order by c",
                "select f(a) c, lag(c) over() from tab order by c",
                modelOf("tab")
                        .col("a", ColumnType.encodeArrayType(ColumnType.DOUBLE, 2))
                        .col("b", ColumnType.DOUBLE)
                        .timestamp("ts")

        );
    }

    @Test
    public void testProjectionWithBothOriginalAndShiftedTimestamp() throws Exception {
        // When projection has BOTH the original timestamp AND a shifted timestamp,
        // the original timestamp should be the designated timestamp, not the shifted one.
        // The ts_offset should NOT be set because the original timestamp is still available.
        assertQuery(
                "select-virtual dateadd('h', -(1), timestamp) ts, timestamp, price from (select [timestamp, price] from trades timestamp (timestamp))",
                "SELECT dateadd('h', -1, timestamp) as ts, timestamp, price FROM trades",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testProjectionWithBothOriginalAndShiftedTimestampReversedOrder() throws Exception {
        // Same as above but with reversed column order - original timestamp should still win
        assertQuery(
                "select-virtual timestamp, dateadd('h', -(1), timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp))",
                "SELECT timestamp, dateadd('h', -1, timestamp) as ts, price FROM trades",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testProjectionWithShiftedTimestampOnly() throws Exception {
        // When projection has ONLY the shifted timestamp (original not selected),
        // ts_offset SHOULD be set for the shifted column
        assertQuery(
                "select-virtual dateadd('h', -(1), timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp)) ts_offset ('h', 1, 0)",
                "SELECT dateadd('h', -1, timestamp) as ts, price FROM trades",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testPublicSchemaRemovalCreateTable() throws SqlException {
        assertModel(
                "create atomic table tab (a INT)",
                "create table public.tab (a int)",
                ExecutionModel.CREATE_TABLE
        );

        assertModel(
                "create atomic table tab (a INT)",
                "create table \"public\".tab (a int)",
                ExecutionModel.CREATE_TABLE
        );

        assertModel(
                "create atomic table tab (a INT)",
                "create table \"public\".\"tab\" (a int)",
                ExecutionModel.CREATE_TABLE
        );

        assertModel(
                "create atomic table tab (a INT)",
                "create table public.\"tab\" (a int)",
                ExecutionModel.CREATE_TABLE
        );

        assertModel(
                "create atomic table public (a INT)",
                "create table public (a int)",
                ExecutionModel.CREATE_TABLE
        );

        assertModel(
                "create atomic table public (a INT)",
                "create table \"public\" (a int)",
                ExecutionModel.CREATE_TABLE
        );
    }

    @Test
    public void testPublicSchemaRemovalCreateTableAsSelect() throws SqlException {
        assertModel(
                "create batch 1000000 table tab as (select-choose * from (src))",
                "create table public.tab as (select * from public.src)",
                ExecutionModel.CREATE_TABLE,
                modelOf("src").col("x", ColumnType.INT)
        );

        assertModel(
                "create batch 1000000 table tab as (select-choose * from (src))",
                "create table \"public\".tab as (select * from \"public\".src)",
                ExecutionModel.CREATE_TABLE,
                modelOf("src").col("x", ColumnType.INT)
        );

        assertModel(
                "create batch 1000000 table tab as (select-choose * from (src))",
                "create table public.\"tab\" as (select * from public.\"src\")",
                ExecutionModel.CREATE_TABLE,
                modelOf("src").col("x", ColumnType.INT)
        );

        assertModel(
                "create batch 1000000 table tab as (select-choose * from (src))",
                "create table \"public\".\"tab\" as (select * from \"public\".\"src\")",
                ExecutionModel.CREATE_TABLE,
                modelOf("src").col("x", ColumnType.INT)
        );

        assertModel(
                "create batch 1000000 table public as (select-choose * from (src))",
                "create table public as (select * from \"public\".\"src\")",
                ExecutionModel.CREATE_TABLE,
                modelOf("src").col("x", ColumnType.INT)
        );

        assertModel(
                "create batch 1000000 table public as (select-choose * from (src))",
                "create table \"public\" as (select * from \"public\".\"src\")",
                ExecutionModel.CREATE_TABLE,
                modelOf("src").col("x", ColumnType.INT)
        );

        assertModel(
                "create batch 1000000 table tab as (select-choose * from (public))",
                "create table public.tab as (select * from public)",
                ExecutionModel.CREATE_TABLE,
                modelOf("public").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testPublicSchemaRemovalInsert() throws Exception {
        assertModel(
                "insert into tab values (1)",
                "insert into public.tab values (1)",
                ExecutionModel.INSERT,
                modelOf("tab")
                        .col("a", ColumnType.INT)
        );

        assertModel(
                "insert into tab values (1)",
                "insert into \"public\".tab values (1)",
                ExecutionModel.INSERT,
                modelOf("tab")
                        .col("a", ColumnType.INT)
        );

        assertModel(
                "insert into tab values (1)",
                "insert into \"public\".\"tab\" values (1)",
                ExecutionModel.INSERT,
                modelOf("tab")
                        .col("a", ColumnType.INT)
        );

        assertModel(
                "insert into tab values (1)",
                "insert into public.\"tab\" values (1)",
                ExecutionModel.INSERT,
                modelOf("tab")
                        .col("a", ColumnType.INT)
        );

        assertModel(
                "insert into public values (1)",
                "insert into public values (1)",
                ExecutionModel.INSERT,
                modelOf("public")
                        .col("a", ColumnType.INT)
        );

        assertSyntaxError(
                "insert into public.",
                19,
                "table name expected"
        );
    }

    @Test
    public void testPublicSchemaRemovalSelect() throws Exception {
        assertQuery(
                "select-choose x from (select [x] from tab)",
                "select x from public.tab",
                modelOf("tab").col("x", ColumnType.INT)
        );

        assertQuery(
                "select-choose x from (select [x] from tab)",
                "select x from \"public\".tab",
                modelOf("tab").col("x", ColumnType.INT)
        );

        assertQuery(
                "select-choose x from (select [x] from tab)",
                "select x from \"public\".\"tab\"",
                modelOf("tab").col("x", ColumnType.INT)
        );

        assertQuery(
                "select-choose x from (select [x] from tab)",
                "select x from public.\"tab\"",
                modelOf("tab").col("x", ColumnType.INT)
        );

        assertQuery(
                "select-choose x from (select [x] from public)",
                "select x from public",
                modelOf("public").col("x", ColumnType.INT)
        );

        assertQuery(
                "select-choose x from (select [x] from public)",
                "select x from \"public\"",
                modelOf("public").col("x", ColumnType.INT)
        );

        assertSyntaxError(
                "select x from public.",
                14,
                "table name expected",
                modelOf("a").col("x", ColumnType.INT).col("y", ColumnType.INT)
        );
    }

    @Test
    public void testPublicSchemaRemovalShowCreateTable() throws Exception {
        assertQuery(
                "show",
                "show create table public.t1",
                modelOf("t1").col("x", ColumnType.INT)
        );

        assertQuery(
                "show",
                "show create table public",
                modelOf("public").col("x", ColumnType.INT)
        );

        assertSyntaxError(
                "show create table public.",
                25,
                "table name expected"
        );

        assertSyntaxError(
                "show create table public",
                18,
                "table does not exist [table=public]"
        );
    }

    @Test
    public void testPushDownTimestampFilterThroughExcept() throws SqlException {
        assertQuery(
                "select-choose ts from (" +
                        /**/ "select-choose [ts1 ts] ts1 ts from (" +
                        /**/   "select [ts1] from t1 timestamp (ts1) where ts1 in '2025-12-01T01;2h'" +
                        /**/ ") except select-choose [ts2 ts] ts2 ts from (" +
                        /**/   "select [ts2] from t2 timestamp (ts2) where ts2 in '2025-12-01T01;2h'" +
                        /**/ ")" +
                        ")",
                "select ts from (select ts1 ts from t1 except select ts2 ts from t2) where ts in '2025-12-01T01;2h'",
                modelOf("t1").timestamp("ts1"),
                modelOf("t2").timestamp("ts2")
        );
    }

    @Test
    public void testPushDownTimestampFilterThroughIntersect() throws SqlException {
        assertQuery(
                "select-choose ts from (" +
                        /**/ "select-choose [ts1 ts] ts1 ts from (" +
                        /**/   "select [ts1] from t1 timestamp (ts1) where ts1 in '2025-12-01T01;2h'" +
                        /**/ ") intersect select-choose [ts2 ts] ts2 ts from (" +
                        /**/   "select [ts2] from t2 timestamp (ts2) where ts2 in '2025-12-01T01;2h'" +
                        /**/ ")" +
                        ")",
                "select ts from (select ts1 ts from t1 intersect select ts2 ts from t2) where ts in '2025-12-01T01;2h'",
                modelOf("t1").timestamp("ts1"),
                modelOf("t2").timestamp("ts2")
        );
    }

    @Test
    public void testPushWhereThroughUnionAll() throws SqlException {
        assertQuery(
                "select-choose sm from (select-group-by [sum(x) sm] sum(x) sm from (select-choose [x] x from (select [x] from t1) union all select-choose [x] x from (select [x] from t2)) where sm = 1)",
                "select * from ( select sum(x) as sm from (select * from t1 union all select * from t2 ) ) where sm = 1",
                modelOf("t1").col("x", ColumnType.INT),
                modelOf("t2").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testQueryExceptQuery() throws SqlException {
        assertQuery(
                "select-choose [a, b, c, x, y, z] a, b, c, x, y, z from (select [a, b, c, x, y, z] from x) except select-choose [a, b, c, x, y, z] a, b, c, x, y, z from (select [a, b, c, x, y, z] from y)",
                "select * from x except select* from y",
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT),
                modelOf("y")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
        );
    }

    @Test
    public void testQueryIntersectQuery() throws SqlException {
        assertQuery(
                "select-choose [a, b, c, x, y, z] a, b, c, x, y, z from (select [a, b, c, x, y, z] from x) intersect select-choose [a, b, c, x, y, z] a, b, c, x, y, z from (select [a, b, c, x, y, z] from y)",
                "select * from x intersect select* from y",
                modelOf("x")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT),
                modelOf("y")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
        );
    }

    @Test
    public void testQuotedTableAliasFollowedByStar() throws Exception {
        assertQuery(
                "select-choose x from (select [x] from long_sequence(1) foo) foo",
                "select foo.* from long_sequence(1) as foo"
        );

        assertQuery(
                "select-choose x from (select [x] from long_sequence(1) foo) foo",
                "select 'foo'.* from long_sequence(1) as foo"
        );

        assertQuery(
                "select-choose x from (select [x] from long_sequence(1) foo) foo",
                "select foo.* from long_sequence(1) as 'foo'"
        );

        assertQuery(
                "select-choose x from (select [x] from long_sequence(1) foo) foo",
                "select 'foo'.* from long_sequence(1) as 'foo'"
        );

        assertQuery(
                "select-choose x from (select [x] from long_sequence(1) foo) foo",
                "select \"foo\".* from long_sequence(1) as \"foo\""
        );

        assertQuery(
                "select-choose x from (select [x] from long_sequence(1) foo) foo",
                "select \"foo\".* from long_sequence(1) as 'foo'"
        );

        assertQuery(
                "select-choose x from (select [x] from long_sequence(1) foo) foo",
                "select 'foo'.* from long_sequence(1) as \"foo\""
        );

        assertQuery(
                "select-choose x from (select [x] from long_sequence(1) foo) foo",
                "select 'foo'.\"*\" from long_sequence(1) as \"foo\""
        );

        assertQuery(
                "select-choose x from (select [x] from long_sequence(1) foo) foo",
                "select 'foo'.'*' from long_sequence(1) as \"foo\""
        );

        assertQuery(
                "select-choose x from (select [x] from long_sequence(1) foo) foo",
                "select \"foo.*\" from long_sequence(1) as \"foo\""
        );

        // the alias itself contains double quotes. should this be allowed at all?
        assertQuery(
                "select-choose x from (select [x] from long_sequence(1) \\\"foo\\\") \\\"foo\\\"",
                "select \\\"foo\\\".* from long_sequence(1) as \\\"foo\\\""
        );
    }

    @Test
    public void testRedundantSelect() throws Exception {
        assertSyntaxError(
                "select x from select (select x from a) timestamp(x)",
                22,
                "query is not expected, did you mean column?",
                modelOf("a").col("x", ColumnType.INT).col("y", ColumnType.INT)
        );
    }

    @Test
    public void testRefreshMatView0() throws Exception {
        assertSyntaxError(
                "refresh",
                7,
                "'materialized' expected"
        );
    }

    @Test
    public void testRefreshMatView1() throws Exception {
        assertSyntaxError(
                "refresh materialized foobar",
                21,
                "'view' expected"
        );
    }

    @Test
    public void testRefreshMatView10() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ts timestamp, v long) timestamp(ts) partition by day WAL;");
            execute("create materialized view x_view with base x as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertQuery("REFRESH MATERIALIZED VIEW 'x_view' RANGE FROM '2020-09-10T20:00:00.000000Z';")
                    .noLeakCheck()
                    .fails(75, "'to' expected");
        });
    }

    @Test
    public void testRefreshMatView11() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ts timestamp, v long) timestamp(ts) partition by day WAL;");
            execute("create materialized view x_view with base x as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertQuery("refresh materialized view 'x_view' range from '2020-09-10T20:00:00.000000Z' to")
                    .noLeakCheck()
                    .fails(78, "TO timestamp expected");
        });
    }

    @Test
    public void testRefreshMatView12() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ts timestamp, v long) timestamp(ts) partition by day WAL;");
            execute("create materialized view x_view with base x as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertQuery("refresh materialized view 'x_view' range from '2020-09-10T20:00:00.000000Z' to 'foobar'")
                    .noLeakCheck()
                    .fails(79, "invalid TO timestamp value");
        });
    }

    @Test
    public void testRefreshMatView13() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ts timestamp, v long) timestamp(ts) partition by day WAL;");
            execute("create materialized view x_view with base x as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertQuery("refresh materialized view 'x_view' range from '2020-09-10T20:00:00.000000Z' to '2020-09-10T19:00:00.000000Z'")
                    .noLeakCheck()
                    .fails(79, "TO timestamp must not be earlier than FROM timestamp");
        });
    }

    @Test
    public void testRefreshMatView2() throws Exception {
        assertSyntaxError(
                "REFRESH MATERIALIZED VIEW",
                25,
                "materialized view name expected"
        );
        assertSyntaxError(
                "REFRESH MATERIALIZED VIEW",
                25,
                "materialized view name expected"
        );
    }

    @Test
    public void testRefreshMatView3() throws Exception {
        assertSyntaxError(
                "REFRESH MATERIALIZED VIEW 'myview'",
                26,
                "materialized view does not exist [view=myview]"
        );
        assertSyntaxError(
                "REFRESH MATERIALIZED VIEW 'myview';",
                26,
                "materialized view does not exist [view=myview]"
        );
    }

    @Test
    public void testRefreshMatView4() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base_table (ts timestamp, v long) timestamp(ts) partition by day WAL;");
            assertQuery("REFRESH MATERIALIZED VIEW base_table")
                    .fails(26, "materialized view name expected, got table name");
        });
    }

    @Test
    public void testRefreshMatView5() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ts timestamp, v long) timestamp(ts) partition by day WAL;");
            execute("create materialized view x_view with base x as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertQuery("REFRESH MATERIALIZED VIEW 'x_view' foobar")
                    .noLeakCheck()
                    .fails(35, "'full', 'incremental', 'range', 'resume' or 'stats' expected");
        });
    }

    @Test
    public void testRefreshMatView6() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ts timestamp, v long) timestamp(ts) partition by day WAL;");
            execute("create materialized view x_view with base x as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertQuery("REFRESH MATERIALIZED VIEW 'x_view' INCREMENTAL foobar")
                    .noLeakCheck()
                    .fails(47, "unexpected token");
        });
    }

    @Test
    public void testRefreshMatView7() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ts timestamp, v long) timestamp(ts) partition by day WAL;");
            execute("create materialized view x_view with base x as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertQuery("REFRESH MATERIALIZED VIEW 'x_view' RANGE;")
                    .noLeakCheck()
                    .fails(40, "'from' expected");
        });
    }

    @Test
    public void testRefreshMatView8() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ts timestamp, v long) timestamp(ts) partition by day WAL;");
            execute("create materialized view x_view with base x as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertQuery("REFRESH MATERIALIZED VIEW 'x_view' RANGE FROM")
                    .noLeakCheck()
                    .fails(45, "FROM timestamp expected");
        });
    }

    @Test
    public void testRefreshMatView9() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ts timestamp, v long) timestamp(ts) partition by day WAL;");
            execute("create materialized view x_view with base x as (select ts, max(v) as max from x sample by 1d) partition by day;");
            assertQuery("REFRESH MATERIALIZED VIEW 'x_view' RANGE FROM foobar;")
                    .noLeakCheck()
                    .fails(46, "invalid FROM timestamp value");
        });
    }

    @Test
    public void testRegexOnFunction() throws SqlException {
        assertQuery(
                "select-choose a from (select-virtual [rnd_str() a] rnd_str() a from (long_sequence(100)) where a ~ '^W')",
                "(select rnd_str() a from long_sequence(100)) where a ~ '^W'"
        );
    }

    @Test
    public void testRewritePgNumeric() throws Exception {
        assertQuery(
                "select-virtual '123.456'::decimal_12_3 cast from (long_sequence(1))",
                "select '123.456'::numeric::decimal(12, 3)"
        );
    }

    @Test
    public void testRewritePgNumericNotCast() throws Exception {
        assertQuery(
                "select-virtual ('123.456' + 1)::decimal_16_5 cast from (long_sequence(1))",
                "select ('123.456' + 1)::decimal(16, 5)"
        );
    }

    @Test
    public void testRewritePgNumericNotDecimal() throws Exception {
        assertQuery(
                "select-virtual '123.456'::numeric::varchar cast from (long_sequence(1))",
                "select '123.456'::numeric::varchar"
        );
    }

    @Test
    public void testRewritePgNumericNotNumeric() throws Exception {
        assertQuery(
                "select-virtual '123.456'::double::decimal_12_3 cast from (long_sequence(1))",
                "select '123.456'::double::decimal(12, 3)"
        );
    }

    @Test
    public void testSampleBy() throws Exception {
        assertQuery(
                "select-group-by x, sum(y) sum from (select [x, y] from tab timestamp (timestamp)) sample by 2m",
                "select x,sum(y) from tab sample by 2m align to first observation",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp()
        );

        assertQuery(
                "select-choose x, sum from (select-group-by [x, sum(y) sum, timestamp_floor_utc('2m', timestamp, null, '00:00', null) timestamp] x, sum(y) sum, timestamp_floor_utc('2m', timestamp, null, '00:00', null) timestamp from (select [x, y, timestamp] from tab timestamp (timestamp) stride 2m) order by timestamp)",
                "select x,sum(y) from tab sample by 2m",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp()
        );

        assertQuery(
                "select-choose x, sum from (select-group-by [x, sum(y) sum, timestamp_floor_utc('2m', timestamp, null, '00:00', null) timestamp] x, sum(y) sum, timestamp_floor_utc('2m', timestamp, null, '00:00', null) timestamp from (select [x, y, timestamp] from tab timestamp (timestamp) stride 2m) order by timestamp)",
                "select x,sum(y) from tab sample by 2m align to calendar",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp()
        );
    }

    @Test
    public void testSampleBy2() throws Exception {
        assertQuery(
                "select-group-by x, sum(y) sum from (select [x, y] from tab timestamp (timestamp)) sample by 2U",
                "select x,sum(y) from tab sample by 2U align to first observation",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp()
        );

        assertQuery(
                "select-choose x, sum from (select-group-by [x, sum(y) sum, timestamp_floor_utc('2U', timestamp, null, '00:00', null) timestamp] x, sum(y) sum, timestamp_floor_utc('2U', timestamp, null, '00:00', null) timestamp from (select [x, y, timestamp] from tab timestamp (timestamp) stride 2U) order by timestamp)",
                "select x,sum(y) from tab sample by 2U",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp()
        );

        assertQuery(
                "select-choose x, sum from (select-group-by [x, sum(y) sum, timestamp_floor_utc('2U', timestamp, null, '00:00', null) timestamp] x, sum(y) sum, timestamp_floor_utc('2U', timestamp, null, '00:00', null) timestamp from (select [x, y, timestamp] from tab timestamp (timestamp) stride 2U) order by timestamp)",
                "select x,sum(y) from tab sample by 2U align to calendar",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp()
        );
    }

    @Test
    public void testSampleByAliasedColumn() throws SqlException {
        assertQuery(
                "select-choose b, sum, k, k k1 from (select-group-by [b, sum(a) sum, k] b, sum(a) sum, k from (select [b, a, k] from x y timestamp (timestamp)) y sample by 3h) y",
                "select b, sum(a), k, k from x y sample by 3h align to first observation",
                modelOf("x")
                        .col("a", ColumnType.DOUBLE)
                        .col("b", ColumnType.SYMBOL)
                        .col("k", ColumnType.TIMESTAMP)
                        .timestamp()
        );

        assertQuery(
                "select-choose b, sum, k, k1 from (select-choose [b, sum, k, k k1, timestamp] b, sum, k, k k1, timestamp from (select-group-by [b, sum(a) sum, k, timestamp_floor_utc('3h', timestamp, null, '00:00', null) timestamp] b, sum(a) sum, k, timestamp_floor_utc('3h', timestamp, null, '00:00', null) timestamp from (select [b, a, k, timestamp] from x y timestamp (timestamp) stride 3h) y) y order by timestamp)",
                "select b, sum(a), k, k from x y sample by 3h",
                modelOf("x")
                        .col("a", ColumnType.DOUBLE)
                        .col("b", ColumnType.SYMBOL)
                        .col("k", ColumnType.TIMESTAMP)
                        .timestamp()
        );

        assertQuery(
                "select-choose b, sum, k, k1 from (select-choose [b, sum, k, k k1, timestamp] b, sum, k, k k1, timestamp from (select-group-by [b, sum(a) sum, k, timestamp_floor_utc('3h', timestamp, null, '00:00', null) timestamp] b, sum(a) sum, k, timestamp_floor_utc('3h', timestamp, null, '00:00', null) timestamp from (select [b, a, k, timestamp] from x y timestamp (timestamp) stride 3h) y) y order by timestamp)",
                "select b, sum(a), k, k from x y sample by 3h align to calendar",
                modelOf("x")
                        .col("a", ColumnType.DOUBLE)
                        .col("b", ColumnType.SYMBOL)
                        .col("k", ColumnType.TIMESTAMP)
                        .timestamp()
        );
    }

    @Test
    public void testSampleByAlreadySelected() throws Exception {
        assertQuery(
                "select-group-by x, sum(y) sum from (select [x, y] from tab timestamp (x)) sample by 2m",
                "select x,sum(y) from tab timestamp(x) sample by 2m align to first observation",
                modelOf("tab")
                        .col("x", ColumnType.TIMESTAMP)
                        .col("y", ColumnType.INT)
        );

        assertQuery(
                "select-group-by timestamp_floor_utc('2m', x, null, '00:00', null) x, sum(y) sum from (select [x, y] from tab timestamp (x) stride 2m) order by x",
                "select x,sum(y) from tab timestamp(x) sample by 2m",
                modelOf("tab")
                        .col("x", ColumnType.TIMESTAMP)
                        .col("y", ColumnType.INT)
        );

        assertQuery(
                "select-group-by timestamp_floor_utc('2m', x, null, '00:00', null) x, sum(y) sum from (select [x, y] from tab timestamp (x) stride 2m) order by x",
                "select x,sum(y) from tab timestamp(x) sample by 2m align to calendar",
                modelOf("tab")
                        .col("x", ColumnType.TIMESTAMP)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testSampleByAltTimestamp() throws Exception {
        assertQuery(
                "select-group-by x, sum(y) sum from (select [x, y] from tab timestamp (t)) sample by 2m",
                "select x,sum(y) from tab timestamp(t) sample by 2m align to first observation",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose x, sum from (select-group-by [x, sum(y) sum, timestamp_floor_utc('2m', t, null, '00:00', null) t] x, sum(y) sum, timestamp_floor_utc('2m', t, null, '00:00', null) t from (select [x, y, t] from tab timestamp (t) stride 2m) order by t)",
                "select x,sum(y) from tab timestamp(t) sample by 2m",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose x, sum from (select-group-by [x, sum(y) sum, timestamp_floor_utc('2m', t, null, '00:00', null) t] x, sum(y) sum, timestamp_floor_utc('2m', t, null, '00:00', null) t from (select [x, y, t] from tab timestamp (t) stride 2m) order by t)",
                "select x,sum(y) from tab timestamp(t) sample by 2m align to calendar",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testSampleByEndingWithSemicolon() throws SqlException {
        assertQuery(
                "select-group-by first(ts) first from (select [ts] from t1) sample by 15m",
                "SELECT first(ts) FROM t1 SAMPLE BY 15m ALIGN TO FIRST OBSERVATION;",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );

        assertQuery(
                "select-group-by first(ts) first from (select [ts] from t1) sample by 15m align to calendar with offset '00:00'",
                "SELECT first(ts) FROM t1 SAMPLE BY 15m",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );

        assertQuery(
                "select-group-by first(ts) first from (select [ts] from t1) sample by 15m align to calendar with offset '00:00'",
                "SELECT first(ts) FROM t1 SAMPLE BY 15m ALIGN TO CALENDAR;",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );
    }

    @Test
    public void testSampleByEndingWithWhitespace() throws SqlException {
        assertQuery(
                "select-group-by first(ts) first from (select [ts] from t1) sample by 15m",
                "SELECT first(ts) FROM t1 SAMPLE BY 15m ALIGN TO FIRST OBSERVATION",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );

        assertQuery(
                "select-group-by first(ts) first from (select [ts] from t1) sample by 15m align to calendar with offset '00:00'",
                "SELECT first(ts) FROM t1 SAMPLE BY 15m",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );

        assertQuery(
                "select-group-by first(ts) first from (select [ts] from t1) sample by 15m align to calendar with offset '00:00'",
                "SELECT first(ts) FROM t1 SAMPLE BY 15m ALIGN TO CALENDAR",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );
    }

    @Test
    public void testSampleByFillList() throws SqlException {
        assertQuery(
                "select-group-by a, sum(b) b from (select [a, b] from tab timestamp (t)) sample by 10m fill(21.1,22,null,98)",
                "select a,sum(b) b from tab timestamp(t) sample by 10m fill(21.1,22,null,98) align to first observation",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose a, b from (select-group-by [a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t] a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t from (select [a, b, t] from tab timestamp (t) fill(21.1,22,null,98) stride 10m) order by t)",
                "select a,sum(b) b from tab timestamp(t) sample by 10m fill(21.1,22,null,98)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose a, b from (select-group-by [a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t] a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t from (select [a, b, t] from tab timestamp (t) fill(21.1,22,null,98) stride 10m) order by t)",
                "select a,sum(b) b from tab timestamp(t) sample by 10m fill(21.1,22,null,98) align to calendar",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testSampleByFillMin() throws SqlException {
        assertQuery(
                "select-group-by a, sum(b) b from (select [a, b] from tab timestamp (t)) sample by 10m fill(mid)",
                "select a,sum(b) b from tab timestamp(t) sample by 10m fill(mid) align to first observation",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose a, b from (select-group-by [a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t] a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t from (select [a, b, t] from tab timestamp (t) fill(mid) stride 10m) order by t)",
                "select a,sum(b) b from tab timestamp(t) sample by 10m fill(mid)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose a, b from (select-group-by [a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t] a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t from (select [a, b, t] from tab timestamp (t) fill(mid) stride 10m) order by t)",
                "select a,sum(b) b from tab timestamp(t) sample by 10m fill(mid) align to calendar",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testSampleByFillMinAsSubQuery() throws SqlException {
        assertQuery(
                "select-choose a, b from (select-group-by [a, sum(b) b] a, sum(b) b from (select [a, b] from tab timestamp (t)) sample by 10m fill(mid))",
                "select * from (select a,sum(b) b from tab timestamp(t) sample by 10m fill(mid) align to first observation)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose a, b from (select-choose [a, b] a, b from (select-group-by [a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t] a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t from (select [a, b, t] from tab timestamp (t) fill(mid) stride 10m) order by t))",
                "select * from (select a,sum(b) b from tab timestamp(t) sample by 10m fill(mid))",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );


        assertQuery(
                "select-choose a, b from (select-choose [a, b] a, b from (select-group-by [a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t] a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t from (select [a, b, t] from tab timestamp (t) fill(mid) stride 10m) order by t))",
                "select * from (select a,sum(b) b from tab timestamp(t) sample by 10m fill(mid) align to calendar)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

    }

    @Test
    public void testSampleByFillMissingCloseBrace() throws Exception {
        assertSyntaxError(
                "select a,sum(b) b from tab timestamp(t) sample by 10m fill (21231.2344",
                70,
                "')' expected",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testSampleByFillMissingOpenBrace() throws Exception {
        assertSyntaxError(
                "select a,sum(b) b from tab timestamp(t) sample by 10m fill 21231.2344",
                59,
                "'(' expected",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testSampleByFillMissingValue() throws Exception {
        assertSyntaxError(
                "select a,sum(b) b from tab timestamp(t) sample by 10m fill () align to first observation",
                60,
                "'none', 'prev', 'mid', 'null' or number expected",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertSyntaxError(
                "select a,sum(b) b from tab timestamp(t) sample by 10m fill ()",
                60,
                "'none', 'prev', 'mid', 'null' or number expected",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertSyntaxError(
                "select a,sum(b) b from tab timestamp(t) sample by 10m fill () align to calendar",
                60,
                "'none', 'prev', 'mid', 'null' or number expected",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testSampleByFillValue() throws SqlException {
        assertQuery(
                "select-group-by a, sum(b) b from (select [a, b] from tab timestamp (t)) sample by 10m fill(21231.2344)",
                "select a,sum(b) b from tab timestamp(t) sample by 10m fill(21231.2344) align to first observation",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose a, b from (select-group-by [a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t] a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t from (select [a, b, t] from tab timestamp (t) fill(21231.2344) stride 10m) order by t)",
                "select a,sum(b) b from tab timestamp(t) sample by 10m fill(21231.2344)",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose a, b from (select-group-by [a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t] a, sum(b) b, timestamp_floor_utc('10m', t, null, '00:00', null) t from (select [a, b, t] from tab timestamp (t) fill(21231.2344) stride 10m) order by t)",
                "select a,sum(b) b from tab timestamp(t) sample by 10m fill(21231.2344) align to calendar",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testSampleByFromToBasicSyntax() throws SqlException {
        assertQuery(
                "select-group-by timestamp_floor_utc('5m', ts, '2018-01-01', '10:00', null) ts, avg(price) avg from (select [ts, price] from tbl timestamp (ts) where ts >= '2018-01-01' and ts < '2019-01-01' from '2018-01-01' to '2019-01-01' offset '10:00' stride 5m) order by ts",
                "select ts, avg(price) from tbl sample by 5m from '2018-01-01' to '2019-01-01' align to calendar with offset '10:00'",
                modelOf("tbl")
                        .timestamp("ts")
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByFromToBasicSyntaxWithRewrite() throws SqlException {
        assertQuery(
                "select-group-by timestamp_floor_utc('5m', ts, '2018-01-01', '00:00', null) ts, avg(price) avg from (select [ts, price] from tbl timestamp (ts) where ts >= '2018-01-01' and ts < '2019-01-01' from '2018-01-01' to '2019-01-01' stride 5m) order by ts",
                "select ts, avg(price) from tbl sample by 5m from '2018-01-01' to '2019-01-01'",
                modelOf("tbl")
                        .timestamp("ts")
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByFromToJustFromOnItsOwn() throws SqlException {
        assertQuery(
                "select-group-by timestamp_floor_utc('5m', ts, '2018-01-01', '10:00', null) ts, avg(price) avg from (select [ts, price] from tbl timestamp (ts) where ts >= '2018-01-01' from '2018-01-01' offset '10:00' stride 5m) order by ts",
                "select ts, avg(price) from tbl sample by 5m from '2018-01-01' align to calendar with offset '10:00'",
                modelOf("tbl")
                        .timestamp("ts")
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByFromToJustFromOnItsOwnWithRewrite() throws SqlException {
        assertQuery(
                "select-group-by timestamp_floor_utc('5m', ts, '2018', '00:00', null) ts, avg(price) avg from (select [ts, price] from tbl timestamp (ts) where ts >= '2018' from '2018' stride 5m) order by ts",
                "select ts, avg(price) from tbl sample by 5m from '2018'",
                modelOf("tbl")
                        .timestamp("ts")
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByFromToWithAlignToFirstObservation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tbl (ts TIMESTAMP, price DOUBLE)");
            assertQuery("select ts, avg(price) from tbl sample by 5m from '2018' align to first observation")
                    .fails(82, "incompatible");
        });
    }

    @Test
    public void testSampleByIncorrectPlacement() throws Exception {
        assertSyntaxError(
                "select a, sum(b) from ((tab order by t) timestamp(t) sample by 10m align to first observation order by t) order by a",
                63,
                "at least one aggregation function must be present",
                modelOf("tab")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("t", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testSampleByInvalidColumn() throws Exception {
        assertSyntaxError(
                "select x,sum(y) from tab timestamp(z) sample by 2m align to first observation",
                35,
                "Invalid column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp()
        );

        assertSyntaxError(
                "select x,sum(y) from tab timestamp(z) sample by 2m",
                35,
                "Invalid column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp()
        );

        assertSyntaxError(
                "select x,sum(y) from tab timestamp(z) sample by 2m align to calendar",
                35,
                "Invalid column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp()
        );
    }

    @Test
    public void testSampleByInvalidType() throws Exception {
        assertSyntaxError(
                "select x,sum(y) from tab timestamp(x) sample by 2m align to first observation",
                35,
                "not a TIMESTAMP",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp()
        );

        assertSyntaxError(
                "select x,sum(y) from tab timestamp(x) sample by 2m",
                35,
                "not a TIMESTAMP",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp()
        );

        assertSyntaxError(
                "select x,sum(y) from tab timestamp(x) sample by 2m align to calendar",
                35,
                "not a TIMESTAMP",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp()
        );
    }

    @Test
    public void testSampleByNoAggregate() throws Exception {
        assertSyntaxError(
                "select x,y from tab sample by 2m align to first observation",
                30,
                "at least one",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp()
        );
    }

    @Test
    public void testSampleByNoKeyOffsetBindVariableRewrite() throws SqlException {
        assertQuery(
                "select-choose avg from (select-group-by [avg(price) avg, timestamp_floor_utc('5m', ts, null, $1, null) ts] avg(price) avg, timestamp_floor_utc('5m', ts, null, $1, null) ts from (select [price, ts] from tbl timestamp (ts) offset $1 stride 5m) order by ts)",
                "SELECT avg(price) FROM tbl SAMPLE BY 5m ALIGN TO CALENDAR WITH OFFSET $1",
                modelOf("tbl")
                        .timestamp("ts")
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByNoKeyOffsetRewrite() throws SqlException {
        assertQuery(
                "select-choose avg from (select-group-by [avg(price) avg, timestamp_floor_utc('5m', ts, null, '01:15', null) ts] avg(price) avg, timestamp_floor_utc('5m', ts, null, '01:15', null) ts from (select [price, ts] from tbl timestamp (ts) offset '01:15' stride 5m) order by ts)",
                "SELECT avg(price) FROM tbl SAMPLE BY 5m ALIGN TO CALENDAR WITH OFFSET '01:15'",
                modelOf("tbl")
                        .timestamp("ts")
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByNoKeyTimeZoneAndOffsetRewrite() throws SqlException {
        assertQuery(
                "select-choose avg from (select-group-by [avg(price) avg, timestamp_floor_utc('5m', ts, null, '01:15', 'Europe/Berlin') ts] avg(price) avg, timestamp_floor_utc('5m', ts, null, '01:15', 'Europe/Berlin') ts from (select [price, ts] from tbl timestamp (ts) stride 5m) order by ts)",
                "SELECT avg(price) FROM tbl SAMPLE BY 5m ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '01:15'",
                modelOf("tbl")
                        .timestamp("ts")
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByNoKeyTimeZoneBindVariableRewrite() throws SqlException {
        assertQuery(
                "select-choose avg from (select-group-by [avg(price) avg, timestamp_floor_utc('5m', ts, null, '00:00', $1) ts] avg(price) avg, timestamp_floor_utc('5m', ts, null, '00:00', $1) ts from (select [price, ts] from tbl timestamp (ts) stride 5m) order by ts)",
                "SELECT avg(price) FROM tbl SAMPLE BY 5m ALIGN TO CALENDAR TIME ZONE $1",
                modelOf("tbl")
                        .timestamp("ts")
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByNoKeyTimeZoneRewrite() throws SqlException {
        assertQuery(
                "select-choose avg from (select-group-by [avg(price) avg, timestamp_floor_utc('5m', ts, null, '00:00', 'Europe/Berlin') ts] avg(price) avg, timestamp_floor_utc('5m', ts, null, '00:00', 'Europe/Berlin') ts from (select [price, ts] from tbl timestamp (ts) stride 5m) order by ts)",
                "SELECT avg(price) FROM tbl SAMPLE BY 5m ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                modelOf("tbl")
                        .timestamp("ts")
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByOfSubQuery() throws SqlException {
        assertQuery(
                "select-group-by sum(x) sum, t from (select-virtual [x, timestamp_sequence(0, 2_000_000) t] x, timestamp_sequence(0, 2_000_000) t from (select [x] from long_sequence(10))) timestamp (t) sample by 1s fill(null) align to calendar with offset '00:00'",
                """
                        select sum(x), t from\s
                        (select *, timestamp_sequence(0, 2_000_000) t from long_sequence(10)) timestamp(t)
                        sample by 1s fill(null)"""
        );
    }

    @Test
    public void testSampleBySansSelect() throws Exception {
        assertSyntaxError(
                "(t1 sample by 1m align to first observation)",
                14,
                "at least one aggregation function must be present in 'select' clause",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );

        assertSyntaxError(
                "(t1 sample by 1m)",
                14,
                "at least one aggregation function must be present in 'select' clause",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );

        assertSyntaxError(
                "(t1 sample by 1m align to calendar)",
                14,
                "at least one aggregation function must be present in 'select' clause",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );
    }

    @Test
    public void testSampleBySelectStar() throws Exception {
        execute("""
                CREATE TABLE 'cpu' (
                  hostname SYMBOL capacity 256 CACHE,
                  region SYMBOL capacity 256 CACHE,
                  datacenter SYMBOL capacity 256 CACHE,
                  rack SYMBOL capacity 256 CACHE,
                  os SYMBOL capacity 256 CACHE,
                  arch SYMBOL capacity 256 CACHE,
                  team SYMBOL capacity 256 CACHE,
                 'service' SYMBOL capacity 256 CACHE,
                  service_version SYMBOL capacity 256 CACHE,
                  service_environment SYMBOL capacity 256 CACHE,
                  usage_user LONG,
                  usage_system LONG,
                  usage_idle LONG,
                  usage_nice LONG,
                  usage_iowait LONG,
                  usage_irq LONG,
                  usage_softirq LONG,
                  usage_steal LONG,
                  usage_guest LONG,
                  usage_guest_nice LONG,
                  timestamp TIMESTAMP
                ) timestamp (timestamp) PARTITION BY DAY WAL;""");

        assertQuery("select * from cpu sample by 1d align to first observation")
                .fails(28, "at least one aggregation function must be present in 'select' clause");
        assertQuery("select * from cpu sample by 1d align to calendar")
                .fails(7, "wildcard column select is not allowed in sample-by queries");
        assertQuery("select cpu.* from cpu sample by 1d align to calendar")
                .fails(7, "wildcard column select is not allowed in sample-by queries");
        assertQuery("select hostname, a.* from cpu a sample by 1d align to calendar")
                .fails(17, "wildcard column select is not allowed in sample-by queries");

        assertQuery(
                "select-choose column from (select-virtual [avg * 10 column, timestamp] avg * 10 column, timestamp from (select-group-by [avg(usage_user) avg, timestamp_floor_utc('1d', timestamp, null, '00:00', null) timestamp] avg(usage_user) avg, timestamp_floor_utc('1d', timestamp, null, '00:00', null) timestamp from (select [usage_user, timestamp] from cpu timestamp (timestamp) stride 1d)) order by timestamp)",
                "select avg(usage_user) * 10 from cpu sample by 1d"
        );
    }

    @Test
    public void testSampleByTimeZoneBindVariableRewrite() throws SqlException {
        assertQuery(
                "select-group-by timestamp_floor_utc('5m', ts, null, '00:00', $1) ts, avg(price) avg from (select [ts, price] from tbl timestamp (ts) stride 5m) order by ts",
                "SELECT ts, avg(price) FROM tbl SAMPLE BY 5m ALIGN TO CALENDAR TIME ZONE $1",
                modelOf("tbl")
                        .timestamp("ts")
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByTimeZoneRewrite() throws SqlException {
        assertQuery(
                "select-group-by timestamp_floor_utc('5m', ts, null, '00:00', 'Europe/Berlin') ts, avg(price) avg from (select [ts, price] from tbl timestamp (ts) stride 5m) order by ts",
                "SELECT ts, avg(price) FROM tbl SAMPLE BY 5m ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'",
                modelOf("tbl")
                        .timestamp("ts")
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByTimestampAscOrder() throws Exception {
        assertQuery(
                "select-group-by x, sum(y) sum from (select-choose [x, y, ts] x, y, ts from (select [x, y, ts] from tab timestamp (ts)) order by ts) sample by 2m",
                "select x,sum(y) from (tab order by ts asc) sample by 2m align to first observation",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts")
        );

        assertQuery(
                "select-group-by x, sum(y) sum from (select-choose [x, y, ts] x, y, ts from (select [x, y, ts] from tab timestamp (ts)) order by ts) sample by 2m align to calendar with offset '00:00'",
                "select x,sum(y) from (tab order by ts asc) sample by 2m",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts")
        );

        assertQuery(
                "select-group-by x, sum(y) sum from (select-choose [x, y, ts] x, y, ts from (select [x, y, ts] from tab timestamp (ts)) order by ts) sample by 2m align to calendar with offset '00:00'",
                "select x,sum(y) from (tab order by ts asc) sample by 2m align to calendar",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testSampleByTimestampAscOrderWithJoin() throws Exception {
        assertQuery(
                "select-group-by x, sum(y) sum from (select-choose [tab.x x, tab.y y] tab.x x, tab.y y from (select [x, y] from (select-choose [x, y, ts] x, y, ts from (select [x, y, ts] from tab timestamp (ts)) order by ts) tab join select [x] from tab2 on tab2.x = tab.x) tab) tab sample by 2m",
                "select tab.x,sum(y) from (tab order by ts asc) tab join tab2 on (x) sample by 2m align to first observation",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts"),
                modelOf("tab2")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.DOUBLE)
        );

        assertQuery(
                "select-group-by x, sum(y) sum from (select-choose [tab.x x, tab.y y] tab.x x, tab.y y from (select [x, y] from (select-choose [x, y, ts] x, y, ts from (select [x, y, ts] from tab timestamp (ts)) order by ts) tab join select [x] from tab2 on tab2.x = tab.x) tab) tab sample by 2m align to calendar with offset '00:00'",
                "select tab.x,sum(y) from (tab order by ts asc) tab join tab2 on (x) sample by 2m align to calendar",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts"),
                modelOf("tab2")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByTimestampDescOrder() throws Exception {
        assertSyntaxError(
                "select x,sum(y) from (tab order by ts desc) sample by 2m align to first observation",
                0,
                "base query does not provide ASC order over designated TIMESTAMP column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts")
        );

        assertSyntaxError(
                "select x,sum(y) from (tab order by ts desc) sample by 2m",
                0,
                "base query does not provide ASC order over designated TIMESTAMP column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts")
        );

        assertSyntaxError(
                "select x,sum(y) from (tab order by ts desc) sample by 2m align to calendar",
                0,
                "base query does not provide ASC order over designated TIMESTAMP column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testSampleByTimestampDescOrderVirtualColumn() throws Exception {
        assertSyntaxError(
                "select sum(x) from (select x+1 as x, ts from (tab order by ts desc)) sample by 2m align to first observation",
                0,
                "base query does not provide ASC order over designated TIMESTAMP column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts")
        );

        assertSyntaxError(
                "select sum(x) from (select x+1 as x, ts from (tab order by ts desc)) sample by 2m",
                0,
                "base query does not provide ASC order over designated TIMESTAMP column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts")
        );

        assertSyntaxError(
                "select sum(x) from (select x+1 as x, ts from (tab order by ts desc)) sample by 2m align to calendar",
                0,
                "base query does not provide ASC order over designated TIMESTAMP column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testSampleByTimestampDescOrderWithJoin() throws Exception {
        assertSyntaxError(
                "select tab.x,sum(y) from (tab order by ts desc) tab join tab2 on (x) sample by 2m align to first observation",
                0,
                "ASC order over TIMESTAMP column is required but not provided",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts"),
                modelOf("tab2")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.DOUBLE)
        );

        assertSyntaxError(
                "select tab.x,sum(y) from (tab order by ts desc) tab join tab2 on (x) sample by 2m",
                0,
                "ASC order over TIMESTAMP column is required but not provided",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts"),
                modelOf("tab2")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.DOUBLE)
        );

        assertSyntaxError(
                "select tab.x,sum(y) from (tab order by ts desc) tab join tab2 on (x) sample by 2m align to calendar",
                0,
                "ASC order over TIMESTAMP column is required but not provided",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts"),
                modelOf("tab2")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByToOnItsOwn() throws SqlException {
        assertQuery(
                "select-group-by timestamp_floor_utc('5m', ts, null, '10:00', null) ts, avg(price) avg from (select [ts, price] from tbl timestamp (ts) where ts < '2019-01-01' to '2019-01-01' offset '10:00' stride 5m) order by ts",
                "select ts, avg(price) from tbl sample by 5m to '2019-01-01' align to calendar with offset '10:00'",
                modelOf("tbl")
                        .timestamp("ts")
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByToOnItsOwnWithRewrite() throws SqlException {
        assertQuery(
                "select-group-by timestamp_floor_utc('5m', ts, null, '00:00', null) ts, avg(price) avg from (select [ts, price] from tbl timestamp (ts) where ts < '2019-01-01' to '2019-01-01' stride 5m) order by ts",
                "select ts, avg(price) from tbl sample by 5m to '2019-01-01'",
                modelOf("tbl")
                        .timestamp("ts")
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByUndefinedTimestamp() throws Exception {
        assertSyntaxError(
                "select x,sum(y) from tab sample by 2m align to first observation",
                0,
                "base query does not provide designated TIMESTAMP column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );

        assertSyntaxError(
                "select x,sum(y) from tab sample by 2m",
                0,
                "base query does not provide designated TIMESTAMP column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );

        assertSyntaxError(
                "select x,sum(y) from tab sample by 2m align to calendar",
                0,
                "base query does not provide designated TIMESTAMP column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testSampleByUndefinedTimestampWithDistinct() throws Exception {
        assertSyntaxError(
                "select x,sum(y) from (select distinct x, y from tab) sample by 2m align to first observation",
                0,
                "base query does not provide designated TIMESTAMP column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );

        assertSyntaxError(
                "select x,sum(y) from (select distinct x, y from tab) sample by 2m",
                0,
                "base query does not provide designated TIMESTAMP column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );

        assertSyntaxError(
                "select x,sum(y) from (select distinct x, y from tab) sample by 2m align to calendar",
                0,
                "base query does not provide designated TIMESTAMP column",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testSampleByUndefinedTimestampWithJoin() throws Exception {
        assertSyntaxError(
                "select tab.x,sum(y) from tab join tab2 on (x) sample by 2m align to first observation",
                0,
                "TIMESTAMP column is required but not provided",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT),
                modelOf("tab2")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.DOUBLE)
        );

        assertSyntaxError(
                "select tab.x,sum(y) from tab join tab2 on (x) sample by 2m",
                0,
                "TIMESTAMP column is required but not provided",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT),
                modelOf("tab2")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.DOUBLE)
        );

        assertSyntaxError(
                "select tab.x,sum(y) from tab join tab2 on (x) sample by 2m align to calendar",
                0,
                "TIMESTAMP column is required but not provided",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT),
                modelOf("tab2")
                        .col("x", ColumnType.INT)
                        .col("z", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSampleByUnionAll() throws SqlException {
        assertQuery(
                "select-choose b, sum, k1, k from (select-choose [b, sum, k1, k1 k, timestamp] b, sum, k1, k1 k, timestamp from (select-group-by [b, sum(a) sum, k k1, timestamp_floor_utc('3h', timestamp, null, '00:00', null) timestamp] b, sum(a) sum, k k1, timestamp_floor_utc('3h', timestamp, null, '00:00', null) timestamp from (select [b, a, k, timestamp] from x y timestamp (timestamp) stride 3h) y) y order by timestamp) union all select-choose b, sum, k1, k from (select-choose [b, sum, k1, k1 k, timestamp] b, sum, k1, k1 k, timestamp from (select-group-by [b, sum(a) sum, k k1, timestamp_floor_utc('3h', timestamp, null, '00:00', null) timestamp] b, sum(a) sum, k k1, timestamp_floor_utc('3h', timestamp, null, '00:00', null) timestamp from (select [b, a, k, timestamp] from x y timestamp (timestamp) stride 3h) y) y order by timestamp)",
                "select b, sum(a), k k1, k from x y sample by 3h align to calendar" +
                        " union all " +
                        "select b, sum(a), k k1, k from x y sample by 3h align to calendar",
                modelOf("x").col("a", ColumnType.DOUBLE).col("b", ColumnType.SYMBOL).col("k", ColumnType.TIMESTAMP).timestamp()
        );

        assertQuery(
                "select-choose b, sum, k1, k from (select-choose [b, sum, k1, k1 k, timestamp] b, sum, k1, k1 k, timestamp from (select-group-by [b, sum(a) sum, k k1, timestamp_floor_utc('3h', timestamp, null, '00:00', null) timestamp] b, sum(a) sum, k k1, timestamp_floor_utc('3h', timestamp, null, '00:00', null) timestamp from (select [b, a, k, timestamp] from x y timestamp (timestamp) stride 3h) y) y order by timestamp) union all select-choose b, sum, k1, k from (select-choose [b, sum, k1, k1 k, timestamp] b, sum, k1, k1 k, timestamp from (select-group-by [b, sum(a) sum, k k1, timestamp_floor_utc('3h', timestamp, null, '00:00', null) timestamp] b, sum(a) sum, k k1, timestamp_floor_utc('3h', timestamp, null, '00:00', null) timestamp from (select [b, a, k, timestamp] from x y timestamp (timestamp) stride 3h) y) y order by timestamp)",
                "select b, sum(a), k k1, k from x y sample by 3h" +
                        " union all " +
                        "select b, sum(a), k k1, k from x y sample by 3h",
                modelOf("x").col("a", ColumnType.DOUBLE).col("b", ColumnType.SYMBOL).col("k", ColumnType.TIMESTAMP).timestamp()
        );

        assertQuery(
                "select-choose b, sum, k1, k1 k from (select-group-by [b, sum(a) sum, k1] b, sum(a) sum, k1 from (select-choose [b, a, k k1] b, a, k k1, timestamp from (select [b, a, k] from x y timestamp (timestamp)) y) y sample by 3h) y union all select-choose b, sum, k1, k1 k from (select-group-by [b, sum(a) sum, k1] b, sum(a) sum, k1 from (select-choose [b, a, k k1] b, a, k k1, timestamp from (select [b, a, k] from x y timestamp (timestamp)) y) y sample by 3h) y",
                "select b, sum(a), k k1, k from x y sample by 3h align to first observation" +
                        " union all " +
                        "select b, sum(a), k k1, k from x y sample by 3h align to first observation",
                modelOf("x").col("a", ColumnType.DOUBLE).col("b", ColumnType.SYMBOL).col("k", ColumnType.TIMESTAMP).timestamp()
        );
    }

    @Test
    public void testSampleByUtcTimeZoneAndZeroOffsetRewrite() throws SqlException {
        // Both time zone and offset should be ignored.
        assertQuery(
                "select-group-by timestamp_floor_utc('5m', ts, null, '00:00', null) ts, avg(price) avg from (select [ts, price] from tbl timestamp (ts) stride 5m) order by ts",
                "SELECT ts, avg(price) FROM tbl SAMPLE BY 5m ALIGN TO CALENDAR TIME ZONE 'UTC' WITH OFFSET '00:00'",
                modelOf("tbl")
                        .timestamp("ts")
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testSelectAfterOrderBy() throws SqlException {
        assertQueryWithOuterJoinType(
                "select-choose Schema from (select-group-by [Schema] Schema, count() count from (select-virtual [Schema, Name] Schema, Name, switch(relkind, 'r', 'table', 'v', 'view', 'm', 'materialized view', 'i', 'index', 'S', 'sequence', 's', 'special', 'f', 'foreign table', 'p', 'table', 'I', 'index') Type, pg_catalog.pg_get_userbyid(relowner) Owner from (select-choose [n.nspname Schema, c.relname Name] n.nspname Schema, c.relname Name, c.relkind relkind, c.relowner relowner from (select [relname, relnamespace, relkind, oid] from pg_catalog.pg_class() c #OUTER_JOIN_TYPE join select [nspname, oid] from pg_catalog.pg_namespace() n on n.oid = c.relnamespace post-join-where n.nspname != 'pg_catalog' and n.nspname != 'information_schema' and n.nspname !~ '^pg_toast' where relkind in ('r', 'p', 'v', 'm', 'S', 'f', '') and pg_catalog.pg_table_is_visible(oid)) c) c order by Schema, Name))",
                "select-choose Schema from (select-group-by [Schema] Schema, count() count from (select-virtual [Schema, Name] Schema, Name, switch(relkind, 'r', 'table', 'v', 'view', 'm', 'materialized view', 'i', 'index', 'S', 'sequence', 's', 'special', 'f', 'foreign table', 'p', 'table', 'I', 'index') Type, pg_catalog.pg_get_userbyid(relowner) Owner from (select-choose [n.nspname Schema, c.relname Name] n.nspname Schema, c.relname Name, c.relkind relkind, c.relowner relowner from (select [relname, relnamespace, relkind, oid] from pg_catalog.pg_class() c right join (select [nspname, oid] from pg_catalog.pg_namespace() n where nspname != 'pg_catalog' and nspname != 'information_schema' and nspname !~ '^pg_toast') n on n.oid = c.relnamespace post-join-where c.relkind in ('r', 'p', 'v', 'm', 'S', 'f', '') and pg_catalog.pg_table_is_visible(c.oid)) c) c order by Schema, Name))",
                "select-choose Schema from (select-group-by [Schema] Schema, count() count from (select-virtual [Schema, Name] Schema, Name, switch(relkind, 'r', 'table', 'v', 'view', 'm', 'materialized view', 'i', 'index', 'S', 'sequence', 's', 'special', 'f', 'foreign table', 'p', 'table', 'I', 'index') Type, pg_catalog.pg_get_userbyid(relowner) Owner from (select-choose [n.nspname Schema, c.relname Name] n.nspname Schema, c.relname Name, c.relkind relkind, c.relowner relowner from (select [relname, relnamespace, relkind, oid] from pg_catalog.pg_class() c #OUTER_JOIN_TYPE join select [nspname, oid] from pg_catalog.pg_namespace() n on n.oid = c.relnamespace post-join-where c.relkind in ('r', 'p', 'v', 'm', 'S', 'f', '') and pg_catalog.pg_table_is_visible(c.oid) and n.nspname != 'pg_catalog' and n.nspname != 'information_schema' and n.nspname !~ '^pg_toast') c) c order by Schema, Name))",
                """
                        select distinct Schema from\s
                        (SELECT n.nspname                              as "Schema",
                               c.relname                              as "Name",
                               CASE c.relkind
                                   WHEN 'r' THEN 'table'
                                   WHEN 'v' THEN 'view'
                                   WHEN 'm' THEN 'materialized view'
                                   WHEN 'i' THEN 'index'
                                   WHEN 'S' THEN 'sequence'
                                   WHEN 's' THEN 'special'
                                   WHEN 'f' THEN 'foreign table'
                                   WHEN 'p' THEN 'table'
                                   WHEN 'I' THEN 'index' END          as "Type",
                               pg_catalog.pg_get_userbyid(c.relowner) as "Owner"
                        FROM pg_catalog.pg_class c
                                 #OUTER_JOIN_TYPE join pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                        WHERE c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f', '')
                          AND n.nspname != 'pg_catalog'
                          AND n.nspname != 'information_schema'
                          AND n.nspname !~ '^pg_toast'
                          AND pg_catalog.pg_table_is_visible(c.oid)
                        ORDER BY 1, 2);
                        """
        );
    }

    @Test
    public void testSelectAliasAsFunction() throws Exception {
        assertSyntaxError(
                "select sum(x) x() from tab",
                15,
                "',', 'from' or 'over' expected",
                modelOf("tab").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testSelectAliasIgnoreColumn() throws SqlException {
        assertQuery(
                "select-virtual 3 x from (long_sequence(2))",
                "select 3 x from long_sequence(2)"
        );
    }

    @Test
    public void testSelectAliasNoWhere() throws SqlException {
        assertQuery(
                "select-virtual rnd_int(1, 2, 0) a from (long_sequence(1))",
                "select rnd_int(1, 2, 0) a"
        );
    }

    @Test
    public void testSelectAsAliasQuoted() throws SqlException {
        assertQuery(
                "select-choose a 'y y' from (select [a] from tab)",
                "select a as \"y y\" from tab",
                modelOf("tab").col("a", ColumnType.INT)
        );
    }

    @Test
    public void testSelectColumnWithAlias() throws SqlException {
        assertQuery(
                "select-virtual a, rnd_int() c from (select-choose [x a] x a from (select [x] from long_sequence(5)))",
                "select x a, rnd_int() c from long_sequence(5)"
        );
    }

    @Test
    public void testSelectColumnsFromJoinSubQueries() throws SqlException {
        assertQuery(
                "select-virtual addr, sum_out - sum_in total from (select-choose [a.addr addr, b.sum_in sum_in, a.sum_out sum_out] a.addr addr, a.count count, a.sum_out sum_out, b.toAddress toAddress, b.count count1, b.sum_in sum_in from (select [addr, sum_out] from (select-group-by [fromAddress addr, sum(value) sum_out] fromAddress addr, count() count, sum(value) sum_out from (select [fromAddress, value] from transactions.csv)) a join select [sum_in, toAddress] from (select-group-by [sum(value) sum_in, toAddress] toAddress, count() count, sum(value) sum_in from (select [value, toAddress] from transactions.csv)) b on b.toAddress = a.addr) a)",
                """
                        select addr, sum_out - sum_in total from (
                        (select fromAddress addr, count(), sum(value) sum_out from 'transactions.csv') a join
                        (select toAddress, count(), sum(value) sum_in from 'transactions.csv') b on a.addr = b.toAddress
                        )""",
                modelOf("transactions.csv")
                        .col("fromAddress", ColumnType.LONG)
                        .col("toAddress", ColumnType.LONG)
                        .col("value", ColumnType.LONG)
        );
    }

    @Test
    public void testSelectColumnsFromJoinSubQueries2() throws SqlException {
        assertQuery(
                "select-choose addr, count, sum_out, toAddress, count1, sum_in from (select-choose [a.addr addr, a.count count, a.sum_out sum_out, b.toAddress toAddress, b.count count1, b.sum_in sum_in] a.addr addr, a.count count, a.sum_out sum_out, b.toAddress toAddress, b.count count1, b.sum_in sum_in from (select [addr, count, sum_out] from (select-group-by [fromAddress addr, count() count, sum(value) sum_out] fromAddress addr, count() count, sum(value) sum_out from (select [fromAddress, value] from transactions.csv)) a join select [toAddress, count, sum_in] from (select-group-by [toAddress, count() count, sum(value) sum_in] toAddress, count() count, sum(value) sum_in from (select [toAddress, value] from transactions.csv)) b on b.toAddress = a.addr) a)",
                """
                        (
                        (select fromAddress addr, count(), sum(value) sum_out from 'transactions.csv') a join
                        (select toAddress, count(), sum(value) sum_in from 'transactions.csv') b on a.addr = b.toAddress
                        )""",
                modelOf("transactions.csv")
                        .col("fromAddress", ColumnType.LONG)
                        .col("toAddress", ColumnType.LONG)
                        .col("value", ColumnType.LONG)
        );
    }

    @Test
    public void testSelectColumnsFromJoinSubQueries3() throws SqlException {
        assertQuery(
                "select-choose a.addr addr, a.count count, a.sum_out sum_out, b.toAddress toAddress, b.count count1, b.sum_in sum_in from (select [addr, count, sum_out] from (select-group-by [fromAddress addr, count() count, sum(value) sum_out] fromAddress addr, count() count, sum(value) sum_out from (select [fromAddress, value] from transactions.csv)) a join select [toAddress, count, sum_in] from (select-group-by [toAddress, count() count, sum(value) sum_in] toAddress, count() count, sum(value) sum_in from (select [toAddress, value] from transactions.csv)) b on b.toAddress = a.addr) a",
                """
                        (select fromAddress addr, count(), sum(value) sum_out from 'transactions.csv') a join
                        (select toAddress, count(), sum(value) sum_in from 'transactions.csv') b on a.addr = b.toAddress
                        """,
                modelOf("transactions.csv")
                        .col("fromAddress", ColumnType.LONG)
                        .col("toAddress", ColumnType.LONG)
                        .col("value", ColumnType.LONG)
        );
    }

    @Test
    public void testSelectContainsDuplicateColumnAliases() throws Exception {
        execute(
                "CREATE TABLE t1 (" +
                        "  ts TIMESTAMP, " +
                        "  x INT" +
                        ") TIMESTAMP(ts) PARTITION BY DAY"
        );
        execute(
                "CREATE TABLE t2 (" +
                        "  ts TIMESTAMP, " +
                        "  x INT" +
                        ") TIMESTAMP(ts) PARTITION BY DAY"
        );
        execute("INSERT INTO t1(ts, x) VALUES (1, 1)");
        execute("INSERT INTO t2(ts, x) VALUES (1, 2)");
        engine.releaseInactive();

        assertQuery("select t2.ts as \"TS\", t1.*, t2.ts \"ts1\" from t1 asof join (select * from t2) t2;")
                .timestamp("ts1")
                .noRandomAccess()
                .expectSize()
                .noLeakCheck()
                .returns("""
                        TS\tts1\tx\tts11
                        1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.000001Z\t1\t1970-01-01T00:00:00.000001Z
                        """);
        assertQuery("select *, t2.ts as \"TS1\" from t1 asof join (select * from t2) t2;")
                .timestamp("ts")
                .noRandomAccess()
                .expectSize()
                .noLeakCheck()
                .returns("""
                        ts\tx\tts1\tx1\tTS11
                        1970-01-01T00:00:00.000001Z\t1\t1970-01-01T00:00:00.000001Z\t2\t1970-01-01T00:00:00.000001Z
                        """);
        assertQuery("select t1.*, t2.ts from t1 asof join (select * from t2) t2;")
                .timestamp("ts")
                .noRandomAccess()
                .expectSize()
                .noLeakCheck()
                .returns("""
                        ts\tx\tts1
                        1970-01-01T00:00:00.000001Z\t1\t1970-01-01T00:00:00.000001Z
                        """);

        assertSyntaxError(
                "SELECT " +
                        "   a.a aa, " +
                        "   a.b ab, " +
                        "   b.a ba, " +
                        "   b.b bb " +
                        "FROM DB a lt join DB a",
                71,
                "Duplicate table or alias: a",
                modelOf("DB").col("a", ColumnType.SYMBOL).timestamp("b")
        );

        assertSyntaxError(
                "SELECT " +
                        "   a.a aa, " +
                        "   a.b ab, " +
                        "   b.a ab, " +
                        "   b.b bb " +
                        "FROM DB a lt join DB b",
                36,
                "Duplicate column [name=ab]",
                modelOf("DB").col("a", ColumnType.SYMBOL).timestamp("b")
        );
    }

    @Test
    public void testSelectDistinct() throws SqlException {
        assertQuery(
                "select-choose a, b from (select-group-by [a, b] a, b, count() count from (select [a, b] from tab))",
                "select distinct a, b from tab",
                modelOf("tab")
                        .col("a", ColumnType.STRING)
                        .col("b", ColumnType.LONG)
        );
    }

    @Test
    public void testSelectDistinctArithmetic() throws SqlException {
        assertQuery(
                "select-choose column from (select-group-by [a + b column] a + b column, count() count from (select [b, a] from tab))",
                "select distinct a + b from tab",
                modelOf("tab")
                        .col("a", ColumnType.STRING)
                        .col("b", ColumnType.LONG)
        );
    }

    @Test
    public void testSelectDistinctGroupByFunction() throws SqlException {
        assertQuery(
                "select-distinct [a, bb] a, bb from (select-group-by [a, sum(b) bb] a, sum(b) bb from (select [a, b] from tab))",
                "select distinct a, sum(b) bb from tab",
                modelOf("tab")
                        .col("a", ColumnType.STRING)
                        .col("b", ColumnType.LONG)
        );
    }

    @Test
    public void testSelectDistinctGroupByFunctionArithmetic() throws SqlException {
        assertQuery(
                "select-choose a, bb from (select-virtual [a, sum1 + sum bb] a, sum1 + sum bb, count from (select-group-by [a, sum(c) sum, sum(b) sum1] a, sum(c) sum, sum(b) sum1, count() count from (select [a, c, b] from tab)))",
                "select distinct a, sum(b)+sum(c) bb from tab",
                modelOf("tab")
                        .col("a", ColumnType.STRING)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.LONG)
        );
    }

    @Test
    public void testSelectDistinctGroupByFunctionArithmeticLimit() throws SqlException {
        assertQuery(
                "select-choose a, bb from (select-virtual [a, sum1 + sum bb] a, sum1 + sum bb, count from (select-group-by [a, sum(c) sum, sum(b) sum1] a, sum(c) sum, sum(b) sum1, count() count from (select [a, c, b] from tab)) limit 10)",
                "select distinct a, sum(b)+sum(c) bb from tab limit 10",
                modelOf("tab")
                        .col("a", ColumnType.STRING)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.LONG)
        );
    }

    @Test
    public void testSelectDistinctGroupByFunctionArithmeticOrderByLimit() throws SqlException {
        assertQuery(
                "select-choose a, bb from (select-virtual [a, sum1 + sum bb] a, sum1 + sum bb, count from (select-group-by [a, sum(c) sum, sum(b) sum1] a, sum(c) sum, sum(b) sum1, count() count from (select [a, c, b] from tab)) order by a limit 10)",
                "select distinct a, sum(b)+sum(c) bb from tab order by a limit 10",
                modelOf("tab")
                        .col("a", ColumnType.STRING)
                        .col("b", ColumnType.LONG)
                        .col("c", ColumnType.LONG)
        );
    }

    @Test
    public void testSelectDistinctUnion() throws SqlException {
        assertQuery(
                "select-choose c from (select-choose [c] c, b from (select-group-by [a c, b] a c, b, count() count from (select [a, b] from trips)) union all select-choose [c] c, b from (select-group-by [c, d b] c, d b, count() count from (select [c, d] from trips)))",
                "select c from (select distinct a c, b from trips union all select distinct c, d b from trips)",
                modelOf("trips")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.INT)
                        .col("tip_amount", ColumnType.DOUBLE)
                        .col("e", ColumnType.INT)
        );
    }

    @Test
    public void testSelectDuplicateAlias() throws Exception {
        assertSyntaxError(
                "select x x, x x from long_sequence(1)",
                14,
                "Duplicate column [name=x]"
        );

        assertSyntaxError(
                "select x x, y x from tabula",
                14,
                "Duplicate column [name=x]",
                modelOf("tabula")
                        .col("x", ColumnType.LONG)
                        .col("y", ColumnType.LONG)
        );
    }

    @Test
    public void testSelectEndsWithSemicolon() throws Exception {
        assertQuery(
                "select-choose x from (select [x] from x)",
                "select * from x;",
                modelOf("x").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testSelectEscapedQuotedIdentifier() throws SqlException {
        assertQuery(
                "select-virtual 'test' quoted\"\"id from (long_sequence(1))",
                "select 'test' as \"quoted\"\"id\""
        );
    }

    @Test
    public void testSelectEscapedStringLiteral() throws SqlException {
        assertQuery(
                "select-virtual 'test''quotes' test''quotes from (long_sequence(1))",
                "select 'test''quotes'"
        );
    }

    @Test
    public void testSelectFromNoColumns() throws Exception {
        assertSyntaxError(
                "select from",
                7,
                "column expression expected"
        );
    }

    @Test
    public void testSelectFromNonCursorFunction() throws Exception {
        assertSyntaxError("select * from length('hello')", 14, "function must return CURSOR");
    }

    @Test
    public void testSelectFromSelectWildcardAndExpr() throws SqlException {
        assertQuery(
                "select-virtual column + x column from (select-virtual [x, x + y column] x, y, x1, z, x + y column from (select-choose [tab1.x x, tab1.y y] tab1.x x, tab1.y y, tab2.x x1, tab2.z z from (select [x, y] from tab1 join select [x] from tab2 on tab2.x = tab1.x)))",
                "select \"column\" + x from (select *, tab1.x + y from tab1 join tab2 on (x))",
                modelOf("tab1").col("x", ColumnType.INT).col("y", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testSelectFromSubQuery() throws SqlException {
        assertQuery(
                "select-choose x from (select-choose [x] x, y from (select [x, y] from tab where y > 10)) a",
                "select a.x from (tab where y > 10) a",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testSelectGroupByAndWindow() throws Exception {
        assertSyntaxError(
                "select sum(x), count() over() from tab",
                0,
                "Window function is not allowed",
                modelOf("tab").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testSelectGroupByArithmetic() throws SqlException {
        assertQuery(
                "select-virtual sum + 10 column, sum1 from (select-group-by [sum(x) sum, sum(y) sum1] sum(x) sum, sum(y) sum1 from (select [x, y] from tab))",
                "select sum(x)+10, sum(y) from tab",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testSelectGroupByArithmeticAndLimit() throws SqlException {
        assertQuery(
                "select-virtual sum + 10 column, sum1 from (select-group-by [sum(x) sum, sum(y) sum1] sum(x) sum, sum(y) sum1 from (select [x, y] from tab)) limit 200",
                "select sum(x)+10, sum(y) from tab limit 200",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
        );
    }

    @Test
    public void testSelectGroupByUnion() throws SqlException {
        assertQuery(
                "select-choose b from (select-group-by [sum(b) b, a] a, sum(b) b from (select [b, a] from trips) union all select-group-by [avg(d) b, c] c, avg(d) b from (select [d, c] from trips))",
                "select b from (select a, sum(b) b from trips union all select c, avg(d) b from trips)",
                modelOf("trips")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.INT)
                        .col("tip_amount", ColumnType.DOUBLE)
                        .col("e", ColumnType.INT)
        );
    }

    @Test
    public void testSelectLatestByDeprecatedUnion() throws SqlException {
        assertQuery(
                "select-choose b from (select-choose [b] a, b from (select [b, c] from trips latest by c) union all select-choose [d b] c, d b from (select [d, a] from trips latest by a))",
                "select b from (select a, b b from trips latest by c union all select c, d b from trips latest by a)",
                modelOf("trips")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.INT)
                        .col("tip_amount", ColumnType.DOUBLE)
                        .col("e", ColumnType.INT)
        );
    }

    @Test
    public void testSelectLatestByUnion() throws SqlException {
        assertQuery(
                "select-choose b from (select-choose [b] a, b from (select [b, c] from trips latest on ts partition by c) union all select-choose [d b] c, d b from (select [d, a] from trips latest on ts partition by a))",
                "select b from (select a, b b from trips latest on ts partition by c union all select c, d b from trips latest on ts partition by a)",
                modelOf("trips")
                        .timestamp("ts")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.INT)
                        .col("tip_amount", ColumnType.DOUBLE)
                        .col("e", ColumnType.INT)
        );
    }

    @Test
    public void testSelectMissing() throws Exception {
        assertSyntaxError("from x 'a b' where x > 1", 0, "Did you mean 'select * from'?");
    }

    @Test
    public void testSelectMissingExpression() throws Exception {
        assertSyntaxError(
                "select ,a from tab",
                7,
                "missing expression"
        );
    }

    @Test
    public void testSelectNoFromUnion() throws SqlException {
        assertQuery(
                "select-group-by a, sum(b) sum from (select-virtual [1 a, 1 b] 1 a, 1 b from (long_sequence(1)) union all select-virtual [333 333, 1 1] 333 333, 1 1 from (long_sequence(1))) x",
                "select a, sum(b) from (select 1 a, 1 b union all select 333, 1) x"
        );
    }

    @Test
    public void testSelectNoWhere() throws SqlException {
        assertQuery(
                "select-virtual rnd_int(1, 2, 0) rnd_int from (long_sequence(1))",
                "select rnd_int(1, 2, 0)"
        );
    }

    @Test
    public void testSelectOnItsOwn() throws Exception {
        assertSyntaxError("select ", 7, "column expected");
    }

    @Test
    public void testSelectOrderByWhereOnCount() throws SqlException {
        assertQuery(
                "select-choose a, c from (select-group-by [a, count() c] a, count() c from (select [a] from tab) where c > 0 order by a)",
                "(select a, count() c from tab order by 1) where c > 0",
                modelOf("tab").col("a", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testSelectPlainColumns() throws Exception {
        assertQuery(
                "select-choose a, b, c from (select [a, b, c] from t)",
                "select a,b,c from t",
                modelOf("t").col("a", ColumnType.INT).col("b", ColumnType.INT).col("c", ColumnType.INT)
        );
    }

    @Test
    public void testSelectQuotedEmptyTable() throws Exception {
        assertSyntaxError(
                "select * from \"\"",
                14,
                "come on, where is the table name?"
        );
    }

    @Test
    public void testSelectSelectColumn() throws Exception {
        assertSyntaxError(
                "select a, select from tab",
                17,
                "reserved name"
        );
    }

    @Test
    public void testSelectSingleExpression() throws Exception {
        assertQuery(
                "select-virtual a + b * c x from (select [a, c, b] from t)",
                "select a+b*c x from t",
                modelOf("t").col("a", ColumnType.INT).col("b", ColumnType.INT).col("c", ColumnType.INT)
        );
    }

    @Test
    public void testSelectSingleTimestampColumn() throws SqlException {
        assertQuery(
                "select-choose t3 from (select [t3] from x timestamp (t3)) limit -(1)",
                "select t3 from x limit -1",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP).timestamp("t3")
        );
    }

    @Test
    public void testSelectSumFromSubQueryLimit() throws SqlException {
        assertQuery(
                "select-group-by sum(tip_amount) sum from (select-choose [tip_amount] a, b, c, d, tip_amount, e from (select [tip_amount] from trips) limit 100000000)",
                "select sum(tip_amount) from (trips limit 100000000)",
                modelOf("trips")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .col("d", ColumnType.INT)
                        .col("tip_amount", ColumnType.DOUBLE)
                        .col("e", ColumnType.INT)
        );
    }

    @Test
    public void testSelectSumSquared() throws Exception {
        assertQuery("select x, sum(x)*sum(x) x from long_sequence(2) order by x")
                .noLeakCheck()
                .returns("""
                        x1\tx
                        1\t1
                        2\t4
                        """);
    }

    @Test
    public void testSelectTrailingComma() throws SqlException {
        assertQuery(
                "select-choose a, b, c, d from (select [a, b, c, d] from tab)",
                "select " +
                        "a," +
                        "b," +
                        "c," +
                        "d," +
                        "from tab",
                modelOf("tab")
                        .col("a", ColumnType.SYMBOL)
                        .col("b", ColumnType.SYMBOL)
                        .col("c", ColumnType.SYMBOL)
                        .col("d", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testSelectVirtualAliasClash() throws SqlException {
        assertQuery(
                "select-virtual x + x x, x x1 from (select [x] from long_sequence(1) z) z",
                "select x+x x, x from long_sequence(1) z"
        );
    }

    @Test
    public void testSelectWhereOnCount() throws SqlException {
        assertQuery(
                "select-choose a, c from (select-group-by [a, count() c] a, count() c from (select [a] from tab) where c > 0)",
                "(select a, count() c from tab) where c > 0",
                modelOf("tab").col("a", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testSelectWildcard() throws SqlException {
        assertQuery(
                "select-choose tab1.x x, tab1.y y, tab2.x x1, tab2.z z from (select [x, y] from tab1 join select [x, z] from tab2 on tab2.x = tab1.x)",
                "select * from tab1 join tab2 on (x)",
                modelOf("tab1").col("x", ColumnType.INT).col("y", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testSelectWildcardAlias() throws Exception {
        assertSyntaxError(
                "select tab2.* x, b.* from tab1 a join tab2 on (x)",
                14,
                "wildcard cannot have alias",
                modelOf("tab1").col("x", ColumnType.INT).col("y", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testSelectWildcardAndExpr() throws SqlException {
        assertQuery(
                "select-virtual x, y, x1, z, x + y column from (select-choose [tab1.x x, tab1.y y, tab2.x x1, tab2.z z] tab1.x x, tab1.y y, tab2.x x1, tab2.z z from (select [x, y] from tab1 join select [x, z] from tab2 on tab2.x = tab1.x))",
                "select *, tab1.x + y from tab1 join tab2 on (x)",
                modelOf("tab1").col("x", ColumnType.INT).col("y", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testSelectWildcardAndNotTimestamp() throws Exception {
        assertSyntaxError(
                "select * from (select x from tab1) timestamp(y)",
                45,
                "Invalid column",
                modelOf("tab1").col("x", ColumnType.INT).col("y", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testSelectWildcardAndTimestamp() throws SqlException {
        assertQuery(
                "select-choose x, y from (select-choose [x, y] x, y from (select [x, y] from tab1)) timestamp (y)",
                "select * from (select x, y from tab1) timestamp(y)",
                modelOf("tab1").col("x", ColumnType.INT).col("y", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testSelectWildcardDetachedStar() throws Exception {
        assertQuery(
                "select-choose tab2.x x, tab2.z z, a.x x1, a.y y from (select [x, y] from tab1 a join select [x, z] from tab2 on tab2.x = a.x) a",
                "select tab2.*, a.  * from tab1 a join tab2 on (x)",
                modelOf("tab1").col("x", ColumnType.INT).col("y", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testSelectWildcardInterpretation() throws Exception {
        // multiplication * must not be confused with wildcard
        assertQuery(
                "select-virtual 2 * 1 x, x1, y from (select-choose [x x1, y] x x1, y from (select [x, y] from tab1 b) b) b",
                "select 2*1 x, b.* from tab1 b",
                modelOf("tab1").col("x", ColumnType.INT).col("y", ColumnType.INT)
        );
    }

    @Test
    public void testSelectWildcardInvalidTableAlias() throws Exception {
        assertSyntaxError(
                "select tab2.*, b.* from tab1 a join tab2 on (x)",
                15,
                "invalid table alias",
                modelOf("tab1").col("x", ColumnType.INT).col("y", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testSelectWildcardMissingStar() throws Exception {
        assertSyntaxError(
                "select tab2.*, a. from tab1 a join tab2 on (x)",
                17,
                "'*' or column name expected",
                modelOf("tab1").col("x", ColumnType.INT).col("y", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testSelectWildcardOnly() throws Exception {
        assertQuery("select *")
                .ddl("create table tab (seq long)")
                .fails(7, "'from' expected");
    }

    @Test
    public void testSelectWildcardPrefixed() throws SqlException {
        assertQuery(
                "select-choose tab2.x x, tab2.z z, tab1.x x1, tab1.y y from (select [x, y] from tab1 join select [x, z] from tab2 on tab2.x = tab1.x)",
                "select tab2.*, tab1.* from tab1 join tab2 on (x)",
                modelOf("tab1").col("x", ColumnType.INT).col("y", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testSelectWildcardPrefixed2() throws SqlException {
        assertQuery(
                "select-choose tab2.x x, tab2.z z, a.x x1, a.y y from (select [x, y] from tab1 a join select [x, z] from tab2 on tab2.x = a.x) a",
                "select tab2.*, a.* from tab1 a join tab2 on (x)",
                modelOf("tab1").col("x", ColumnType.INT).col("y", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testSelectWildcardTabNoFrom() throws Exception {
        assertQuery("select * tab")
                .ddl("create table tab (seq long)")
                .fails(9, "wildcard cannot have alias");
    }

    @Test
    public void testSelectWindowOperator() throws Exception {
        assertSyntaxError(
                "select sum(x), 2*x over() from tab",
                19,
                "Nested window functions' context are not currently supported.",
                modelOf("tab").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testSetOperationNegation() throws Exception {
        assertQuery(
                "select-virtual not(-(1) + 2 * 3 between (2, 3)) column from (long_sequence(1))",
                "SELECT -1+2*3 not between 2 AND 3"
        );
        assertQuery(
                "select-virtual not(-(1) + 2 * 3 in (2, 3, 4)) column from (long_sequence(1))",
                "SELECT -1+2*3 not in (2, 3, 4)"
        );
    }

    @Test
    public void testSimpleCaseExpression() throws SqlException {
        assertQuery(
                "select-virtual switch(a, 1, 'A', 2, 'B', 'C') + 1 column, b from (select [a, b] from tab)",
                "select case a when 1 then 'A' when 2 then 'B' else 'C' end + 1, b from tab",
                modelOf("tab").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testSimpleCaseExpressionAsConstant() throws SqlException {
        assertQuery(
                "select-virtual switch(1, 1, 'A', 2, 'B', 'C') + 1 column, b from (select [b] from tab)",
                "select case 1 when 1 then 'A' when 2 then 'B' else 'C' end + 1, b from tab",
                modelOf("tab").col("a", ColumnType.INT).col("b", ColumnType.INT)
        );
    }

    @Test
    public void testSimpleSubQuery() throws Exception {
        assertQuery(
                "select-choose y from (select [y] from x where y > 1)",
                "(x) where y > 1",
                modelOf("x").col("y", ColumnType.INT)
        );
    }

    @Test
    public void testSingleTableLimit() throws Exception {
        assertQuery(
                "select-choose x, y from (select [x, y, z] from tab where x > z) limit 100",
                "select x x, y y from tab where x > z limit 100",
                modelOf("tab")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
        );
    }

    @Test
    public void testSingleTableLimitLoHi() throws Exception {
        assertQuery(
                "select-choose x, y from (select [x, y, z] from tab where x > z) limit 100,200",
                "select x x, y y from tab where x > z limit 100,200",
                modelOf("tab").col("x", ColumnType.INT).col("y", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testSingleTableLimitLoHiExtraToken() throws Exception {
        assertSyntaxError("select x x, y y from tab where x > z limit 100,200 b", 51, "unexpected");
    }

    @Test
    public void testSingleTableNoWhereLimit() throws Exception {
        assertQuery(
                "select-choose x, y from (select [x, y] from tab) limit 100",
                "select x x, y y from tab limit 100",
                modelOf("tab").col("x", ColumnType.INT).col("y", ColumnType.INT)
        );
    }

    @Test
    public void testSpliceJoin() throws SqlException {
        assertQuery(
                "select-choose t.timestamp timestamp, t.tag tag, q.timestamp timestamp1 from (select [timestamp, tag] from trades t timestamp (timestamp) splice join select [timestamp] from quotes q timestamp (timestamp) post-join-where tag = null) t",
                "trades t splice join quotes q where tag = null",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL),
                modelOf("quotes").timestamp()
        );
    }

    @Test
    public void testSpliceJoinColumnAliasNull() throws SqlException {
        assertQuery(
                "select-choose customerId, kk, count from (select-group-by [customerId, kk, count() count] customerId, kk, count() count from (select-choose [c.customerId customerId, o.customerId kk] c.customerId customerId, o.customerId kk from (select [customerId] from customers c splice join select [customerId] from orders o on o.customerId = c.customerId post-join-where o.customerId = null) c) c) limit 10",
                "(select c.customerId, o.customerId kk, count() from customers c" +
                        " splice join orders o on c.customerId = o.customerId) " +
                        " where kk = null limit 10",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testSpliceJoinNullFilter() throws SqlException {
        assertQuery(
                "select-choose t.timestamp timestamp, t.tag tag, q.x x, q.timestamp timestamp1 from (select [timestamp, tag] from trades t timestamp (timestamp) splice join select [x, timestamp] from quotes q timestamp (timestamp) post-join-where x = null) t",
                "trades t splice join quotes q where x = null",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL),
                modelOf("quotes").col("x", ColumnType.SYMBOL).timestamp()
        );
    }

    @Test
    public void testSpliceJoinOrder() throws Exception {
        assertQuery(
                "select-choose c.customerId customerId, e.employeeId employeeId, o.customerId customerId1 from (select [customerId] from customers c splice join select [employeeId] from employees e on e.employeeId = c.customerId join select [customerId] from orders o on o.customerId = c.customerId) c",
                "customers c" +
                        " splice join employees e on c.customerId = e.employeeId" +
                        " join orders o on c.customerId = o.customerId",
                modelOf("customers").col("customerId", ColumnType.SYMBOL),
                modelOf("employees").col("employeeId", ColumnType.STRING),
                modelOf("orders").col("customerId", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testSpliceJoinSubQuery() throws Exception {
        // execution order must be (src: SQL Server)
        //        1. FROM
        //        2. ON
        //        3. JOIN
        //        4. WHERE
        //        5. GROUP BY
        //        6. WITH CUBE or WITH ROLLUP
        //        7. HAVING
        //        8. SELECT
        //        9. DISTINCT
        //        10. ORDER BY
        //        11. TOP
        //
        // which means "where" clause for "e" table has to be explicitly as post-join-where
        assertQuery(
                "select-choose c.customerId customerId, e.blah blah, e.lastName lastName, e.employeeId employeeId, e.timestamp timestamp, o.customerId customerId1 from (select [customerId] from customers c splice join select [blah, lastName, employeeId, timestamp] from (select-virtual ['1' blah, lastName, employeeId, timestamp] '1' blah, lastName, employeeId, timestamp from (select [lastName, employeeId, timestamp] from employees) order by lastName) e on e.employeeId = c.customerId post-join-where e.lastName = 'x' and e.blah = 'y' join select [customerId] from orders o on o.customerId = c.customerId) c",
                "customers c" +
                        " splice join (select '1' blah, lastName, employeeId, timestamp from employees order by lastName) e on c.customerId = e.employeeId" +
                        " join orders o on c.customerId = o.customerId where e.lastName = 'x' and e.blah = 'y'",
                modelOf("customers")
                        .col("customerId", ColumnType.SYMBOL),
                modelOf("employees")
                        .col("employeeId", ColumnType.STRING)
                        .col("lastName", ColumnType.STRING)
                        .col("timestamp", ColumnType.TIMESTAMP),
                modelOf("orders")
                        .col("customerId", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testSpliceJoinSubQuerySimpleAlias() throws Exception {
        assertQuery(
                "select-choose c.customerId customerId, a.blah blah, a.lastName lastName, a.customerId customerId1, a.timestamp timestamp from (select [customerId] from customers c splice join select [blah, lastName, customerId, timestamp] from (select-virtual ['1' blah, lastName, customerId, timestamp] '1' blah, lastName, customerId, timestamp from (select-choose [lastName, employeeId customerId, timestamp] lastName, employeeId customerId, timestamp from (select [lastName, employeeId, timestamp] from employees)) order by lastName) a on a.customerId = c.customerId) c",
                "customers c" +
                        " splice join (select '1' blah, lastName, employeeId customerId, timestamp from employees order by lastName) a on (customerId)",
                modelOf("customers")
                        .col("customerId", ColumnType.SYMBOL),
                modelOf("employees")
                        .col("employeeId", ColumnType.STRING)
                        .col("lastName", ColumnType.STRING)
                        .col("timestamp", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testSpliceJoinSubQuerySimpleNoAlias() throws Exception {
        assertQuery(
                "select-choose c.customerId customerId, _xQdbA0.blah blah, _xQdbA0.lastName lastName, _xQdbA0.customerId customerId1, _xQdbA0.timestamp timestamp from (select [customerId] from customers c splice join select [blah, lastName, customerId, timestamp] from (select-virtual ['1' blah, lastName, customerId, timestamp] '1' blah, lastName, customerId, timestamp from (select-choose [lastName, employeeId customerId, timestamp] lastName, employeeId customerId, timestamp from (select [lastName, employeeId, timestamp] from employees)) order by lastName) _xQdbA0 on _xQdbA0.customerId = c.customerId) c",
                "customers c" +
                        " splice join (select '1' blah, lastName, employeeId customerId, timestamp from employees order by lastName) on (customerId)",
                modelOf("customers").col("customerId", ColumnType.SYMBOL),
                modelOf("employees")
                        .col("employeeId", ColumnType.STRING)
                        .col("lastName", ColumnType.STRING)
                        .col("timestamp", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testSubQuery() throws Exception {
        assertQuery(
                "select-choose x, y from (select-choose [x, y] x, y from (select [x, y] from tab t2 where x > 100 latest on ts partition by x) t2 where y > 0) t1",
                "select x, y from (select x, y from tab t2 where x > 100 latest on ts partition by x) t1 where y > 0",
                modelOf("tab").timestamp("ts").col("x", ColumnType.INT).col("y", ColumnType.INT)
        );
    }

    @Test
    public void testSubQueryAliasWithSpace() throws Exception {
        assertQuery(
                "select-choose x, a from (select-choose [x, a] x, a from (select [x, a] from x where a > 1 and x > 1)) 'b a'",
                "(x where a > 1) 'b a' where x > 1",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .col("a", ColumnType.INT)
        );
    }

    @Test
    public void testSubQueryAsArg() throws Exception {
        assertQuery(
                "select-choose customerId from (select [customerId] from customers where (select-choose orderId from (select [orderId] from orders)) > 1)",
                "select * from customers where (select * from orders) > 1",
                modelOf("orders").col("orderId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT)
        );
    }

    @Test
    public void testSubQueryInSelectListKeepsPrecedingAliases() throws Exception {
        // The explicit alias s precedes the column that holds the sub-query. The sub-query's select
        // clause must leave that alias in place, so the plain column s still gets the unique alias s1.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('a', 1, '2024-01-01T00:00:00.000000Z'),
                        ('b', 2, '2024-01-01T00:00:01.000000Z'),
                        ('c', 3, '2024-01-01T00:00:02.000000Z')
                    """);
            execute("CREATE TABLE lookup (s SYMBOL, s2 SYMBOL)");
            execute("INSERT INTO lookup VALUES ('a', 'b')");
            assertQuery("SELECT x AS s, s, s IN (SELECT s FROM lookup) matched FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\ts1\tmatched
                            1\ta\ttrue
                            2\tb\tfalse
                            3\tc\tfalse
                            """);
        });
    }

    @Test
    public void testSubQueryInSelectListKeepsPrecedingColumnValues() throws Exception {
        // The sub-query's select clause must not take s from the enclosing select list. Otherwise the
        // result loses s, and IN tests lookup.s instead of lookup.s2.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('a', 1, '2024-01-01T00:00:00.000000Z'),
                        ('b', 2, '2024-01-01T00:00:01.000000Z'),
                        ('c', 3, '2024-01-01T00:00:02.000000Z')
                    """);
            execute("CREATE TABLE lookup (s SYMBOL, s2 SYMBOL)");
            execute("INSERT INTO lookup VALUES ('a', 'b')");
            assertQuery("SELECT s, s IN (SELECT s2 FROM lookup) matched FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tmatched
                            a\tfalse
                            b\ttrue
                            c\tfalse
                            """);
        });
    }

    @Test
    public void testSubQueryInSelectListKeepsPrecedingColumns() throws Exception {
        // SqlParser.parseSelectClause() re-enters for the sub-query while the enclosing select list
        // still holds ts. The sub-query must project only its own column, and the outer model must
        // keep ts.
        assertQuery(
                "select-virtual ts, s in (select-choose s from (select [s] from lookup)) matched from (select [ts, s] from t timestamp (ts))",
                "SELECT ts, s IN (SELECT s FROM lookup) matched FROM t",
                modelOf("t").col("s", ColumnType.SYMBOL).timestamp("ts"),
                modelOf("lookup").col("s", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testSubQueryInSelectListWithEmptyColumnList() throws Exception {
        // The columns that the enclosing select list accumulated before the sub-query must not count
        // as the sub-query's own columns.
        assertSyntaxError(
                "SELECT ts, s IN (SELECT FROM lookup) matched FROM t",
                24,
                "column expression expected",
                modelOf("t").col("s", ColumnType.SYMBOL).timestamp("ts"),
                modelOf("lookup").col("s", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testSubQueryKeepOrderBy() throws SqlException {
        assertQuery(
                "select-choose x from (select-choose [x] x from (select [x] from a) order by x)",
                "select x from (select * from a order by x)",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("y", ColumnType.INT),
                modelOf("c").col("z", ColumnType.INT)
        );
    }

    @Test
    public void testSubQueryLimitLoHi() throws Exception {
        assertQuery(
                "select-choose x, y from (select [x, y] from (select-choose [y, x] x, y from (select [y, x, z] from tab where x > z) limit 100,200) _xQdbA1 where x = y) limit 150",
                "(select x x, y y from tab where x > z limit 100,200) where x = y limit 150",
                modelOf("tab").col("x", ColumnType.INT).col("y", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testSubQueryModeNestedCorruption() throws Exception {
        // Known bug: nested parseAsSubQuery calls corrupt the subQueryMode flag.
        // parseAsSubQuery sets subQueryMode=true on entry and unconditionally
        // resets it to false in the finally block. With 3+ nesting levels, the
        // inner finally resets the flag while the outer subquery is still being
        // parsed, causing "unexpected token [)]" for a valid query.
        //
        // Both the naive save/restore fix and the counter-based fix break 39
        // other parser tests because subQueryMode's reset-to-false behavior is
        // relied upon by other parsing paths in non-obvious ways. A proper fix
        // requires a deeper refactor of how the parser tracks parenthesis context.
        assertSyntaxError(
                "SELECT * FROM (SELECT (SELECT x FROM (SELECT x FROM long_sequence(1))) + 0)",
                74,
                "unexpected token"
        );
    }

    @Test
    public void testSubQueryNotAllowedInNamedWindowPartitionBy() throws Exception {
        assertSyntaxError(
                "SELECT ts, row_number() OVER w rn FROM t WINDOW w AS (PARTITION BY s IN (SELECT s FROM lookup))",
                73,
                "query is not allowed here",
                modelOf("t").col("s", ColumnType.SYMBOL).timestamp("ts"),
                modelOf("lookup").col("s", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testSubQueryNotAllowedInPgCastType() throws Exception {
        // The right-hand side of :: names a type. The function parser and the cast rewrites read
        // it by its token, which a sub-query does not have.
        assertSyntaxError("SELECT 1 :: (SELECT 1)", 13, "query is not allowed here");
        assertSyntaxError("SELECT 1 :: INT :: (SELECT 1)", 20, "query is not allowed here");
        assertSyntaxError("SELECT 1 :: (SELECT 1) :: INT", 13, "query is not allowed here");
        assertSyntaxError("SELECT json_extract('{\"a\":1}', '$.a') :: (SELECT 1)", 42, "query is not allowed here");
        // a declared value goes through the same rewrite
        assertSyntaxError("DECLARE @x := 1 :: (SELECT 1) SELECT @x", 20, "query is not allowed here");
    }

    @Test
    public void testSubQueryNotAllowedInSampleByFill() throws Exception {
        // The optimiser and the code generator read FILL values by their tokens, which a
        // sub-query does not have.
        assertSyntaxError(
                "SELECT ts, count() FROM t SAMPLE BY 12h FILL((SELECT 1))",
                46,
                "query is not allowed here",
                modelOf("t").col("x", ColumnType.INT).timestamp("ts")
        );
        assertSyntaxError(
                "SELECT ts, count(), sum(x) FROM t SAMPLE BY 12h FILL(PREV, (SELECT 1))",
                60,
                "query is not allowed here",
                modelOf("t").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testSubQueryNotAllowedInWindowFrameBound() throws Exception {
        assertSyntaxError(
                "SELECT ts, sum(x) OVER (ORDER BY ts ROWS BETWEEN (SELECT 1) PRECEDING AND CURRENT ROW) total FROM t",
                50,
                "query is not allowed here",
                modelOf("t").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testSubQueryNotAllowedInWindowOrderBy() throws Exception {
        assertSyntaxError(
                "SELECT ts, row_number() OVER (ORDER BY s IN (SELECT s FROM lookup)) rn FROM t",
                45,
                "query is not allowed here",
                modelOf("t").col("s", ColumnType.SYMBOL).timestamp("ts"),
                modelOf("lookup").col("s", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testSubQueryNotAllowedInWindowPartitionBy() throws Exception {
        // The window spec parser does not register the sub-query for optimisation, so the query
        // cannot run. It must fail with a positioned error rather than an internal assertion.
        assertSyntaxError(
                "SELECT ts, row_number() OVER (PARTITION BY s IN (SELECT s FROM lookup)) rn FROM t",
                49,
                "query is not allowed here",
                modelOf("t").col("s", ColumnType.SYMBOL).timestamp("ts"),
                modelOf("lookup").col("s", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testSubQueryNotAllowedInWindowPartitionByComparison() throws Exception {
        assertSyntaxError(
                "SELECT ts, row_number() OVER (PARTITION BY s = (SELECT s FROM lookup LIMIT 1)) rn FROM t",
                48,
                "query is not allowed here",
                modelOf("t").col("s", ColumnType.SYMBOL).timestamp("ts"),
                modelOf("lookup").col("s", ColumnType.SYMBOL)
        );
    }

    @Test
    public void testSubQuerySyntaxError() throws Exception {
        assertSyntaxError("select x from (select tab. tab where x > 10 t1)", 26, "'*' or column name expected");
    }

    @Test
    public void testTableListToCrossJoin() throws Exception {
        assertQuery(
                "select-choose a.x x from (select [x] from a a join select [x] from c on c.x = a.x) a",
                "select a.x from a a, c where a.x = c.x",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("x", ColumnType.INT),
                modelOf("c").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testTableNameAsArithmetic() throws Exception {
        assertSyntaxError(
                "select x from 'tab' + 1",
                20,
                "function, literal or constant is expected",
                modelOf("tab").col("x", ColumnType.INT)
        );
        assertSyntaxError(
                "select x from tab() select * from query_activity()",
                20,
                "function, literal or constant is expected",
                modelOf("tab").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testTableNameCannotOpen() throws Exception {
        TableModel[] tableModels = new TableModel[]{modelOf("tab").col("x", ColumnType.INT)};

        AtomicInteger failureCountDown = new AtomicInteger(tableModels.length + 1);

        AbstractCairoTest.ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.endsWithAscii(name, TableUtils.META_FILE_NAME)) {
                    if (failureCountDown.decrementAndGet() <= 0) {
                        return -1;
                    }
                }
                return super.openRO(name);
            }
        };
        AbstractCairoTest.spinLockTimeout = 50;
        assertMemoryLeak(() -> {
            try {
                try {
                    for (int i = 0, n = tableModels.length; i < n; i++) {
                        TestUtils.createTable(engine, tableModels[i]);
                    }
                    engine.select("select * from tab", sqlExecutionContext);
                    Assert.fail("Exception expected");
                } catch (SqlException e) {
                    Assert.assertEquals(14, e.getPosition());
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not open");
                }
            } finally {
                try (Path path = new Path()) {
                    for (int i = 0, n = tableModels.length; i < n; i++) {
                        TableModel tableModel = tableModels[i];
                        TableToken tableToken = engine.verifyTableName(tableModel.getName());
                        path.of(tableModel.getConfiguration().getDbRoot()).concat(tableToken).slash$();
                        Assert.assertTrue(configuration.getFilesFacade().rmdir(path));
                    }
                }
            }
        });
    }

    @Test
    public void testTableNameJustNoRowidMarker() throws Exception {
        assertSyntaxError(
                "select * from '*!*'",
                14,
                "come on"
        );
    }

    @Test
    public void testTableNameLocked() throws Exception {
        assertMemoryLeak(() -> {
            String dirName = "tab" + TableUtils.SYSTEM_TABLE_NAME_SUFFIX;
            TableToken tableToken = new TableToken("tab", dirName, null, 1 + getSystemTablesCount(engine), false, false, false);
            CharSequence lockedReason = engine.lockAll(tableToken, "testing", true);
            Assert.assertNull(lockedReason);
            try {
                TableModel[] tableModels = new TableModel[]{modelOf("tab").col("x", ColumnType.INT)};
                try {
                    try {
                        for (int i = 0, n = tableModels.length; i < n; i++) {
                            AbstractCairoTest.create(tableModels[i]);
                        }
                        select("select * from tab").close();
                        Assert.fail("Exception expected");
                    } catch (SqlException e) {
                        Assert.assertEquals(14, e.getPosition());
                        TestUtils.assertContains(e.getFlyweightMessage(), "table is locked");
                        // the view compiler tells a lock from other errors by the flag
                        Assert.assertTrue(e.isTableLocked());
                        Assert.assertFalse(e.isTableBusy());
                        Assert.assertEquals(0, e.getErrorCode());
                    }
                } finally {
                    try (Path path = new Path()) {
                        for (int i = 0, n = tableModels.length; i < n; i++) {
                            TableModel tableModel = tableModels[i];
                            TableToken tableToken1 = engine.verifyTableName(tableModel.getName());
                            path.of(tableModel.getConfiguration().getDbRoot()).concat(tableToken1).slash$();
                            configuration.getFilesFacade().rmdir(path);
                        }
                    }
                }
            } finally {
                engine.unlock(securityContext, tableToken, null, false);
            }
        });
    }

    @Test
    public void testTableNameReserved() throws Exception {
        try (Path path = new Path()) {
            String dirName = "tab" + TableUtils.SYSTEM_TABLE_NAME_SUFFIX;
            configuration.getFilesFacade().touch(path.of(root).concat(dirName).$());
        }

        assertSyntaxError(
                "select * from tab",
                14,
                "table does not exist [table=tab]" // creating folder does not reserve table name anymore
        );
    }

    @Test
    public void testTableNameWithNoRowidMarker() throws SqlException {
        assertQuery(
                "select-choose x from (select [x] from *!*tab)",
                "select * from '*!*tab'",
                modelOf("tab").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testTimestampOffsetDetectedWithoutExplicitTimestampClause() throws Exception {
        // Verify ts_offset is detected even without explicit timestamp(ts) clause
        // The ts_offset ('h', 1, 0) indicates: unit='h', offset=1 (inverse of -1), column_index=0
        assertQuery(
                "select-choose ts, price, amount from (select-virtual [dateadd('h', -(1), timestamp) ts, price, amount] dateadd('h', -(1), timestamp) ts, price, amount from (select [timestamp, price, amount] from trades timestamp (timestamp)) ts_offset ('h', 1, 0))",
                "SELECT * FROM (SELECT dateadd('h', -1, timestamp) as ts, price, amount FROM trades)",
                modelOf("trades").col("price", ColumnType.DOUBLE).col("amount", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampOnSubQuery() throws Exception {
        assertQuery(
                "select-choose x from (select-choose [x] x, y from (select [x, y] from a b where x > y) b) timestamp (x)",
                "select x from (a b) timestamp(x) where x > y",
                modelOf("a").col("x", ColumnType.INT).col("y", ColumnType.INT)
        );
    }

    @Test
    public void testTimestampOnTable() throws Exception {
        assertQuery(
                "select-choose x from (select [x, y] from a b timestamp (x) where x > y) b",
                "select x from a b timestamp(x) where x > y",
                modelOf("a")
                        .col("x", ColumnType.TIMESTAMP)
                        .col("y", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testTimestampPredicateBetween() throws Exception {
        // BETWEEN predicate on transformed timestamp
        // Note: BETWEEN is represented as between(col, (lo, hi)) in the model
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-virtual [dateadd('h', -(1), timestamp) ts, price] dateadd('h', -(1), timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp) where and_offset(timestamp between ('2022-01-01', '2022-12-31'), 'h', 1)) ts_offset ('h', 1, 0)) timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('h', -1, timestamp) as ts, price FROM trades) timestamp (ts)) WHERE ts BETWEEN '2022-01-01' AND '2022-12-31'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    // Tests for and_offset rewrite when pushing timestamp predicates through virtual models with dateadd offset
    // Predicates are wrapped in and_offset and reference the real 'timestamp' column (not the virtual 'ts' column)
    // The and_offset wrapper allows WhereClauseParser to apply the inverse offset when extracting intervals

    @Test
    public void testTimestampPredicateMergeInnerAndOuterWithOffset() throws Exception {
        // Test merging predicates from both inner and outer queries:
        // - Inner query has WHERE timestamp > '2022-01-01' (on original timestamp)
        // - Outer query has WHERE ts < '2022-12-31' (on dateadd-transformed timestamp)
        // Both should be pushed to innermost model, with outer predicate wrapped in and_offset
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-virtual [dateadd('h', -(1), timestamp) ts, price] dateadd('h', -(1), timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp) where timestamp > '2022-01-01' and and_offset(timestamp < '2022-12-31', 'h', 1)) ts_offset ('h', 1, 0)) timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('h', -1, timestamp) as ts, price FROM trades WHERE timestamp > '2022-01-01') timestamp (ts)) WHERE ts < '2022-12-31'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicateMixedWithNonTimestampPredicate() throws Exception {
        // Mixed predicates: timestamp predicate should be wrapped in and_offset,
        // non-timestamp predicate (price > 100) should be pushed normally
        // Note: and_offset predicate comes first in the WHERE clause
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-virtual [dateadd('h', -(1), timestamp) ts, price] dateadd('h', -(1), timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp) where and_offset(timestamp in '2022', 'h', 1) and price > 100) ts_offset ('h', 1, 0)) timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('h', -1, timestamp) as ts, price FROM trades) timestamp (ts)) WHERE ts in '2022' AND price > 100",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicateMultipleDateaddColumns() throws Exception {
        // Multiple dateadd columns - only one can be the designated timestamp
        // ts1 is used as timestamp(ts1), so predicate on ts1 should be optimized
        assertQuery(
                "select-choose ts1, ts2, price from (select-choose [ts1, ts2, price] ts1, ts2, price from (select-virtual [dateadd('h', -(1), timestamp) ts1, dateadd('d', -(1), timestamp) ts2, price] dateadd('h', -(1), timestamp) ts1, dateadd('d', -(1), timestamp) ts2, price from (select [timestamp, price] from trades timestamp (timestamp) where and_offset(timestamp in '2022', 'h', 1)) ts_offset ('h', 1, 0)) timestamp (ts1))",
                "SELECT * FROM ((SELECT dateadd('h', -1, timestamp) as ts1, dateadd('d', -1, timestamp) as ts2, price FROM trades) timestamp (ts1)) WHERE ts1 in '2022'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicateMultipleOuterWithOffset() throws Exception {
        // Test multiple outer predicates on the transformed timestamp
        // Both ts > '2022-01-01' AND ts < '2022-12-31' should be wrapped in and_offset
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-virtual [dateadd('h', -(1), timestamp) ts, price] dateadd('h', -(1), timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp) where and_offset(timestamp > '2022-01-01', 'h', 1) and and_offset(timestamp < '2022-12-31', 'h', 1)) ts_offset ('h', 1, 0)) timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('h', -1, timestamp) as ts, price FROM trades) timestamp (ts)) WHERE ts > '2022-01-01' AND ts < '2022-12-31'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicateNestedDateaddNoPushdown() throws Exception {
        // Nested dateadd - too complex, should NOT optimize
        // dateadd('h', -1, dateadd('d', -1, timestamp)) - inner dateadd result is not the designated timestamp
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-virtual [dateadd('h', -(1), dateadd('d', -(1), timestamp)) ts, price] dateadd('h', -(1), dateadd('d', -(1), timestamp)) ts, price from (select [timestamp, price] from trades timestamp (timestamp)) where ts in '2022') timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('h', -1, dateadd('d', -1, timestamp)) as ts, price FROM trades) timestamp (ts)) WHERE ts in '2022'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicateNestedSubqueriesMultipleOffsetLevels() throws Exception {
        // Nested subqueries with multiple dateadd levels
        // Both levels should have ts_offset:
        // - Inner: ts_offset ('h', 1, 0) for dateadd('h', -1, timestamp)
        // - Outer: ts_offset ('d', 1, 0) for dateadd('d', -1, ts1) where ts1 is the inner timestamp column
        assertQuery(
                "select-choose ts2, price from (select-choose [ts2, price] ts2, price from (select-virtual [dateadd('d', -(1), ts1) ts2, price] dateadd('d', -(1), ts1) ts2, price from (select-choose [ts1, price] ts1, price from (select-virtual [dateadd('h', -(1), timestamp) ts1, price] dateadd('h', -(1), timestamp) ts1, price from (select [timestamp, price] from trades timestamp (timestamp)) ts_offset ('h', 1, 0)) timestamp (ts1)) ts_offset ('d', 1, 0)) timestamp (ts2))",
                "SELECT * FROM ((SELECT dateadd('d', -1, ts1) as ts2, price FROM ((SELECT dateadd('h', -1, timestamp) as ts1, price FROM trades) timestamp (ts1))) timestamp (ts2))",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicateNestedSubqueriesWithOuterPredicate() throws Exception {
        // Nested subqueries with predicate on outermost level
        // Predicate is pushed through ALL offset levels to the base table
        // The and_offset wrappers chain: and_offset(and_offset(original, 'd', 1), 'h', 1)
        assertQuery(
                "select-choose ts2, price from (select-choose [ts2, price] ts2, price from (select-virtual [dateadd('d', -(1), ts1) ts2, price] dateadd('d', -(1), ts1) ts2, price from (select-choose [ts1, price] ts1, price from (select-virtual [dateadd('h', -(1), timestamp) ts1, price] dateadd('h', -(1), timestamp) ts1, price from (select [timestamp, price] from trades timestamp (timestamp) where and_offset(and_offset(timestamp in '2022', 'd', 1), 'h', 1)) ts_offset ('h', 1, 0)) timestamp (ts1)) ts_offset ('d', 1, 0)) timestamp (ts2))",
                "SELECT * FROM ((SELECT dateadd('d', -1, ts1) as ts2, price FROM ((SELECT dateadd('h', -1, timestamp) as ts1, price FROM trades) timestamp (ts1))) timestamp (ts2)) WHERE ts2 in '2022'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicateNoPushdownNonConstantOffset() throws Exception {
        // With non-constant offset in dateadd, predicate stays at select-virtual level
        // (cannot use and_offset optimization)
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-virtual [dateadd('h', offset_val, timestamp) ts, price] dateadd('h', offset_val, timestamp) ts, price from (select [offset_val, timestamp, price] from trades timestamp (timestamp)) where ts in '2022') timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('h', offset_val, timestamp) as ts, price FROM trades) timestamp (ts)) WHERE ts in '2022'",
                modelOf("trades").col("price", ColumnType.DOUBLE).col("offset_val", ColumnType.INT).timestamp()
        );
    }

    @Test
    public void testTimestampPredicateNoPushdownNonDesignatedTimestamp() throws Exception {
        // dateadd on a non-designated timestamp column should NOT trigger optimization
        // The predicate stays at select-virtual level, no ts_offset
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-virtual [dateadd('h', -(1), other_ts) ts, price] dateadd('h', -(1), other_ts) ts, price from (select [other_ts, price] from trades timestamp (timestamp)) where ts in '2022') timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('h', -1, other_ts) as ts, price FROM trades) timestamp (ts)) WHERE ts in '2022'",
                modelOf("trades").col("price", ColumnType.DOUBLE).col("other_ts", ColumnType.TIMESTAMP).timestamp()
        );
    }

    @Test
    public void testTimestampPredicateNoPushdownWithoutDateadd() throws Exception {
        // Without dateadd, no and_offset wrapper is needed - regular predicate pushdown works.
        // The alias 'ts' is resolved to 'timestamp' and the predicate is pushed to the base table.
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-choose [timestamp ts, price] timestamp ts, price from (select [timestamp, price] from trades timestamp (timestamp) where timestamp in '2022')) timestamp (ts))",
                "SELECT * FROM ((SELECT timestamp as ts, price FROM trades) timestamp (ts)) WHERE ts in '2022'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicatePushdownWithDateaddOffsetRewrite() throws Exception {
        // Predicate should be pushed with and_offset wrapper referencing the real 'timestamp' column
        assertQuery(
                "select-choose ts, price, amount from (select-choose [ts, price, amount] ts, price, amount from (select-virtual [dateadd('h', -(1), timestamp) ts, price, amount] dateadd('h', -(1), timestamp) ts, price, amount from (select [timestamp, price, amount] from trades timestamp (timestamp) where and_offset(timestamp in '2022', 'h', 1)) ts_offset ('h', 1, 0)) timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('h', -1, timestamp) as ts, price, amount FROM trades) timestamp (ts)) WHERE ts in '2022'",
                modelOf("trades").col("price", ColumnType.DOUBLE).col("amount", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicatePushdownWithDayOffset() throws Exception {
        // Predicate pushed with and_offset wrapper (offset is +3 for -3 dateadd)
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-virtual [dateadd('d', -(3), timestamp) ts, price] dateadd('d', -(3), timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp) where and_offset(timestamp >= '2022-01-01', 'd', 3)) ts_offset ('d', 3, 0)) timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('d', -3, timestamp) as ts, price FROM trades) timestamp (ts)) WHERE ts >= '2022-01-01'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicatePushdownWithPositiveOffset() throws Exception {
        // Predicate pushed with and_offset wrapper (offset is -1 for +1 dateadd)
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-virtual [dateadd('h', 1, timestamp) ts, price] dateadd('h', 1, timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp) where and_offset(timestamp >= '2022-01-01', 'h', -1)) ts_offset ('h', -1, 0)) timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('h', 1, timestamp) as ts, price FROM trades) timestamp (ts)) WHERE ts >= '2022-01-01'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicateWithDifferentTimeUnits() throws Exception {
        // Test various time units: seconds, minutes, months
        // Using 's' for seconds
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-virtual [dateadd('s', -(30), timestamp) ts, price] dateadd('s', -(30), timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp) where and_offset(timestamp in '2022', 's', 30)) ts_offset ('s', 30, 0)) timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('s', -30, timestamp) as ts, price FROM trades) timestamp (ts)) WHERE ts in '2022'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicateWithLargeOffset() throws Exception {
        // Large offset value
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-virtual [dateadd('d', -(365), timestamp) ts, price] dateadd('d', -(365), timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp) where and_offset(timestamp in '2022', 'd', 365)) ts_offset ('d', 365, 0)) timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('d', -365, timestamp) as ts, price FROM trades) timestamp (ts)) WHERE ts in '2022'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicateWithMinuteUnit() throws Exception {
        // Using 'm' for minutes
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-virtual [dateadd('m', -(15), timestamp) ts, price] dateadd('m', -(15), timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp) where and_offset(timestamp in '2022', 'm', 15)) ts_offset ('m', 15, 0)) timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('m', -15, timestamp) as ts, price FROM trades) timestamp (ts)) WHERE ts in '2022'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicateWithMonthUnit() throws Exception {
        // Using 'M' for months - predicates are pushed down with calendar-aware offset handling
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-virtual [dateadd('M', -(1), timestamp) ts, price] dateadd('M', -(1), timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp) where and_offset(timestamp in '2022', 'M', 1)) ts_offset ('M', 1, 0)) timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('M', -1, timestamp) as ts, price FROM trades) timestamp (ts)) WHERE ts in '2022'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampPredicateWithZeroOffset() throws Exception {
        // Zero offset in dateadd - essentially a no-op but should still be detected
        // offset value is 0 (inverse of 0)
        assertQuery(
                "select-choose ts, price from (select-choose [ts, price] ts, price from (select-virtual [dateadd('h', 0, timestamp) ts, price] dateadd('h', 0, timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp) where and_offset(timestamp in '2022', 'h', 0)) ts_offset ('h', 0, 0)) timestamp (ts))",
                "SELECT * FROM ((SELECT dateadd('h', 0, timestamp) as ts, price FROM trades) timestamp (ts)) WHERE ts in '2022'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testTimestampWithTimezoneCast() throws Exception {
        assertQuery(
                "select-virtual t::timestamp cast from (select [t] from x)",
                "select cast(t as timestamp with time zone) from x",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testTimestampWithTimezoneCastInSelect() throws Exception {
        assertQuery(
                "select-virtual '2005-04-02 12:00:00-07'::timestamp col from (x)",
                "select cast('2005-04-02 12:00:00-07' as timestamp with time zone) col from x",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testTimestampWithTimezoneConstPrefix() throws Exception {
        assertQuery(
                "select-choose t, tt from (select [t, tt] from x where t > '2005-04-02 12:00:00-07'::timestamp)",
                "select * from x where t > timestamp with time zone '2005-04-02 12:00:00-07'",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testTimestampWithTimezoneConstPrefixInInsert() throws Exception {
        assertInsertQuery(
                modelOf("test").col("test_timestamp", ColumnType.TIMESTAMP).col("test_value", ColumnType.STRING));
    }

    @Test
    public void testTimestampWithTimezoneConstPrefixInSelect() throws Exception {
        assertQuery(
                "select-virtual '2005-04-02 12:00:00-07'::timestamp alias from (x)",
                "select timestamp with time zone '2005-04-02 12:00:00-07' \"alias\" from x",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testTimestampWithTimezoneConstPrefixInsideCast() throws Exception {
        assertQuery(
                "select-choose t, tt from (select [t, tt] from x where t > '2005-04-02 12:00:00-07'::timestamp::DATE)",
                "select * from x where t > CAST(timestamp with time zone '2005-04-02 12:00:00-07' as DATE)",
                modelOf("x").col("t", ColumnType.TIMESTAMP).col("tt", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testTooManyArgumentsInWindowFunction() throws Exception {
        assertQuery("select row_number(1,2,3) over (partition by symbol) from trades")
                .ddl("create table trades " +
                        "(" +
                        " price double," +
                        " symbol symbol," +
                        " ts timestamp" +
                        ") timestamp(ts) partition by day")
                .fails(7, "wrong number of arguments for function `row_number`");
    }

    @Test
    public void testTooManyColumnsEdgeInOrderBy() throws Exception {
        TableModel model = modelOf("x");
        for (int i = 0; i < SqlParser.MAX_ORDER_BY_COLUMNS - 1; i++) {
            model.col("f" + i, ColumnType.INT);
        }
        AbstractCairoTest.create(model);

        StringBuilder b = new StringBuilder();
        b.append("x order by ");
        for (int i = 0; i < SqlParser.MAX_ORDER_BY_COLUMNS - 1; i++) {
            if (i > 0) {
                b.append(',');
            }
            b.append('f').append(i);
        }
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            IQueryModel st = (IQueryModel) compiler.generateExecutionModel(b, sqlExecutionContext);
            Assert.assertEquals(SqlParser.MAX_ORDER_BY_COLUMNS - 1, st.getOrderBy().size());
        }
    }

    @Test
    public void testTooManyColumnsInOrderBy() throws Exception {
        assertMemoryLeak(() -> {
            StringBuilder b = new StringBuilder();
            b.append("x order by ");
            for (int i = 0; i < SqlParser.MAX_ORDER_BY_COLUMNS; i++) {
                if (i > 0) {
                    b.append(',');
                }
                b.append('f').append(i);
            }
            try {
                select(b).close();
                Assert.fail();
            } catch (SqlException e) {
                TestUtils.assertEquals("Too many columns", e.getFlyweightMessage());
            }
        });
    }

    @Test
    public void testTwoWindowColumns() throws Exception {
        assertQuery(
                "select-window a, b, f(c) my over (partition by b order by ts), d(c) d over () " +
                        "from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts) my, d(c) over() from xyz",
                modelOf("xyz")
                        .col("c", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("a", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testUnbalancedBracketInSubQuery() throws Exception {
        assertSyntaxError("select x from (tab where x > 10 t1", 32, "expected");
    }

    @Test
    public void testUnbalancedRightParenthesesThrowsCorrectErrorMessage() throws Exception {
        assertSyntaxError("SELECT a,b+c) from t1;", 12,
                "unexpected token [)]"
        );
        assertSyntaxError("SELECT ts, col6 AS a1, CASE WHEN col5 <> '192.168.150.217' THEN 754326 WHEN col1 = false THEN '' " +
                        "WHEN ts <= ''''qocvwy'''' THEN col4 ELSE sym END, col4, -109639495026, '1986-05-10T21:39:17Z', '" +
                        "2026-07-22T10:32:41.213795Z',) col2 AS a2, 'p', 0.0 AS a3 FROM t1 a4 LT JOIN t2 " +
                        "a5 ON a4.timestamp = a5.timestamp LEFT OUTER JOIN t3 ON a4.col3 = t3.col3 LEFT col7 <= false " +
                        "OR a4.sym <> col2 GROUP BY a5.col4, col4, a5.col7, col10 ORDER BY col7 ASC NULLS FIRST, a5.col10 DESC," +
                        " a5.col3 DESC NULLS FIRST, 3 DESC LIMIT 194", 112,
                "'then' expected"
        );
        // the same statement with 'qocvwy' in place of the stray qocvwy
        assertSyntaxError("SELECT ts, col6 AS a1, CASE WHEN col5 <> '192.168.150.217' THEN 754326 WHEN col1 = false THEN '' " +
                        "WHEN ts <= 'qocvwy' THEN col4 ELSE sym END, col4, -109639495026, '1986-05-10T21:39:17Z', '" +
                        "2026-07-22T10:32:41.213795Z',) col2 AS a2, 'p', 0.0 AS a3 FROM t1 a4 LT JOIN t2 " +
                        "a5 ON a4.timestamp = a5.timestamp LEFT OUTER JOIN t3 ON a4.col3 = t3.col3 LEFT col7 <= false " +
                        "OR a4.sym <> col2 GROUP BY a5.col4, col4, a5.col7, col10 ORDER BY col7 ASC NULLS FIRST, a5.col10 DESC," +
                        " a5.col3 DESC NULLS FIRST, 3 DESC LIMIT 194", 216,
                "unexpected token [)]"
        );

        // Verify ) in CREATE TABLE AS SELECT context is treated as closing the outer paren,
        // not as an unbalanced paren - this confirms the createTableMode flag works correctly
        assertSyntaxError("CREATE TABLE t2 AS (SELECT a,b+c) FROM t1)", 34,
                "unexpected token [FROM]"
        );

        // Same test with nested parentheses inside expression
        assertSyntaxError("CREATE TABLE t2 AS (SELECT a, (b+c)) FROM t1)", 37,
                "unexpected token [FROM]"
        );

        // Verify ) in CREATE VIEW context is treated correctly - confirms createViewMode flag works
        assertSyntaxError("CREATE VIEW v1 AS (SELECT a,b+c) FROM t1)", 33,
                "unexpected token [FROM]"
        );

        // Verify ) in subquery context is treated correctly - confirms subQueryMode flag works
        assertSyntaxError("SELECT * FROM (SELECT a,b+c) WHERE 1=1)", 38,
                "unexpected token [)]"
        );
    }

    @Test
    public void testUndefinedBindVariables() throws SqlException {
        assertQuery(
                "select-virtual $1 + 1 column, $2 $2, $3 $3 from (long_sequence(10))",
                "select $1+1, $2, $3 from long_sequence(10)"
        );
    }

    @Test
    public void testUnderTerminatedOver() throws Exception {
        assertSyntaxError("select a,b, f(c) over (partition by b order by ts from xyz", 50, "expected");
    }

    @Test
    public void testUnderTerminatedOver2() throws Exception {
        assertSyntaxError("select a,b, f(c) over (partition by b order by ts", 47, "')' expected to close window specification");
    }

    @Test
    public void testUnexpectedDotInCaseStatement() throws Exception {
        assertSyntaxError("SELECT CASE WHEN . THEN 1 ELSE 1 END", 17, "unexpected dot");
        assertSyntaxError("SELECT CASE WHEN True THEN . ELSE 1 END", 27, "unexpected dot");
        assertSyntaxError("SELECT CASE WHEN True THEN 1 ELSE . END", 34, "unexpected dot");

        assertQuery("select-virtual case when True then 1.0f else 1 end case from (long_sequence(1))", "SELECT CASE WHEN True THEN 1.0f ELSE 1 END");
        assertQuery("select-virtual case when True then 'a.b' else '1' end case from (long_sequence(1))", "SELECT CASE WHEN True THEN 'a.b' ELSE '1' END");
        assertQuery("select-virtual case when True then x else '1' end case from (select [x] from long_sequence(1) a) a", "SELECT CASE WHEN True THEN \"a.x\" ELSE '1' END from long_sequence(1) a");
        assertQuery("select-virtual case when True then x else 1 end case from (select [x] from long_sequence(1) a) a", "SELECT CASE WHEN True THEN a.x ELSE 1 END from long_sequence(1) a");
    }

    @Test
    public void testUnexpectedTokenInWindowFunction() throws Exception {
        assertSyntaxError("select a,b, f(c) over (by b order by ts) from xyz", 23, "expected");
    }

    @Test
    public void testUnion() throws SqlException {
        assertQuery(
                "select-choose [x] x from (select [x] from a) union select-choose [y] y from (select [y] from b) union select-choose [z] z from (select [z] from c)",
                "select * from a union select * from b union select * from c",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("y", ColumnType.INT),
                modelOf("c").col("z", ColumnType.INT)
        );
    }

    @Test
    public void testUnionAllInSubQuery() throws SqlException {
        assertQuery(
                "select-choose x from (select-choose [x] x from (select [x] from a) union select-choose [y] y from (select [y] from b) union all select-choose [z] z from (select [z] from c))",
                "select x from (select * from a union select * from b union all select * from c)",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("y", ColumnType.INT),
                modelOf("c").col("z", ColumnType.INT)
        );
    }

    @Test
    public void testUnionColumnMisSelection() throws SqlException {
        assertQuery(
                "select-virtual ts, futures_price, 0.0 spot_price from (select-group-by [ts, avg(bid_price) futures_price] ts, avg(bid_price) futures_price from (select [ts, bid_price, market_type] from market_updates timestamp (ts) where market_type = 'futures') sample by 1m) union all select-virtual ts, 0.0 futures_price, spot_price from (select-group-by [ts, avg(bid_price) spot_price] ts, avg(bid_price) spot_price from (select [ts, bid_price, market_type] from market_updates timestamp (ts) where market_type = 'spot') sample by 1m)",
                """
                        select\s
                            ts,\s
                            avg(bid_price) AS futures_price,\s
                            0.0 AS spot_price\s
                        FROM market_updates\s
                        WHERE market_type = 'futures'\s
                        SAMPLE BY 1m ALIGN TO FIRST OBSERVATION
                        UNION ALL
                        SELECT\s
                            ts,\s
                            0.0 AS futures_price,\s
                            avg(bid_price) AS spot_price
                        FROM market_updates
                        WHERE market_type = 'spot'\s
                        SAMPLE BY 1m ALIGN TO FIRST OBSERVATION""",
                modelOf("market_updates")
                        .col("bid_price", ColumnType.DOUBLE)
                        .col("market_type", ColumnType.SYMBOL)
                        .timestamp("ts")
        );
    }

    @Test
    public void testUnionDifferentColumnCount() throws Exception {
        assertSyntaxError(
                "select x from (select * from a union select * from b union all select sum(z) from (c order by t) timestamp(t) sample by 6h align to first observation) order by x",
                63,
                "queries have different number of columns",
                modelOf("a").col("x", ColumnType.INT).col("t", ColumnType.TIMESTAMP),
                modelOf("b").col("y", ColumnType.INT).col("t", ColumnType.TIMESTAMP),
                modelOf("c").col("z", ColumnType.INT).col("t", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testUnionDistinct() throws SqlException {
        assertQuery(
                "select-choose [x] x from (select [x] from a) union select-choose [y] y from (select [y] from b) union select-choose [z] z from (select [z] from c)",
                "select * from a union distinct select * from b union select * from c",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("y", ColumnType.INT),
                modelOf("c").col("z", ColumnType.INT)
        );
    }

    @Test
    public void testUnionJoinReorder3() throws Exception {
        assertQueryWithOuterJoinType(
                // LEFT keeps every master row, so the col=col WHERE on inner-joined d pushes into d.
                "select-virtual [1 1, 2 2, 3 3, 4 4, 5 5, 6 6, 7 7, 8 8] 1 1, 2 2, 3 3, 4 4, 5 5, 6 6, 7 7, 8 8 from (long_sequence(1)) union " +
                        "select-choose [orders.orderId orderId, customers.customerId customerId, shippers.shipper shipper, d.orderId orderId1, d.productId productId, suppliers.supplier supplier, products.productId productId1, products.supplier supplier1] " +
                        "orders.orderId orderId, customers.customerId customerId, shippers.shipper shipper, d.orderId orderId1, d.productId productId, suppliers.supplier supplier, products.productId productId1, products.supplier supplier1 " +
                        "from (select [orderId] from orders " +
                        "join select [shipper] from shippers on shippers.shipper = orders.orderId " +
                        "join (select [orderId, productId] from orderDetails d where productId = orderId) d on d.productId = shippers.shipper and d.orderId = orders.orderId " +
                        "join select [productId, supplier] from products on products.productId = d.productId " +
                        "join select [supplier] from suppliers on suppliers.supplier = products.supplier " +
                        "join select [customerId] from customers outer-join-expression 1 = 1)",
                // RIGHT/FULL keep the non-equi customers join in its written place: the later INNER joins
                // consume its NULL-extended rows, so they run after it. d is then never NULL-extended, so
                // the WHERE pushes into d as it does for LEFT.
                "select-virtual [1 1, 2 2, 3 3, 4 4, 5 5, 6 6, 7 7, 8 8] 1 1, 2 2, 3 3, 4 4, 5 5, 6 6, 7 7, 8 8 from (long_sequence(1)) union " +
                        "select-choose [orders.orderId orderId, customers.customerId customerId, shippers.shipper shipper, d.orderId orderId1, d.productId productId, suppliers.supplier supplier, products.productId productId1, products.supplier supplier1] " +
                        "orders.orderId orderId, customers.customerId customerId, shippers.shipper shipper, d.orderId orderId1, d.productId productId, suppliers.supplier supplier, products.productId productId1, products.supplier supplier1 " +
                        "from (select [orderId] from orders " +
                        "join select [customerId] from customers outer-join-expression 1 = 1 " +
                        "join select [shipper] from shippers on shippers.shipper = orders.orderId " +
                        "join (select [orderId, productId] from orderDetails d where productId = orderId) d on d.productId = shippers.shipper and d.orderId = orders.orderId " +
                        "join select [productId, supplier] from products on products.productId = d.productId " +
                        "join select [supplier] from suppliers on suppliers.supplier = products.supplier)",
                "select 1, 2, 3, 4, 5, 6, 7, 8 from long_sequence(1)" +
                        " union " +
                        "orders" +
                        " #OUTER_JOIN_TYPE join customers on 1=1" +
                        " join shippers on shippers.shipper = orders.orderId" +
                        " join orderDetails d on d.orderId = orders.orderId and d.productId = shippers.shipper" +
                        " join suppliers on products.supplier = suppliers.supplier" +
                        " join products on d.productId = products.productId" +
                        " where d.productId = d.orderId",
                modelOf("orders").col("orderId", ColumnType.INT),
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orderDetails").col("orderId", ColumnType.INT).col("productId", ColumnType.INT),
                modelOf("products").col("productId", ColumnType.INT).col("supplier", ColumnType.INT),
                modelOf("suppliers").col("supplier", ColumnType.INT),
                modelOf("shippers").col("shipper", ColumnType.INT)
        );
    }

    @Test
    public void testUnionKeepOrderBy() throws SqlException {
        assertQuery(
                "select-choose x from (select-choose [x, z] x, z from (select-choose [x, z] x, z from (select [x, z] from a) union select-choose [x, z] x, z from (select [x, z] from b) union all select-choose [x, z] x, z from (select [x, z] from c)) order by z)",
                "select x from (select * from a union select * from b union all select * from c order by z)",
                modelOf("a").col("x", ColumnType.INT).col("z", ColumnType.INT),
                modelOf("b").col("x", ColumnType.INT).col("z", ColumnType.INT),
                modelOf("c").col("x", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testUnionKeepOrderByIndex() throws SqlException {
        assertQuery(
                "select-choose x from (select-choose [x] x from (select-choose [x] x from (select [x] from a) union select-choose [y] y from (select [y] from b) union all select-choose [z] z from (select [z] from c)) order by x)",
                "select x from (select * from a union select * from b union all select * from c order by 1)",
                modelOf("a").col("x", ColumnType.INT),
                modelOf("b").col("y", ColumnType.INT),
                modelOf("c").col("z", ColumnType.INT)
        );
    }

    @Test
    public void testUnionKeepOrderByWhenSampleByPresent() throws SqlException {
        assertQuery(
                "select-choose x from (select-choose [x, t] x, t from (select [x, t] from a) union select-choose [y, t] y, t from (select [y, t] from b) union all select-virtual ['a' k, sum] 'a' k, sum from (select-group-by [sum(z) sum] sum(z) sum from (select-choose [z, t] z, t from (select [z, t] from c) order by t) timestamp (t) sample by 6h)) order by x",
                "select x from " +
                        "(select * from a " +
                        "union " +
                        "select * from b " +
                        "union all " +
                        "select 'a' k, sum(z) from (c order by t) timestamp(t) sample by 6h align to first observation" +
                        ") order by x",
                modelOf("a").col("x", ColumnType.INT).col("t", ColumnType.TIMESTAMP),
                modelOf("b").col("y", ColumnType.INT).col("t", ColumnType.TIMESTAMP),
                modelOf("c").col("z", ColumnType.INT).col("t", ColumnType.TIMESTAMP)
        );

        assertQuery(
                "select-choose x from (select-choose [x, t] x, t from (select [x, t] from a) union select-choose [y, t] y, t from (select [y, t] from b) union all select-choose [k, sum] k, sum from (select-virtual ['a' k, sum] 'a' k, sum, t from (select-group-by [sum(z) sum, timestamp_floor_utc('6h', t, null, '00:00', null) t] sum(z) sum, timestamp_floor_utc('6h', t, null, '00:00', null) t from (select-choose [z, t] z, t from (select [z, t] from c) order by t) timestamp (t)))) order by x",
                "select x from " +
                        "(select * from a " +
                        "union " +
                        "select * from b " +
                        "union all " +
                        "select 'a' k, sum(z) from (c order by t) timestamp(t) sample by 6h align to calendar" +
                        ") order by x",
                modelOf("a").col("x", ColumnType.INT).col("t", ColumnType.TIMESTAMP),
                modelOf("b").col("y", ColumnType.INT).col("t", ColumnType.TIMESTAMP),
                modelOf("c").col("z", ColumnType.INT).col("t", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testUnionMoveWhereIntoSubQuery() throws Exception {
        assertQueryWithOuterJoinType(
                "select-virtual [1 1, 2 2, 3 3] 1 1, 2 2, 3 3 from (long_sequence(1)) " +
                        "union " +
                        "select-choose [c.customerId customerId, o.customerId customerId1, o.x x] c.customerId customerId, o.customerId customerId1, o.x x from " +
                        "(select [customerId] from customers c #OUTER_JOIN_TYPE join " +
                        "select [customerId, x] from (select-choose [customerId, x] customerId, x from " +
                        "(select [customerId, x] from orders o where x = 10 and customerId = 100) o) o on customerId = c.customerId where customerId = 100) c",
                "select-virtual [1 1, 2 2, 3 3] 1 1, 2 2, 3 3 from (long_sequence(1)) " +
                        "union " +
                        "select-choose [c.customerId customerId, o.customerId customerId1, o.x x] c.customerId customerId, o.customerId customerId1, o.x x from " +
                        "(select [customerId] from customers c #OUTER_JOIN_TYPE join " +
                        "select [customerId, x] from (select-choose [customerId, x] customerId, x from " +
                        "(select [customerId, x] from orders o where x = 10 and customerId = 100) o) o on customerId = c.customerId post-join-where c.customerId = 100) c",
                "select 1, 2, 3 from long_sequence(1)" +
                        " union " +
                        "customers c" +
                        " #OUTER_JOIN_TYPE join (orders o where o.x = 10) o on c.customerId = o.customerId" +
                        " where c.customerId = 100",
                modelOf("customers").col("customerId", ColumnType.INT),
                modelOf("orders")
                        .col("customerId", ColumnType.INT)
                        .col("x", ColumnType.INT)
        );
    }

    @Test
    public void testUnionRemoveOrderBy() throws SqlException {
        assertQuery(
                "select-choose x from (select-choose [x] x, z from (select-choose [x, z] x, z from (select [x, z] from a) union select-choose [x, z] x, z from (select [x, z] from b) union all select-choose [x, z] x, z from (select [x, z] from c))) order by x",
                "select x from (select * from a union select * from b union all select * from c order by z) order by x",
                modelOf("a").col("x", ColumnType.INT).col("z", ColumnType.INT),
                modelOf("b").col("x", ColumnType.INT).col("z", ColumnType.INT),
                modelOf("c").col("x", ColumnType.INT).col("z", ColumnType.INT)
        );
    }

    @Test
    public void testUnionRemoveRedundantOrderBy() throws SqlException {
        assertQuery(
                "select-choose x " +
                        "from (select-choose [x, t] x, t from (select [x, t] from a) " +
                        "union select-choose [y, t] y, t from (select [y, t] from b) " +
                        "union all select-virtual [1 1, sum] 1 1, sum from (select-group-by [sum(z) sum] sum(z) sum from (select-choose [z, t] z, t from (select [z, t] from c) order by t) timestamp (t) sample by 6h)) " +
                        "order by x",
                "select x from (select * from a union select * from b union all select 1, sum(z) from (c order by t, t) timestamp(t) sample by 6h align to first observation) order by x",
                modelOf("a").col("x", ColumnType.INT).col("t", ColumnType.TIMESTAMP),
                modelOf("b").col("y", ColumnType.INT).col("t", ColumnType.TIMESTAMP),
                modelOf("c").col("z", ColumnType.INT).col("t", ColumnType.TIMESTAMP)
        );
    }

    @Test
    public void testUnionSansSelect() throws Exception {
        assertQuery(
                "select-choose ts, x from (select-choose [ts, x] ts, x from (select [ts, x] from t1) union all select-choose [ts, x] ts, x from (select [ts, x] from t2))",
                "(t1 union all t2)",
                modelOf("t1").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT),
                modelOf("t2").col("ts", ColumnType.TIMESTAMP).col("x", ColumnType.INT)
        );
    }

    @Test
    public void testUnnestAsAlias() throws Exception {
        assertQuery(
                "select-choose u.val val from (select [arr] from t, unnest(t.arr) u(val))",
                "SELECT u.val FROM t, UNNEST(t.arr) AS u(val)",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestBadExpressionSeparator() throws Exception {
        assertSyntaxError(
                "SELECT u.val FROM t, UNNEST(t.arr JUNK) u(val)",
                34,
                "',' or ')' expected",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestColumnAliasMalformedSeparator() throws Exception {
        assertSyntaxError(
                "SELECT u.val FROM t, UNNEST(t.arr) u(val JUNK)",
                41,
                "',' or ')' expected",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestColumnAliasTooMany() throws Exception {
        assertSyntaxError(
                "SELECT u.val FROM t, UNNEST(t.arr) u(val, extra1, extra2)",
                42,
                "too many column aliases for UNNEST",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestColumnsMalformedSeparator() throws Exception {
        assertSyntaxError(
                "SELECT u.val FROM t, UNNEST(t.payload COLUMNS(val DOUBLE JUNK)) u",
                57,
                "',' or ')' expected",
                modelOf("t").col("payload", ColumnType.VARCHAR)
        );
    }

    @Test
    public void testUnnestColumnsUnknownType() throws Exception {
        assertSyntaxError(
                "SELECT u.val FROM t, UNNEST(t.payload COLUMNS(val FOOBAR)) u",
                50,
                "unknown type",
                modelOf("t").col("payload", ColumnType.VARCHAR)
        );
    }

    @Test
    public void testUnnestColumnsUnsupportedType() throws Exception {
        assertSyntaxError(
                "SELECT u.val FROM t, UNNEST(t.payload COLUMNS(val FLOAT)) u",
                50,
                "unsupported type for JSON UNNEST",
                modelOf("t").col("payload", ColumnType.VARCHAR)
        );
    }

    @Test
    public void testUnnestEmptyExpression() throws Exception {
        assertSyntaxError(
                "SELECT val FROM t, UNNEST()",
                26,
                "expression expected",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestJsonMultipleColumns() throws Exception {
        assertQuery(
                "select-choose u.price price, u.name name from (select [payload] from t, unnest(t.payload columns(price DOUBLE, name VARCHAR)) u)",
                "SELECT u.price, u.name FROM t, UNNEST(t.payload COLUMNS(price DOUBLE, name VARCHAR)) u",
                modelOf("t").col("payload", ColumnType.VARCHAR)
        );
    }

    @Test
    public void testUnnestJsonNoAlias() throws Exception {
        assertQuery(
                "select-choose val from (select [payload] from t, unnest(t.payload columns(val DOUBLE)) _xQdbA1)",
                "SELECT val FROM t, UNNEST(t.payload COLUMNS(val DOUBLE))",
                modelOf("t").col("payload", ColumnType.VARCHAR)
        );
    }

    @Test
    public void testUnnestJsonSingleColumn() throws Exception {
        assertQuery(
                "select-choose u.val val from (select [payload] from t, unnest(t.payload columns(val DOUBLE)) u)",
                "SELECT u.val FROM t, UNNEST(t.payload COLUMNS(val DOUBLE)) u",
                modelOf("t").col("payload", ColumnType.VARCHAR)
        );
    }

    @Test
    public void testUnnestMixedJsonAndArray() throws Exception {
        assertQuery(
                "select-choose u.tag tag, u.score score from (select [tags, scores] from t, unnest(t.tags columns(tag VARCHAR), t.scores) u(tag, score))",
                "SELECT u.tag, u.score FROM t, UNNEST(t.tags COLUMNS(tag VARCHAR), t.scores) u(tag, score)",
                modelOf("t")
                        .col("tags", ColumnType.VARCHAR)
                        .col("scores", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestNoAliasColumnAliasesOnly() throws Exception {
        assertQuery(
                "select-choose val from (select [arr] from t, unnest(t.arr) _xQdbA1(val))",
                "SELECT val FROM t, UNNEST(t.arr)(val)",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestNoAliasFollowedByWhere() throws Exception {
        assertQuery(
                "select-choose val from (select [arr] from t, unnest(t.arr) _xQdbA1(val) post-join-where val > 1.0)",
                "SELECT val FROM t, UNNEST(t.arr)(val) WHERE val > 1.0",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestNoAliasNoColumnAliases() throws Exception {
        assertQuery(
                "select-choose value from (select [arr] from t, unnest(t.arr) _xQdbA1) order by value",
                "SELECT value FROM t, UNNEST(t.arr) ORDER BY value",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestTypedArray() throws Exception {
        assertQuery(
                "select-choose u.val val from (select [arr] from t, unnest(t.arr) u(val))",
                "SELECT u.val FROM t, UNNEST(t.arr) u(val)",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestWithOrdinality() throws Exception {
        assertQuery(
                "select-choose u.val val, u.ord ord from (select [arr] from t, unnest(t.arr) with ordinality u(val, ord))",
                "SELECT u.val, u.ord FROM t, UNNEST(t.arr) WITH ORDINALITY u(val, ord)",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestWithOrdinalityCamelCase() throws Exception {
        assertQuery(
                "select-choose u.val val, u.ord ord from (select [arr] from t, unnest(t.arr) with ordinality u(val, ord))",
                "SELECT u.val, u.ord FROM t, UNNEST(t.arr) WITH Ordinality u(val, ord)",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestWithOrdinalityLowerCase() throws Exception {
        assertQuery(
                "select-choose u.val val, u.ord ord from (select [arr] from t, unnest(t.arr) with ordinality u(val, ord))",
                "SELECT u.val, u.ord FROM t, UNNEST(t.arr) WITH ordinality u(val, ord)",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestWithOrdinalityMisspelled() throws Exception {
        assertSyntaxError(
                "SELECT u.val FROM t, UNNEST(t.arr) WITH ordinalit u(val)",
                40,
                "'ordinality' expected",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestWithOrdinalityMixedCase() throws Exception {
        assertQuery(
                "select-choose u.val val, u.ord ord from (select [arr] from t, unnest(t.arr) with ordinality u(val, ord))",
                "SELECT u.val, u.ord FROM t, UNNEST(t.arr) WITH OrDiNaLiTy u(val, ord)",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestWithOrdinalityTooLong() throws Exception {
        assertSyntaxError(
                "SELECT u.val FROM t, UNNEST(t.arr) WITH ordinalityy u(val)",
                40,
                "'ordinality' expected",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestWithOrdinalityWrongLastChar() throws Exception {
        assertSyntaxError(
                "SELECT u.val FROM t, UNNEST(t.arr) WITH ordinalitx u(val)",
                40,
                "'ordinality' expected",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUnnestWithOrdinalityWrongWord() throws Exception {
        assertSyntaxError(
                "SELECT u.val FROM t, UNNEST(t.arr) WITH JUNK u(val)",
                40,
                "'ordinality' expected",
                modelOf("t").col("arr", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1))
        );
    }

    @Test
    public void testUtfStringConstants() throws SqlException {
        assertQuery(
                "select-virtual rnd_str('Raphaël', 'Léo') rnd_str from (long_sequence(200))",
                "SELECT rnd_str('Raphaël', 'Léo') FROM long_sequence(200);"
        );
    }

    @Test
    public void testVWAP() throws SqlException {
        // Window functions with OVER clause should be preserved as window functions, not converted to GROUP BY
        assertQuery(
                "select-virtual" +
                        " timestamp," +
                        " symbol," +
                        " sum1 / sum vwap_daily" +
                        " from (" +
                        "select-window [timestamp, symbol, sum(volume) sum over (partition by symbol, timestamp order by timestamp), sum(price * volume) sum1 over (partition by symbol, timestamp order by timestamp)] timestamp, symbol, sum(volume) sum over (partition by symbol, timestamp order by timestamp), sum(price * volume) sum1 over (partition by symbol, timestamp order by timestamp)" +
                        " from (select [timestamp, symbol, volume, price] from trades timestamp (timestamp) where timestamp > dateadd('d', -(1), now())))",
                """
                        SELECT
                                timestamp,
                                symbol,
                                sum(price * volume) OVER (
                                    PARTITION BY symbol, timestamp
                                    ORDER BY timestamp
                                ) / sum(volume) OVER (
                                    PARTITION BY symbol, timestamp
                                    ORDER BY timestamp
                                ) AS vwap_daily
                            FROM trades
                            WHERE timestamp > dateadd('d', -1, now())
                        """,
                modelOf("trades")
                        .col("price", ColumnType.DOUBLE)
                        .col("volume", ColumnType.DOUBLE)
                        .col("symbol", ColumnType.SYMBOL)
                        .timestamp("timestamp")
        );
    }

    @Test
    public void testWhereClause() throws Exception {
        assertQuery(
                "select-virtual x, sum + 25 ohoh from (select-group-by [a + b * c x, sum(z) sum] a + b * c x, sum(z) sum from (select [a, c, b, z] from zyzy where a in (0, 10) and b = 10))",
                "select a+b*c x, sum(z)+25 ohoh from zyzy where a in (0,10) AND b = 10",
                modelOf("zyzy")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
        );
    }

    @Test
    public void testWhereClauseInsideInSubQuery() throws SqlException {
        assertQuery(
                "select-choose ts, sym, bid, ask from (select [ts, sym, bid, ask] from trades timestamp (ts) where ts = '2010-01-04' and sym in (select-choose sym from (select [sym, isNewSymbol] from symbols where not(isNewSymbol))))",
                "select * from trades where ts='2010-01-04' and sym in (select sym from symbols where NOT isNewSymbol);",
                modelOf("trades")
                        .timestamp("ts")
                        .col("sym", ColumnType.SYMBOL)
                        .col("bid", ColumnType.DOUBLE)
                        .col("ask", ColumnType.DOUBLE),
                modelOf("symbols")
                        .col("sym", ColumnType.SYMBOL)
                        .col("isNewSymbol", ColumnType.BOOLEAN)
        );
    }

    @Test
    public void testWhereClauseWithInStatement() throws SqlException {
        assertQuery(
                "select-choose sym, bid, ask, ts from (select [sym, bid, ask, ts] from x timestamp (ts) where sym in ('AA', 'BB')) order by ts desc",
                "select * from x where sym in ('AA', 'BB' ) order by ts desc",
                modelOf("x")
                        .col("sym", ColumnType.SYMBOL)
                        .col("bid", ColumnType.INT)
                        .col("ask", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWhereNotSelectedColumn() throws Exception {
        assertQueryWithOuterJoinType(
                "select-choose c.customerId customerId, c.weight weight, o.customerId customerId1, o.x x from (select [customerId, weight] from customers c #OUTER_JOIN_TYPE join select [customerId, x] from (select-choose [customerId, x] customerId, x from (select [customerId, x] from orders o where x = 10) o) o on o.customerId = c.customerId where weight = 100) c",
                "select-choose c.customerId customerId, c.weight weight, o.customerId customerId1, o.x x from (select [customerId, weight] from customers c #OUTER_JOIN_TYPE join select [customerId, x] from (select-choose [customerId, x] customerId, x from (select [customerId, x] from orders o where x = 10) o) o on o.customerId = c.customerId post-join-where c.weight = 100) c",
                "customers c" +
                        " #OUTER_JOIN_TYPE join (orders o where o.x = 10) o on c.customerId = o.customerId" +
                        " where c.weight = 100",
                modelOf("customers").col("customerId", ColumnType.INT).col("weight", ColumnType.DOUBLE),
                modelOf("orders")
                        .col("customerId", ColumnType.INT)
                        .col("x", ColumnType.INT)
        );
    }

    @Test
    public void testWindowFunctionArithmeticInsideFunction() throws Exception {
        // Two window functions in arithmetic expression inside abs() - should be allowed
        // because the window functions are operands of an expression, not direct arguments
        assertQuery(
                "select-virtual symbol, amount, ts, abs(ksum - sum) abs from (select-window [symbol, amount, ts, sum(amount) sum over (), ksum(amount) ksum over ()] symbol, amount, ts, sum(amount) sum over (), ksum(amount) ksum over () from (select [symbol, amount, ts] from trades timestamp (ts) where symbol = 'sym1')) limit 100000",
                "select *, abs(ksum(amount) over() - sum(amount) over()) from trades where symbol = 'sym1' limit 100000",
                modelOf("trades")
                        .col("symbol", ColumnType.SYMBOL)
                        .col("amount", ColumnType.DOUBLE)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionArithmeticTwoWindows() throws Exception {
        // Two window functions in arithmetic operation - sum() is both aggregate and window function name,
        // but with OVER clause it should be treated as window function, not GROUP BY aggregate
        assertQuery(
                "select-virtual sum - lag id_diff from (select-window [lag(id) lag over (order by ts), sum(id) sum over (order by ts)] lag(id) lag over (order by ts), sum(id) sum over (order by ts) from (select [id, ts] from x timestamp (ts)))",
                "SELECT sum(id) OVER (ORDER BY ts) - lag(id) OVER (ORDER BY ts) AS id_diff FROM x",
                modelOf("x")
                        .col("id", ColumnType.LONG)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionAsArgumentToWindowFunction() throws Exception {
        // Window function as argument to another window function
        // sum(row_number() OVER ()) OVER ()
        // The inner window function is extracted to a separate select-window layer
        // The outer sum references the inner window column by alias (row_number)
        // The inner window model has both topDownColumns and bottomUpColumns for column propagation
        assertQuery(
                "select-window sum(row_number) sum over () from (select-window [row_number() row_number over ()] row_number() row_number over () from (x timestamp (ts)))",
                "SELECT sum(row_number() OVER ()) OVER () FROM x",
                modelOf("x")
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionCastNoParen() throws Exception {
        // Window function with cast - the window function is extracted to select-window,
        // and the cast operation references it by alias in select-virtual
        assertQuery(
                "select-virtual row_number::string cast from (select-window [row_number() row_number over (order by ts)] row_number() row_number over (order by ts) from (select [ts] from x timestamp (ts)))",
                "SELECT row_number() OVER (ORDER BY ts)::string FROM x",
                modelOf("x")
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionCastToString() throws Exception {
        // Window function with cast AND outer parentheses - same structure as without parentheses
        assertQuery(
                "select-virtual row_number::string cast from (select-window [row_number() row_number over (order by ts)] row_number() row_number over (order by ts) from (select [ts] from x timestamp (ts)))",
                "SELECT (row_number() OVER (ORDER BY ts))::string FROM x",
                modelOf("x")
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionDeduplicationCaseInsensitive() throws Exception {
        // Window functions with different case should be deduplicated
        // ROW_NUMBER() and row_number() are the same function - first occurrence (uppercase) is kept
        assertQuery(
                "select-choose ROW_NUMBER, ROW_NUMBER row_number1 from (" +
                        "select-window [ROW_NUMBER() ROW_NUMBER over ()] " +
                        "ROW_NUMBER() ROW_NUMBER over () from (x timestamp (ts)))",
                "SELECT ROW_NUMBER() OVER (), row_number() OVER () FROM x",
                modelOf("x").timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionDeduplicationCaseInsensitiveWithPartitionBy() throws Exception {
        // Case-insensitive deduplication with PARTITION BY and ORDER BY
        // SUM() and sum() should be deduplicated - first occurrence (uppercase) is kept
        assertQuery(
                "select-choose SUM, SUM sum1 from (" +
                        "select-window [SUM(X) SUM over (partition by Y order by TS)] " +
                        "SUM(X) SUM over (partition by Y order by TS) from (" +
                        "select-choose [X, Y, TS] X, Y, TS from (" +
                        "select [X, Y, TS] from t timestamp (ts))))",
                "SELECT SUM(X) OVER (PARTITION BY Y ORDER BY TS), sum(x) OVER (partition by y order by ts) FROM t",
                modelOf("t")
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionDeduplicationWithDifferentSpecs() throws Exception {
        // Window functions with different ORDER BY should NOT be deduplicated
        assertQuery(
                "select-virtual row_number1 + row_number column from (select-window [row_number() row_number over (order by id), row_number() row_number1 over (order by ts)] row_number() row_number over (order by id), row_number() row_number1 over (order by ts) from (select [id, ts] from x timestamp (ts)))",
                "SELECT row_number() OVER (ORDER BY ts) + row_number() OVER (ORDER BY id) FROM x",
                modelOf("x")
                        .col("id", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionDeduplicationWithPartitionBy() throws Exception {
        // Two identical window functions with same PARTITION BY and ORDER BY
        // Should be deduplicated to one window function in select-window layer
        assertQuery(
                "select-choose row_number, row_number row_number1 from (" +
                        "select-window [row_number() row_number over (partition by symbol order by ts)] " +
                        "row_number() row_number over (partition by symbol order by ts) from (" +
                        "select-choose [symbol, ts] symbol, ts from (" +
                        "select [symbol, ts] from trades timestamp (ts))))",
                "SELECT row_number() OVER (PARTITION BY symbol ORDER BY ts), " +
                        "row_number() OVER (PARTITION BY symbol ORDER BY ts) FROM trades",
                modelOf("trades")
                        .col("symbol", ColumnType.SYMBOL)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionDuplicateNestedWindowsDeduplication() throws Exception {
        // Two identical row_number() OVER () nested inside sum() OVER ()
        // Should be deduplicated to only one row_number in the inner select-window layer
        assertQuery(
                "select-window sum(row_number + row_number) sum over () from (" +
                        "select-window [row_number() row_number over ()] " +
                        "row_number() row_number over () from (" +
                        "x timestamp (ts)))",
                "SELECT sum(row_number() OVER () + row_number() OVER ()) OVER () FROM x",
                modelOf("x").timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionInCaseExpression() throws Exception {
        // Window function directly inside CASE WHEN condition (two WHEN clauses with same window function)
        // Identical window functions are deduplicated - only one is extracted to select-window layer
        assertQuery(
                "select-virtual case when row_number = 1 then 'first' when row_number = 3 then 'last' else 'middle' end category from (select-window [row_number() row_number over (order by ts)] row_number() row_number over (order by ts) from (select [ts] from x timestamp (ts)))",
                "SELECT CASE " +
                        "  WHEN row_number() OVER (ORDER BY ts) = 1 THEN 'first' " +
                        "  WHEN row_number() OVER (ORDER BY ts) = 3 THEN 'last' " +
                        "  ELSE 'middle' " +
                        "END AS category " +
                        "FROM x",
                modelOf("x")
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionInJoinOnClause() throws Exception {
        // Window function in JOIN ON clause - should be rejected
        assertSyntaxError(
                "SELECT * FROM t a JOIN t b ON row_number() OVER () = b.x",
                30,
                "window function is not allowed in JOIN ON clause",
                modelOf("t").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionInOrderByClauseExplicit() throws Exception {
        // Explicit window function in ORDER BY clause - should be rejected
        // Note: This is caught by code generator validation with a different error message
        assertSyntaxError(
                "SELECT x FROM t ORDER BY row_number() OVER ()",
                25,
                "window function called in non-window context",
                modelOf("t").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionInOrderByClauseFromSubquery() throws Exception {
        // Referencing window function result from subquery in ORDER BY - should be allowed
        assertQuery(
                "select-choose x, rn from (select-window [x, row_number() rn over ()] x, row_number() rn over () from (select [x] from t timestamp (ts))) order by rn",
                "SELECT * FROM (SELECT x, row_number() OVER () as rn FROM t) ORDER BY rn",
                modelOf("t").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionInWhereClauseExplicit() throws Exception {
        // Explicit window function in WHERE clause - should be rejected
        // This is different from referencing a window column from a subquery
        assertSyntaxError(
                "SELECT x FROM t WHERE row_number() OVER () = 1",
                22,
                "window function is not allowed in WHERE clause",
                modelOf("t").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionInWhereClauseFromSubquery() throws Exception {
        // Referencing window function result from subquery in WHERE - should be allowed
        assertQuery(
                "select-choose x, rn from (select-window [x, row_number() rn over ()] x, row_number() rn over () from (select [x] from t timestamp (ts)) where rn = 1)",
                "SELECT * FROM (SELECT x, row_number() OVER () as rn FROM t) WHERE rn = 1",
                modelOf("t").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionInWhereClauseNested() throws Exception {
        // Window function nested in expression in WHERE clause - should be rejected
        assertSyntaxError(
                "SELECT x FROM t WHERE x + row_number() OVER () > 5",
                26,
                "window function is not allowed in WHERE clause",
                modelOf("t").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionInWhereClauseSelectStar() throws Exception {
        // Window function in WHERE clause with SELECT * - should be rejected
        assertSyntaxError(
                "SELECT * FROM t WHERE row_number() OVER () > 1",
                22,
                "window function is not allowed in WHERE clause",
                modelOf("t").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionMultipleDifferentNestedWindows() throws Exception {
        // Multiple different window functions nested in one expression
        // sum(row_number() OVER () + rank() OVER ()) OVER ()
        assertQuery(
                "select-window sum(row_number + rank) sum over () from (" +
                        "select-window [rank() rank over (), row_number() row_number over ()] " +
                        "row_number() row_number over (), rank() rank over () from (" +
                        "x timestamp (ts)))",
                "SELECT sum(row_number() OVER () + rank() OVER ()) OVER () FROM x",
                modelOf("x").timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionNestedWithColumnAliasAndArithmetic() throws Exception {
        // Nested window functions with column alias and arithmetic between outer window functions.
        // x as a creates an alias that conflicts with table column a.
        // The expression sum(sum(x) OVER ()) OVER () + sum(sum(a) OVER ()) OVER () adds two outer windows.
        // The model chain correctly extracts inner windows to separate models:
        // - Inner window 1: sum(a1) over () -> alias "sum" (sum of original column a, renamed to a1)
        // - Inner window 2: sum(a) over () -> alias "sum1" (sum of x, aliased as a), plus pass-through of "sum"
        // - Outer windows: sum(sum) and sum(sum1) referencing the inner window aliases
        // - Final: arithmetic sum1 + sum
        assertQuery(
                "select-virtual a, sum1 + sum column from (select-window [a, sum(sum) sum over (), sum(sum1) sum1 over ()] a, sum(sum) sum over (), sum(sum1) sum1 over () from (select-window [a, sum, sum(a) sum1 over ()] sum(a) sum1 over (), a, sum from (select-window [a, sum(a1) sum over ()] sum(a1) sum over (), a from (select-choose [x a, a a1] x a, a a1 from (select [x, a] from x timestamp (ts))))))",
                "SELECT x as a, sum( sum(x) OVER () ) OVER () + sum( sum(a) OVER () ) OVER () FROM x",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .col("a", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionNestedWithColumnAliasConflict() throws Exception {
        // Nested window function where SELECT aliases (x as a, x as b) conflict with
        // the column name used in the inner window function (sum(a) OVER ()).
        // The inner sum(a) should reference the original table column 'a', not the alias.
        // The select-choose layer should NOT contain "a b" - that projection alias should
        // only appear in the outer select-window layers.
        assertQuery(
                "select-window a, a b, sum(sum) sum over () from (" +
                        "select-window [a, sum(a1) sum over ()] sum(a1) sum over (), a, a b from (" +
                        "select-choose [x a, a a1] x a, a a1 from (" +
                        "select [x, a] from x timestamp (ts))))",
                "SELECT x as a, x as b, sum(sum(a) OVER ()) OVER () FROM x",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .col("a", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionNestedWithColumnAliasConflictAndRowNumber() throws Exception {
        // Nested window functions combined with row_number() and column alias conflicts.
        // x as a, x as b create aliases. The inner sum(a) references table column 'a'.
        // row_number() is a separate non-nested window function.
        // The select-choose layer should NOT contain projection aliases like "a b".
        assertQuery(
                "select-window a, a b, sum(sum) sum over (), row_number() row_number over () from (" +
                        "select-window [a, sum(a1) sum over ()] sum(a1) sum over (), a, a b from (" +
                        "select-choose [x a, a a1] x a, a a1 from (" +
                        "select [x, a] from x timestamp (ts))))",
                "SELECT x as a, x as b, sum(sum(a) OVER ()) OVER (), row_number() OVER () FROM x",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .col("a", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionNestedWithColumnAliasConflictBothXandA() throws Exception {
        // Edge case: x as a creates alias that shadows table column a.
        // QuestDB allows referencing aliases from the same SELECT clause, so:
        // - "a as b" references the alias "a" (which is x), not table column a
        // - "sum(a) OVER ()" also references the alias "a" (which is x)
        // The select-choose layer should NOT contain redundant projection aliases.
        assertQuery(
                "select-window a, b, sum(sum) sum over () from (" +
                        "select-window [a, b, sum(b) sum over ()] sum(b) sum over (), a, b from (" +
                        "select-choose [x a, a b] x a, a b from (" +
                        "select [x, a] from x timestamp (ts))))",
                "SELECT x as a, a as b, sum(sum(a) OVER ()) OVER () FROM x",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .col("a", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionNestedWithColumnAliasConflictThreeLevels() throws Exception {
        // Three levels of nested window functions with column alias conflicts.
        // x as a, x as b, x as c create aliases that could conflict.
        // The innermost sum(a) references table column 'a', not any alias.
        // The select-choose layer should NOT contain projection aliases like "a b" or "a c".
        assertQuery(
                "select-window a, a b, a c, sum(sum1) sum over () from (" +
                        "select-window [a, sum(sum) sum1 over ()] sum(sum) sum1 over (), a, a b, a c from (" +
                        "select-window [a, sum(a1) sum over ()] sum(a1) sum over (), a, a b, a c from (" +
                        "select-choose [x a, a a1] x a, a a1 from (" +
                        "select [x, a] from x timestamp (ts)))))",
                "SELECT x as a, x as b, x as c, sum(sum(sum(a) OVER ()) OVER ()) OVER () FROM x",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .col("a", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionNestedWithColumnAliases() throws Exception {
        // Nested window functions with column aliases in the same SELECT clause
        // sum(a) OVER () and sum(b) OVER () are inner window functions on columns a and b from table
        // The outer sum() OVER () aggregates their sum
        // Should be split into two select-window models:
        // 1. Inner: computes sum(a) OVER () and sum(b) OVER ()
        // 2. Outer: computes sum(sum + sum1) OVER () and projects x as a, x as b
        assertQuery(
                "select-window a, a b, sum(sum + sum1) sum over () from (" +
                        "select-window [a, sum(b1) sum1 over (), sum(a1) sum over ()] " +
                        "sum(a1) sum over (), sum(b1) sum1 over (), a, a b from (" +
                        "select-choose [x a, b b1, a a1] x a, a a1, b, b b1 from (" +
                        "select [x, b, a] from x timestamp (ts))))",
                "SELECT x as a, x as b, sum(sum(a) OVER () + sum(b) OVER ()) OVER () FROM x",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionNestingDepthLimit() throws Exception {
        // 9 levels of nesting exceeds the limit of 8
        assertSyntaxError(
                "SELECT sum(sum(sum(sum(sum(sum(sum(sum(sum(row_number() OVER ()) OVER ()) OVER ()) OVER ()) OVER ()) OVER ()) OVER ()) OVER ()) OVER ()) OVER () FROM x",
                43,
                "too many levels of nested window functions [max=8]",
                modelOf("x").timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionNotAllowedInNestedWindowOrderBy() throws Exception {
        // Nested window function with window function in its ORDER BY
        assertSyntaxError(
                "SELECT sum(row_number() OVER ()) OVER (ORDER BY rank() OVER ()) FROM x",
                48,
                "window function is not allowed in ORDER BY clause of window specification",
                modelOf("x").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionNotAllowedInNestedWindowPartitionBy() throws Exception {
        // Nested window function (sum(row_number()...) OVER ()) with window function in its PARTITION BY
        // The outer sum's window spec contains a window function - should be rejected
        assertSyntaxError(
                "SELECT sum(row_number() OVER ()) OVER (PARTITION BY rank() OVER ()) FROM x",
                52,
                "window function is not allowed in PARTITION BY clause",
                modelOf("x").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionNotAllowedInOrderBy() throws Exception {
        assertSyntaxError(
                "SELECT sum(x) OVER (ORDER BY row_number() OVER ()) FROM x",
                29,
                "window function is not allowed in ORDER BY clause of window specification",
                modelOf("x").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionNotAllowedInPartitionBy() throws Exception {
        assertSyntaxError(
                "SELECT sum(x) OVER (PARTITION BY row_number() OVER ()) FROM x",
                33,
                "window function is not allowed in PARTITION BY clause",
                modelOf("x").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionNotAllowedInPartitionByNested() throws Exception {
        // Window function nested inside expression in PARTITION BY
        assertSyntaxError(
                "SELECT sum(x) OVER (PARTITION BY y + row_number() OVER ()) FROM x",
                35,
                "window function is not allowed in PARTITION BY clause",
                modelOf("x").col("x", ColumnType.INT).col("y", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionPreservesNestedTimestamp() throws Exception {
        // Window function preserves the timestamp designation from nested model
        // The base table's timestamp(ts) is accessible to the window function
        assertQuery(
                "select-window ts, price, row_number() row_number over (order by ts) from (select [ts, price] from trades timestamp (ts))",
                "SELECT ts, price, row_number() OVER (ORDER BY ts) FROM trades",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionReferencesSameColumnAsVirtual() throws Exception {
        assertQuery(
                "select-window a, b1, f(c) f over (partition by b order by ts) from (select-virtual [a, concat(b, 'abc') b1, c, b, ts] a, concat(b, 'abc') b1, c, b, ts from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz k timestamp (ts)) k) k) k",
                "select a, concat(k.b, 'abc') b1, f(c) over (partition by k.b order by k.ts) from xyz k",
                modelOf("xyz")
                        .col("c", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("a", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionSharedNestedWindowAcrossOuterWindows() throws Exception {
        // Two outer window functions sharing the same inner window function
        // The inner row_number() OVER () is deduplicated - computed only once
        assertQuery(
                "select-window sum(row_number) sum over (), avg(row_number) avg over () from (" +
                        "select-window [row_number() row_number over ()] row_number() row_number over () from (" +
                        "x timestamp (ts)))",
                "SELECT sum(row_number() OVER ()) OVER (), avg(row_number() OVER ()) OVER () FROM x",
                modelOf("x").timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionSimple() throws Exception {
        // Basic window function without cast - should work
        assertQuery(
                "select-window row_number() row_number over (order by ts) from (select-choose [ts] ts from (select [ts] from x timestamp (ts)))",
                "SELECT row_number() OVER (ORDER BY ts) FROM x",
                modelOf("x")
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionThreeLevelsOfNesting() throws Exception {
        // Three levels of nesting: sum(sum(row_number() OVER ()) OVER ()) OVER ()
        // Each level is extracted to its own select-window layer:
        // 1. Innermost: row_number() over () from base table
        // 2. Middle: sum(row_number) over () referencing the literal from inner layer
        // 3. Outer: sum(sum) over () referencing the literal from middle layer
        // Note: pass-through columns are only added when referenced by outer window functions
        assertQuery(
                "select-window sum(sum) sum over () from (" +
                        "select-window [sum(row_number) sum over ()] sum(row_number) sum over () from (" +
                        "select-window [row_number() row_number over ()] row_number() row_number over () from (" +
                        "x timestamp (ts))))",
                "SELECT sum(sum(row_number() OVER ()) OVER ()) OVER () FROM x",
                modelOf("x").timestamp("ts")
        );
    }

    @Test
    public void testWindowFunctionWithDateadd() throws Exception {
        // Window function with dateadd on timestamp - dateadd IS detected (ts_offset)
        // but predicates are NOT pushed through window (window needs all rows first)
        assertQuery(
                "select-window ts, price, row_number() row_number over (order by ts) from (select-virtual [dateadd('h', -(1), timestamp) ts, price] dateadd('h', -(1), timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp)) ts_offset ('h', 1, 0))",
                "SELECT ts, price, row_number() OVER (ORDER BY ts) FROM (SELECT dateadd('h', -1, timestamp) as ts, price FROM trades)",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testWindowFunctionWithDateaddAndPredicate() throws Exception {
        // Window function with dateadd and WHERE clause
        // Predicate should NOT be pushed through window (window needs all rows first)
        // The predicate stays at the outer select-choose level, NOT pushed with and_offset
        assertQuery(
                "select-choose ts, price, row_number from (select-window [ts, price, row_number() row_number over (order by ts)] ts, price, row_number() row_number over (order by ts) from (select-virtual [dateadd('h', -(1), timestamp) ts, price] dateadd('h', -(1), timestamp) ts, price from (select [timestamp, price] from trades timestamp (timestamp)) ts_offset ('h', 1, 0)) where ts in '2022')",
                "SELECT * FROM (SELECT ts, price, row_number() OVER (ORDER BY ts) FROM (SELECT dateadd('h', -1, timestamp) as ts, price FROM trades)) WHERE ts IN '2022'",
                modelOf("trades").col("price", ColumnType.DOUBLE).timestamp()
        );
    }

    @Test
    public void testWindowFunctionWithOrderByAsArgument() throws Exception {
        // Window function as argument to regular aggregate
        // The inner window function is extracted to a separate select-window layer
        assertQuery(
                "select-group-by sum(row_number) sum from (select-window [row_number() row_number over (order by x)] row_number() row_number over (order by x) from (select [x] from x timestamp (ts)))",
                "SELECT sum(row_number() OVER (order by x)) FROM x",
                modelOf("x")
                        .col("x", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowJoin() throws Exception {
        assertQuery(
                "select-window-join sum(t.price + q.price) sum from (select [price, tag] from trades t timestamp (timestamp) window join select [price, tag] from quotes q timestamp (timestamp) between 2 preceding and current row include prevailing outer-join-expression t.tag = q.tag) t",
                "select sum(t.price + q.price) from trades t WINDOW JOIN quotes q on tag range between 2 preceding and current row",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE),
                modelOf("quotes").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE)
        );
        assertQuery(
                "select-virtual price + 1 column, sum from (select-window-join [t.price price, sum(q.price) sum] t.price price, sum(q.price) sum from (select [price, tag] from trades t timestamp (timestamp) window join select [price, tag] from quotes q timestamp (timestamp) between 2 second preceding and current row include prevailing outer-join-expression t.tag = q.tag) t) t",
                "select t.price + 1, sum(q.price) from trades t WINDOW JOIN quotes q on tag range between 2 seconds preceding and current row",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE),
                modelOf("quotes").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE)
        );
        assertQuery(
                "select-virtual price + 1 column, sum + 10 column1 from (select-window-join [t.price price, sum(q.price) sum] t.price price, sum(q.price) sum from (select [price, tag] from trades t timestamp (timestamp) window join select [price, tag] from quotes q timestamp (timestamp) between 1 second preceding and current row exclude prevailing outer-join-expression t.tag = q.tag) t) t",
                "select t.price + 1, sum(q.price) + 10 from trades t WINDOW JOIN quotes q on tag range between 1 second preceding and current row exclude prevailing",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE),
                modelOf("quotes").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE)
        );
        assertQuery(
                "select-virtual price + 1 column, sum + 10 column1 from (select-window-join [t.price price, sum(q.price) sum] t.price price, sum(q.price) sum from (select [price] from trades t timestamp (timestamp) window join select [price] from quotes q timestamp (timestamp) between 1 second preceding and 2 minute following include prevailing) t) t",
                "select t.price + 1, sum(q.price) + 10 from trades t WINDOW JOIN quotes q range between 1 second preceding and 2 minute following",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE),
                modelOf("quotes").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE)
        );
        assertQuery(
                "select-choose column, column1 from (select-virtual [price + 1 column, sum + 10 column1, timestamp] price + 1 column, sum + 10 column1, timestamp from (select-window-join [t.price price, sum(q.price) sum, t.timestamp timestamp] t.price price, sum(q.price) sum, t.timestamp timestamp from (select [price, timestamp] from trades t timestamp (timestamp) window join select [price] from quotes q timestamp (timestamp) between 1 second preceding and 2 minute following include prevailing) t) t order by timestamp)",
                "select t.price + 1, sum(q.price) + 10 from trades t WINDOW JOIN quotes q range between 1 second preceding and 2 minutes following order by t.timestamp",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE),
                modelOf("quotes").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE)
        );
        assertQuery(
                "select-window-join t.timestamp timestamp, t.tag tag, t.price price from (select [timestamp, tag, price] from trades t timestamp (timestamp) window join quotes timestamp (timestamp) between 2 second preceding and 1 second preceding include prevailing) t order by timestamp",
                "select t.* from trades t WINDOW JOIN quotes range between 2 second preceding and 1 second preceding order by t.timestamp",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE),
                modelOf("quotes").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE)
        );
        assertQuery(
                "select-virtual sum + 1 column, max, avg, min from (select-window-join [sum(quotes.price) sum, max(quotes.timestamp) max, avg(quotes.price + 2) avg, min(quotes.timestamp) min] sum(quotes.price) sum, max(quotes.timestamp) max, avg(quotes.price + 2) avg, min(quotes.timestamp) min from (trades t timestamp (timestamp) window join select [price, timestamp] from quotes timestamp (timestamp) between 2 second preceding and 1 second preceding include prevailing) t) t",
                "select sum(quotes.price) + 1, max(quotes.timestamp), avg(quotes.price + 2), min(quotes.timestamp) from trades t WINDOW JOIN quotes range between 2 second preceding and 1 second preceding",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE),
                modelOf("quotes").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE)
        );
        assertQuery(
                "select-group-by sum(sum) sum, avg(avg) avg from (select-virtual [sum + 1 sum, avg] sum + 1 sum, avg from (select-window-join [sum(quotes.price) sum, avg(quotes.price + 2) avg] sum(quotes.price) sum, avg(quotes.price + 2) avg from (trades t timestamp (timestamp) window join select [price] from quotes timestamp (timestamp) between 2 second preceding and 1 second preceding include prevailing) t) t)",
                "select sum(sum), avg(avg) from(select sum(quotes.price) + 1 as sum, avg(quotes.price + 2) as avg from trades t WINDOW JOIN quotes range between 2 second preceding and 1 second preceding)",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE),
                modelOf("quotes").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE)
        );
        assertQuery(
                "select-window-join sum(trades.price + quotes.price1) sum from (select [price, tag] from trades timestamp (timestamp) window join select [price1, tag] from quotes timestamp (timestamp) between 2 preceding and current row include prevailing outer-join-expression trades.tag = quotes.tag)",
                "select sum(price + price1) from trades WINDOW JOIN quotes on tag range between 2 preceding and current row",
                modelOf("trades").timestamp().col("tag", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE),
                modelOf("quotes").timestamp().col("tag", ColumnType.SYMBOL).col("price1", ColumnType.DOUBLE)
        );
        assertQuery("select t.price + 1, sum(q.price) from trades t WINDOW JOIN quotes q on tag")
                .fails(71, "'range' expected");

        // Self-join window join with aliased column used in multiple expressions
        assertQuery(
                "select-virtual timestamp, order_id, symbol, side, fill_price, sum1 / sum vwap_5m, (fill_price - sum1 / sum) / (sum1 / sum) * 10000 slippage_bps from (select-window-join [t.timestamp timestamp, t.order_id order_id, t.symbol symbol, t.side side, t.price fill_price, sum(w.quantity) sum, sum(w.price * w.quantity) sum1] t.timestamp timestamp, t.order_id order_id, t.symbol symbol, t.side side, t.price fill_price, sum(w.quantity) sum, sum(w.price * w.quantity) sum1 from (select [timestamp, order_id, symbol, side, price] from fx_trades t timestamp (timestamp) window join select [quantity, price, symbol] from fx_trades w timestamp (timestamp) between 5 minute preceding and 1 microsecond preceding exclude prevailing outer-join-expression t.symbol = w.symbol where symbol = 'EURUSD') t) t order by timestamp limit 100",
                "SELECT " +
                        "t.timestamp, " +
                        "t.order_id, " +
                        "t.symbol, " +
                        "t.side, " +
                        "t.price AS fill_price, " +
                        "sum(w.price * w.quantity) / sum(w.quantity) AS vwap_5m, " +
                        "(t.price - sum(w.price * w.quantity) / sum(w.quantity)) " +
                        "    / (sum(w.price * w.quantity) / sum(w.quantity)) * 10000 AS slippage_bps " +
                        "FROM fx_trades t " +
                        "WINDOW JOIN fx_trades w " +
                        "    ON (t.symbol = w.symbol) " +
                        "    RANGE BETWEEN 5 minutes PRECEDING AND 1 microseconds PRECEDING " +
                        "    EXCLUDE PREVAILING " +
                        "WHERE t.symbol = 'EURUSD' " +
                        "ORDER BY t.timestamp " +
                        "LIMIT 100",
                modelOf("fx_trades").timestamp().col("order_id", ColumnType.UUID).col("symbol", ColumnType.SYMBOL).col("side", ColumnType.SYMBOL).col("price", ColumnType.DOUBLE).col("quantity", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testWindowLiteralAfterFunction() throws Exception {
        assertQuery(
                "select-window a, b1, f(c) f over (partition by b order by ts), b from (select-virtual [a, concat(b, 'abc') b1, c, b, ts] a, concat(b, 'abc') b1, c, b, ts from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz k timestamp (ts)) k) k) k",
                "select a, concat(k.b, 'abc') b1, f(c) over (partition by k.b order by k.ts), b from xyz k",
                modelOf("xyz")
                        .col("c", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("a", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    // Join keyword as window name in WINDOW clause should fail
    @Test
    public void testWindowNameJoinKeywordInWindowClause() throws Exception {
        assertSyntaxError(
                "select sum(x) OVER w from xyz WINDOW join AS (ORDER BY ts)",
                37,
                "SQL keywords have to be enclosed in double quotes",
                modelOf("xyz").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    // SQL keyword as window name in OVER clause should fail
    @Test
    public void testWindowNameKeywordInOverClause() throws Exception {
        assertSyntaxError(
                "select sum(x) OVER select from xyz",
                19,
                "SQL keywords have to be enclosed in double quotes",
                modelOf("xyz").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    // SQL keyword as window name in WINDOW clause should fail
    @Test
    public void testWindowNameKeywordInWindowClause() throws Exception {
        assertSyntaxError(
                "select sum(x) OVER w from xyz WINDOW select AS (ORDER BY ts)",
                37,
                "SQL keywords have to be enclosed in double quotes",
                modelOf("xyz").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    // Number as window name should fail
    @Test
    public void testWindowNameNumberInOverClause() throws Exception {
        assertSyntaxError(
                "select sum(x) OVER 42 from xyz",
                19,
                "identifier should start with a letter or '_'",
                modelOf("xyz").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    // Number as window name in WINDOW clause should fail
    @Test
    public void testWindowNameNumberInWindowClause() throws Exception {
        assertSyntaxError(
                "select sum(x) OVER w from xyz WINDOW 42 AS (ORDER BY ts)",
                37,
                "identifier should start with a letter or '_'",
                modelOf("xyz").col("x", ColumnType.INT).timestamp("ts")
        );
    }

    @Test
    public void testWindowOrderDirection() throws Exception {
        assertQuery(
                "select-window a, b, f(c) my over (partition by b order by ts desc, x, y) from (select-choose [a, b, c, ts, x, y] a, b, c, ts, x, y from (select [a, b, c, ts, x, y] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b order by ts desc, x asc, y) my from xyz",
                modelOf("xyz")
                        .col("a", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("c", ColumnType.INT)
                        .col("x", ColumnType.INT)
                        .col("y", ColumnType.INT)
                        .col("z", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWindowPartitionByMultiple() throws Exception {
        assertQuery(
                "select-window a, b, f(c) my over (partition by b, a order by ts), d(c) d over () from (select-choose [a, b, c, ts] a, b, c, ts from (select [a, b, c, ts] from xyz timestamp (ts)))",
                "select a,b, f(c) over (partition by b, a order by ts) my, d(c) over() from xyz",
                modelOf("xyz")
                        .col("c", ColumnType.INT)
                        .col("b", ColumnType.INT)
                        .col("a", ColumnType.INT)
                        .timestamp("ts")
        );
    }

    @Test
    public void testWithDuplicateName() throws Exception {
        assertSyntaxError(
                "with x as (tab), x as (tab2) x",
                17,
                "duplicate name",
                modelOf("tab").col("x", ColumnType.INT),
                modelOf("tab2").col("x", ColumnType.INT)
        );
    }

    @Test
    public void testWithFollowedByInvalidToken() throws Exception {
        assertQuery("with x as (select * from long_sequence(1)) create")
                .fails(43, "'select' | 'update' | 'insert' expected");
    }

    @Test
    public void testWithRecursive() throws SqlException {
        assertQuery(
                "select-choose a from (select-choose [a] a from (select-choose [a] a from (select [a] from tab)) x) y",
                "with x as (select * from tab)," +
                        " y as (select * from x)" +
                        " select * from y",
                modelOf("tab").col("a", ColumnType.INT)
        );
    }

    @Test
    public void testWithSelectFrom() throws SqlException {
        assertQuery(
                "select-choose a from (select-choose [a] a from (select [a] from tab)) x",
                "with x as (" +
                        " select a from tab" +
                        ") select a from x",
                modelOf("tab").col("a", ColumnType.INT)
        );
    }

    @Test
    public void testWithSelectFrom2() throws SqlException {
        assertQuery(
                "select-choose a from (select-choose [a] a from (select [a] from tab)) x",
                "with x as (" +
                        " select a from tab" +
                        ") select * from x",
                modelOf("tab").col("a", ColumnType.INT)
        );
    }

    @Test
    public void testWithSubquery() throws SqlException {
        assertQuery(
                "select-choose 1 from (select-virtual [1 1] 1 1 from ((select-choose a from (select [a] from tab)) x cross join (select-choose a from (select-choose [a] a from (select [a] from tab)) x) y) x)",
                "with x as (select * from tab)," +
                        " y as (select * from x)" +
                        " select * from (select 1 from x cross join y)",
                modelOf("tab").col("a", ColumnType.INT)
        );
    }

    @Test
    public void testWithSyntaxError() throws Exception {
        assertSyntaxError(
                "with x as (" +
                        " select ,a from tab" +
                        ") x",
                19,
                "missing expression",
                modelOf("tab").col("a", ColumnType.INT)
        );
    }

    @Test
    public void testWithTwoAliasesExcept() throws SqlException {
        assertQuery(
                "select-choose [a] a from (select-choose [a] a from (select [a] from tab)) x except select-choose [a] a from (select-choose [a] a from (select [a] from tab)) y",
                "with x as (select * from tab)," +
                        " y as (select * from tab)" +
                        " select * from x except select * from y",
                modelOf("tab").col("a", ColumnType.INT)
        );
    }

    @Test
    public void testWithTwoAliasesIntersect() throws SqlException {
        assertQuery(
                "select-choose [a] a from (select-choose [a] a from (select [a] from tab)) x intersect select-choose [a] a from (select-choose [a] a from (select [a] from tab)) y",
                "with x as (select * from tab)," +
                        " y as (select * from tab)" +
                        " select * from x intersect select * from y",
                modelOf("tab").col("a", ColumnType.INT)
        );
    }

    @Test
    public void testWithTwoAliasesUnion() throws SqlException {
        assertQuery(
                "select-choose [a] a from (select-choose [a] a from (select [a] from tab)) x union select-choose [a] a from (select-choose [a] a from (select [a] from tab)) y",
                "with x as (select * from tab)," +
                        " y as (select * from tab)" +
                        " select * from x union select * from y",
                modelOf("tab").col("a", ColumnType.INT)
        );
    }

    @Test
    public void testWithUnionWith() throws SqlException {
        assertQuery(
                "select-choose [a] a from (select-choose [a] a from (select [a] from tab)) x union select-choose [a] a from (select-choose [a] a from (select [a] from tab)) y",
                "with x as (select * from tab) select * from x union with " +
                        " y as (select * from tab) select * from y",
                modelOf("tab").col("a", ColumnType.INT)
        );
    }

    @Test
    public void testWithWindowFunctionRankAndOrderByAlias() throws SqlException {
        assertQuery(
                "select-virtual symbol, price, count, 100 * rank rank1 from (" +
                        "select-window [symbol, price, count, rank() rank over (partition by symbol order by price)] " +
                        "symbol, price, count, rank() rank over (partition by symbol order by price) from (" +
                        "select-group-by [symbol, price, count() count] symbol, price, count() count from (" +
                        "select [symbol, price] from trades where symbol = 'EURUSD')) d) d order by rank1",
                """
                        with d as (select symbol, price, count() from trades)
                        select *
                              , 100 * (rank() over(partition by symbol order by price)) as rank1
                        from d
                        where symbol = 'EURUSD'
                        order by rank1""",
                modelOf("trades")
                        .col("symbol", ColumnType.SYMBOL)
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testWithWindowFunctionRankAndOrderByPosition() throws SqlException {
        // order by 4 should resolve to rank1 (the 4th column in the select list)
        assertQuery(
                "select-virtual symbol, price, count, 100 * rank rank1 from (" +
                        "select-window [symbol, price, count, rank() rank over (partition by symbol order by price)] " +
                        "symbol, price, count, rank() rank over (partition by symbol order by price) from (" +
                        "select-group-by [symbol, price, count() count] symbol, price, count() count from (" +
                        "select [symbol, price] from trades where symbol = 'EURUSD')) d) d order by rank1",
                """
                        with d as (select symbol, price, count() from trades)
                        select *
                              , 100 * (rank() over(partition by symbol order by price)) as rank1
                        from d
                        where symbol = 'EURUSD'
                        order by 4""",
                modelOf("trades")
                        .col("symbol", ColumnType.SYMBOL)
                        .col("price", ColumnType.DOUBLE)
        );
    }

    @Test
    public void testBetweenAndSeparatorRespectsScopeDepth() throws Exception {
        // AND inside a sub-expression that opens a new scope must NOT be claimed as
        // BETWEEN's separator; only an AND at the same scope depth as BETWEEN is the
        // separator. Covers every scope kind on scopeStack: PAREN, BRACKET, ARRAY,
        // CASE, CAST/CAST_AS.

        // PAREN
        assertQuery(
                "select-virtual 1 between (0 and 2, 3) column from (long_sequence(1))",
                "SELECT 1 BETWEEN (0 AND 2) AND 3"
        );

        // ARRAY constructor
        assertQuery(
                "select-virtual 1 between (ARRAY[0 and 1], 3) column from (long_sequence(1))",
                "SELECT 1 BETWEEN ARRAY[0 AND 1] AND 3"
        );

        // BRACKET (array indexing)
        assertQuery(
                "select-virtual 1 between (ARRAY[10, 20, 30][1 and 1], 3) column from (long_sequence(1))",
                "SELECT 1 BETWEEN (ARRAY[10, 20, 30])[1 AND 1] AND 3"
        );

        // CASE
        assertQuery(
                "select-virtual 1 between (case when 1 = 1 and 2 = 2 then 0 else 0 end, 3) column from (long_sequence(1))",
                "SELECT 1 BETWEEN CASE WHEN 1=1 AND 2=2 THEN 0 ELSE 0 END AND 3"
        );

        // CAST (and CAST_AS)
        assertQuery(
                "select-virtual 1 between ((0 and 1)::INT, 3) column from (long_sequence(1))",
                "SELECT 1 BETWEEN CAST(0 AND 1 AS INT) AND 3"
        );
    }

    @Test
    public void testBetweenIssue6534() throws Exception {
        // https://github.com/questdb/questdb/issues/6534
        // Malformed SQL must throw SqlException, not AssertionError.
        assertSyntaxError("SELECT fun(col BETWEEN (0 AND 1, col), col;", 42, "dangling literal");
    }

    private void assertCreateTable(String expected, String ddl, TableModel... tableModels) throws SqlException {
        assertModel(expected, ddl, ExecutionModel.CREATE_TABLE, tableModels);
    }

    private void assertIdentifierError(String query) throws Exception {
        assertSyntaxError(query, 11, "identifier");
    }

    private void assertPartitionByOverOrderByAcceptsDirection(String orderInQuery, String orderInModel) throws SqlException {
        assertQuery(
                "select-choose ts, temperature from " +
                        "(select-window [ts, temperature, row_number() rid over (partition by timestamp_floor('y', ts) order by temperature" + orderInModel + ")] ts, temperature, row_number() rid over (partition by timestamp_floor('y', ts) order by temperature" + orderInModel + ") " +
                        "from (select [ts, temperature] from weather) where rid = 0) inq order by ts",
                "select ts, temperature from \n" +
                        "( \n" +
                        "  select ts, temperature,  \n" +
                        "         row_number() over (partition by timestamp_floor('y', ts) order by temperature " + orderInQuery + ")  rid \n" +
                        "  from weather \n" +
                        ") inq \n" +
                        "where rid = 0 \n" +
                        "order by ts\n",
                modelOf("weather").col("ts", ColumnType.TIMESTAMP).col("temperature", ColumnType.FLOAT)
        );
    }

    private void assertQueryWithOuterJoinType(String expected, String query, TableModel... tableModels) throws SqlException {
        assertQueryWithOuterJoinType(expected, expected, query, tableModels);
    }

    // LEFT OUTER keeps every master (left) row, so a master-side WHERE predicate pushes
    // down into the master sub-query. RIGHT and FULL OUTER NULL-extend the master, so such
    // a predicate must stay a post-join filter (otherwise the NULL-master rows leak). A
    // query that carries a master-side predicate therefore optimises to a different model
    // for LEFT than for RIGHT/FULL, so the two are asserted separately.
    private void assertQueryWithOuterJoinType(String expectedLeft, String expectedRightFull, String query, TableModel... tableModels) throws SqlException {
        assertQueryWithOuterJoinType(expectedLeft, expectedRightFull, expectedRightFull, query, tableModels);
    }

    // RIGHT OUTER keeps every slave (right) row, so a slave-side WHERE predicate pushes down
    // into the slave sub-query, while LEFT and FULL OUTER NULL-extend the slave and keep it a
    // post-join filter. A query that carries a slave-side predicate therefore optimises to a
    // different model for RIGHT than for LEFT/FULL, and one that carries predicates on both
    // sides to three different models.
    private void assertQueryWithOuterJoinType(String expectedLeft, String expectedRight, String expectedFull, String query, TableModel... tableModels) throws SqlException {
        for (String outerJoinType : outerJoinTypes) {
            final String expected = switch (outerJoinType) {
                case "left" -> expectedLeft;
                case "right" -> expectedRight;
                default -> expectedFull;
            };
            assertQuery(
                    expected.replaceAll("#OUTER_JOIN_TYPE", outerJoinType),
                    query.replaceAll("#OUTER_JOIN_TYPE", outerJoinType),
                    tableModels
            );
        }
    }

    private void assertWindowSyntaxError(String query, int position, String contains, TableModel... tableModels) throws Exception {
        try {
            refreshTablesInBaseEngine();
            assertMemoryLeak(() -> {
                for (int i = 0, n = tableModels.length; i < n; i++) {
                    AbstractCairoTest.create(tableModels[i]);
                }
                for (String frameType : frameTypes) {
                    assertExceptionNoLeakCheck(query.replace("#FRAME", frameType), position, contains, false);
                }
            });
        } finally {
            try (Path path = new Path()) {
                for (int i = 0, n = tableModels.length; i < n; i++) {
                    TableModel tableModel = tableModels[i];
                    TableToken tableToken = engine.verifyTableName(tableModel.getName());
                    path.of(tableModel.getConfiguration().getDbRoot()).concat(tableToken).slash$();
                    configuration.getFilesFacade().rmdir(path);
                }
            }
        }
    }

    protected void assertWindowQuery(String expectedTemplate, String query, TableModel... tableModels) throws SqlException {
        createModelsAndRun(
                () -> {
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        for (String frameType : frameTypes) {
                            String s = query.replace("#FRAME", frameType);
                            System.out.println(s);
                            ExecutionModel model = compiler.generateExecutionModel(s, sqlExecutionContext);
                            Assert.assertEquals(ExecutionModel.QUERY, model.getModelType());
                            sink.clear();
                            ((Sinkable) model).toSink(sink);
                            String expected = expectedTemplate.replace("#FRAME", frameType.trim());
                            TestUtils.assertEquals(expected, sink);
                            if (model instanceof IQueryModel && model.getModelType() == ExecutionModel.QUERY) {
                                validateTopDownColumns((IQueryModel) model);
                            }
                        }
                    }
                },
                tableModels
        );
    }

    protected TableModel getCitiesModel() {
        return modelOf("cities")
                .col("country", ColumnType.VARCHAR)
                .col("name", ColumnType.VARCHAR)
                .col("year", ColumnType.INT)
                .col("population", ColumnType.INT);
    }

    @FunctionalInterface
    public interface CairoAware {
        void run() throws SqlException;
    }
}
