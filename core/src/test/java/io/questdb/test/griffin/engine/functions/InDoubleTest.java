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

package io.questdb.test.griffin.engine.functions;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.griffin.SqlException;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import org.junit.Test;

public class InDoubleTest extends AbstractCairoTest {
    private static final String NON_FINITE_DDL = "CREATE TABLE t (id INT, d DOUBLE, f FLOAT, n DOUBLE)";
    private static final String NON_FINITE_INSERT = """
            INSERT INTO t VALUES
                (1, '-Infinity', '-Infinity', NULL),
                (2, 'Infinity', 'Infinity', NULL),
                (3, NaN, NaN, NULL),
                (4, 1.5, 1.5, NULL),
                (5, 0.0, 0.0, NULL)
            """;

    @Test
    public void testBindVarConstants() throws Exception {
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "constants",
                "participantId\tparticipantIdType\n",
                bindVariableService -> bindVariableService.setDate(0, 1000L)
        ));

        assertQuery("""
                SELECT DISTINCT initParticipantId AS participantId, initParticipantIdType AS participantIdType
                FROM 'MovementLog'
                WHERE movementBusinessDate=$1 AND slotId IN (1.1, 2.1, 3.52)
                ORDER BY participantId
                LIMIT 0,6""")
                .ddl("""
                        create table MovementLog(
                        ts timestamp,
                        initParticipantId long,
                        initParticipantIdType symbol,
                        movementBusinessDate date,
                        slotId double
                        ) timestamp(ts) partition by day wal
                        """)
                .assertBinds(cases);
    }

    @Test
    public void testBindVarRuntimeConstants() throws Exception {
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "runtime constants",
                "participantId\tparticipantIdType\n",
                bindVariableService -> {
                    bindVariableService.setDate(0, 1000L);
                    bindVariableService.setDouble(1, 1.5);
                    bindVariableService.setDouble(2, 22.3);
                    bindVariableService.setDouble(3, 3.46);
                }
        ));

        assertQuery("""
                SELECT DISTINCT initParticipantId AS participantId, initParticipantIdType AS participantIdType
                FROM 'MovementLog'
                WHERE movementBusinessDate=$1 AND slotId IN ($2, $3, $4)
                ORDER BY participantId
                LIMIT 0,6""")
                .ddl("""
                        create table MovementLog(
                        ts timestamp,
                        initParticipantId long,
                        initParticipantIdType symbol,
                        movementBusinessDate date,
                        slotId double
                        ) timestamp(ts) partition by day wal
                        """)
                .assertBinds(cases);
    }


    @Test
    public void testBindVarTypeChange() throws Exception {
        // when more than one argument supplied, the function will match exact values from the list
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "simple",
                """
                        x\ta
                        58\t0.6821660861001273
                        89\t0.3045253310626277
                        90\t0.3901731258748704
                        """,
                bindVariableService -> {
                    bindVariableService.setStr(0, "0.6821660861001273");
                    bindVariableService.setDouble(1, 0.3901731258748704);
                    bindVariableService.setStr(2, "0.3045253310626277");
                }
        ));

        cases.add(BindVarTuple.fails(
                "undefined bind variable",
                20,
                "undefined bind variable: 1",
                bindVariableService -> {
                    bindVariableService.setDouble(0, 0.7763904674818695);
                    bindVariableService.setDouble(2, 0.26369335635512836);
                }
        ));

        cases.add(BindVarTuple.fails(
                "bad type",
                20,
                "inconvertible types: GEOHASH(4c) -> DOUBLE [from=GEOHASH(4c), to=DOUBLE]",
                bindVariableService -> {
                    bindVariableService.setStr(0, "0.42281342727402726");
                    bindVariableService.setGeoHash(1, 30, ColumnType.getGeoHashTypeWithBits(20));
                    bindVariableService.setDouble(2, 0.8940917126581895);
                }
        ));

        cases.add(BindVarTuple.fails(
                "bad double",
                23,
                "invalid DOUBLE value [hello]",
                bindVariableService -> {
                    bindVariableService.setDouble(0, 0.8940917126581895);
                    bindVariableService.setStr(2, "hello");
                    bindVariableService.setStr(1, "0.42281342727402726");
                }
        ));

        assertQuery("test where a in ($1,$2,$3)")
                .ddl("create table test as (select x, rnd_double() a from long_sequence(100))")
                .assertBinds(cases);
    }

    @Test
    public void testConstAndBindVariableMix() throws Exception {
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "mix",
                """
                        x\ta
                        58\t0.6821660861001273
                        90\t0.3901731258748704
                        """,
                bindVariableService -> bindVariableService.setStr(0, "0.6821660861001273")
        ));

        assertQuery("test where a in (0.3901731258748704, $1)")
                .ddl("create table test as (select x, rnd_double() a from long_sequence(100))")
                .assertBinds(cases);
    }

    @Test
    public void testConstCaseElementWithColumnElement() throws Exception {
        // The function parser does not fold a constant CASE of type NULL into a literal. Next to
        // a column the list must take the per-row form: a IN (NULL, b, 0.5) is
        // a IS NULL OR a = b OR a = 0.5.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (rn INT, a DOUBLE, b DOUBLE)");
            execute("""
                    INSERT INTO x VALUES
                        (1, 0.5, 9.0),
                        (2, 7.25, 7.25),
                        (3, null, 3.0),
                        (4, 4.0, 9.0),
                        (5, 2.0, null),
                        (6, null, null)
                    """);
            assertQuery("SELECT rn FROM x WHERE a IN (CASE WHEN false THEN null END, b, 0.5)")
                    .noLeakCheck()
                    .returns("""
                            rn
                            1
                            2
                            3
                            6
                            """);
            assertQuery("SELECT rn, a IN (CASE WHEN false THEN null END, b, 0.5) matches FROM x")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            rn\tmatches
                            1\ttrue
                            2\ttrue
                            3\ttrue
                            4\tfalse
                            5\tfalse
                            6\ttrue
                            """);
        });
    }

    @Test
    public void testNullKeyInLongList() throws Exception {
        // a list of more than 65 values takes the binary search of DoubleList rather than its linear scan
        assertMemoryLeak(() -> {
            createNonFiniteTable();
            final StringBuilder finite = new StringBuilder("0.5");
            for (int i = 1; i < 70; i++) {
                finite.append(", ").append(i).append(".5");
            }
            assertRowsOnly(
                    "SELECT id, d IN (" + finite + ", NaN) with_null, d IN (" + finite + ") without_null FROM t",
                    """
                            id\twith_null\twithout_null
                            1\ttrue\tfalse
                            2\ttrue\tfalse
                            3\ttrue\tfalse
                            4\ttrue\ttrue
                            5\tfalse\tfalse
                            """
            );
        });
    }

    @Test
    public void testNullKeyMatchesAnyNullBindElement() throws Exception {
        final String nullMatches = """
                id\tis_in\tis_not_in
                1\ttrue\tfalse
                2\ttrue\tfalse
                3\ttrue\tfalse
                4\ttrue\tfalse
                5\tfalse\ttrue
                """;
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok("NaN", nullMatches, bindVariableService -> {
            bindVariableService.setDouble(0, 1.5);
            bindVariableService.setDouble(1, Double.NaN);
        }));
        cases.add(BindVarTuple.ok(
                "no NULL",
                """
                        id\tis_in\tis_not_in
                        1\tfalse\ttrue
                        2\tfalse\ttrue
                        3\tfalse\ttrue
                        4\ttrue\tfalse
                        5\tfalse\ttrue
                        """,
                bindVariableService -> {
                    bindVariableService.setDouble(0, 1.5);
                    bindVariableService.setDouble(1, 2.5);
                }
        ));
        cases.add(BindVarTuple.ok("-Infinity", nullMatches, bindVariableService -> {
            bindVariableService.setDouble(0, 1.5);
            bindVariableService.setDouble(1, Double.NEGATIVE_INFINITY);
        }));
        cases.add(BindVarTuple.ok("Infinity as text", nullMatches, bindVariableService -> {
            bindVariableService.setStr(0, "Infinity");
            bindVariableService.setDouble(1, 1.5);
        }));
        assertQuery("SELECT id, d IN ($1, $2) is_in, d NOT IN ($1, $2) is_not_in FROM t")
                .ddl(NON_FINITE_DDL, NON_FINITE_INSERT)
                .expectSize()
                .assertBinds(cases);
    }

    @Test
    public void testNullKeyMatchesAnyNullElement() throws Exception {
        // Numbers.isNull() reads NaN and both infinities as NULL, so each of them matches any other
        assertMemoryLeak(() -> {
            createNonFiniteTable();
            assertRowsOnly(
                    """
                            SELECT id,
                                d IN (1.5, NaN) in_nan,
                                d NOT IN (1.5, NaN) not_in_nan,
                                d IN (1.5, '-Infinity') in_minus_inf,
                                d IN (1.5, 'Infinity') in_plus_inf,
                                d IN (1.5, NULL) in_null,
                                d IN (1.5, 2.5) in_finite,
                                d NOT IN (1.5, 2.5) not_in_finite,
                                f IN (1.5, NaN) float_in_nan,
                                d IN (2.5, n) in_column
                            FROM t
                            """,
                    """
                            id\tin_nan\tnot_in_nan\tin_minus_inf\tin_plus_inf\tin_null\tin_finite\tnot_in_finite\tfloat_in_nan\tin_column
                            1\ttrue\tfalse\ttrue\ttrue\ttrue\tfalse\ttrue\ttrue\ttrue
                            2\ttrue\tfalse\ttrue\ttrue\ttrue\tfalse\ttrue\ttrue\ttrue
                            3\ttrue\tfalse\ttrue\ttrue\ttrue\tfalse\ttrue\ttrue\ttrue
                            4\ttrue\tfalse\ttrue\ttrue\ttrue\ttrue\tfalse\ttrue\tfalse
                            5\tfalse\ttrue\tfalse\tfalse\tfalse\tfalse\ttrue\tfalse\tfalse
                            """
            );
            for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_FORCE_SCALAR, SqlJitMode.JIT_MODE_DISABLED}) {
                sqlExecutionContext.setJitMode(jitMode);
                assertRowsOnly("SELECT id FROM t WHERE d IN (1.5, NaN)", "id\n1\n2\n3\n4\n");
                assertRowsOnly("SELECT id FROM t WHERE d NOT IN (1.5, NaN)", "id\n5\n");
                assertRowsOnly("SELECT id FROM t WHERE d IN (1.5, 'Infinity')", "id\n1\n2\n3\n4\n");
                assertRowsOnly("SELECT id FROM t WHERE f IN (1.5, NaN)", "id\n1\n2\n3\n4\n");
            }
        });
    }

    @Test
    public void testNulls() throws Exception {
        // when more than one argument supplied, the function will match exact values from the list
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "simple",
                """
                        x\ta
                        8\tnull
                        17\tnull
                        26\tnull
                        29\tnull
                        30\tnull
                        35\tnull
                        39\t0.6590341607692226
                        41\tnull
                        44\tnull
                        45\t0.45659895188239796
                        49\tnull
                        54\tnull
                        56\tnull
                        57\tnull
                        60\tnull
                        65\tnull
                        67\tnull
                        69\tnull
                        70\tnull
                        73\tnull
                        74\tnull
                        75\tnull
                        80\tnull
                        81\tnull
                        84\tnull
                        96\tnull
                        99\tnull
                        """,
                bindVariableService -> {
                    bindVariableService.setStr(0, "0.6590341607692226");
                    bindVariableService.setDouble(1, 0.45659895188239796);
                }
        ));

        cases.add(BindVarTuple.ok(
                "bad type",
                """
                        x\ta
                        8\tnull
                        17\tnull
                        26\tnull
                        29\tnull
                        30\tnull
                        35\tnull
                        39\t0.6590341607692226
                        41\tnull
                        44\tnull
                        49\tnull
                        54\tnull
                        56\tnull
                        57\tnull
                        60\tnull
                        65\tnull
                        67\tnull
                        69\tnull
                        70\tnull
                        73\tnull
                        74\tnull
                        75\tnull
                        80\tnull
                        81\tnull
                        84\tnull
                        96\tnull
                        99\tnull
                        """,
                bindVariableService -> {
                    bindVariableService.setStr(0, null);
                    bindVariableService.setDouble(1, 0.6590341607692226);
                }
        ));
        assertQuery("test where a in ($1,null,$2)")
                .ddl("create table test as (select x, rnd_double(1) a from long_sequence(100))")
                .assertBinds(cases);
    }

    @Test
    public void testUnsupportedConstType() throws Exception {
        execute("create table test as (select x, rnd_double(1) a from long_sequence(100))");
        assertQuery("test where a in (0.234, cast ('1CB' as geohash(1b)))")
                .fails(24, "cannot compare DOUBLE with type GEOHASH(1b)");
    }

    private static void createNonFiniteTable() throws SqlException {
        execute(NON_FINITE_DDL);
        execute(NON_FINITE_INSERT);
    }
}
