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

package io.questdb.test.griffin.engine.functions.conditional;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.model.QueryModel;
import io.questdb.mp.WorkerPool;
import io.questdb.std.Chars;
import io.questdb.std.DoubleList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.math.RoundingMode;

public class SwitchFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testAllNullSwitchEveryKeyType() throws Exception {
        // A simple CASE whose every value is NULL is NULL on every row, on each key type's path, and
        // the fold frees what that path collected: the key, the values, the symbol picker. The key is
        // a bare column, since a CASE over an expression parses as a searched CASE.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE sw (
                      k_char CHAR, k_int INT, k_ipv4 IPv4, k_byte BYTE, k_short SHORT, k_long LONG, k_float FLOAT,
                      k_double DOUBLE, k_date DATE, k_timestamp TIMESTAMP, k_boolean BOOLEAN, k_string STRING,
                      k_varchar VARCHAR, k_symbol SYMBOL
                    )""");
            execute("""
                    INSERT INTO sw VALUES
                      ('a', 1, '1.1.1.1', 1, 1, 1, 1.5, 1.5, '2026-04-01T00:00:00.000Z', '2026-04-01T00:00:00.000000Z',
                       true, 'A', 'A', 'A'),
                      ('b', 2, '2.2.2.2', 2, 2, 2, 2.5, 2.5, '2026-04-02T00:00:00.000Z', '2026-04-02T00:00:00.000000Z',
                       false, 'B', 'B', 'B'),
                      ('c', 3, '3.3.3.3', 3, 3, 3, 3.5, 3.5, '2026-04-03T00:00:00.000Z', '2026-04-03T00:00:00.000000Z',
                       true, 'C', 'C', 'C'),
                      (NULL, NULL, NULL, 0, 0, NULL, NULL, NULL, NULL, NULL, false, NULL, NULL, NULL)""");
            final String[] keyedCases = {
                    "CASE k_char WHEN 'a' THEN NULL WHEN 'b' THEN NULL ELSE NULL END",
                    "CASE k_int WHEN 1 THEN NULL WHEN 2 THEN NULL ELSE NULL END",
                    "CASE k_ipv4 WHEN '1.1.1.1' THEN NULL WHEN '2.2.2.2' THEN NULL ELSE NULL END",
                    "CASE k_byte WHEN 1::byte THEN NULL WHEN 2::byte THEN NULL ELSE NULL END",
                    "CASE k_short WHEN 1::short THEN NULL WHEN 2::short THEN NULL ELSE NULL END",
                    "CASE k_long WHEN 1 THEN NULL WHEN 2 THEN NULL ELSE NULL END",
                    "CASE k_float WHEN 1.5f THEN NULL WHEN 2.5f THEN NULL ELSE NULL END",
                    "CASE k_double WHEN 1.5 THEN NULL WHEN 2.5 THEN NULL ELSE NULL END",
                    "CASE k_date WHEN '2026-04-01T00:00:00.000Z'::date THEN NULL WHEN '2026-04-02T00:00:00.000Z'::date THEN NULL ELSE NULL END",
                    "CASE k_timestamp WHEN '2026-04-01T00:00:00.000000Z'::timestamp THEN NULL"
                            + " WHEN '2026-04-02T00:00:00.000000Z'::timestamp THEN NULL ELSE NULL END",
                    // BOOLEAN takes one or two branches
                    "CASE k_boolean WHEN true THEN NULL ELSE NULL END",
                    "CASE k_boolean WHEN true THEN NULL WHEN false THEN NULL END",
                    "CASE k_string WHEN 'A' THEN NULL WHEN 'B' THEN NULL WHEN NULL THEN NULL ELSE NULL END",
                    "CASE k_varchar WHEN 'A' THEN NULL WHEN 'B' THEN NULL WHEN NULL THEN NULL ELSE NULL END",
                    // a table's symbol column has a static symbol table: one, two and more branches
                    "CASE k_symbol WHEN 'A' THEN NULL ELSE NULL END",
                    "CASE k_symbol WHEN 'A' THEN NULL WHEN 'B' THEN NULL WHEN NULL THEN NULL ELSE NULL END",
                    "CASE k_symbol WHEN 'A' THEN NULL WHEN 'B' THEN NULL WHEN 'C' THEN NULL ELSE NULL END"
            };
            final String nullRows = """
                    v
                    null
                    null
                    null
                    null
                    """;
            for (String keyedCase : keyedCases) {
                assertQuery("SELECT (" + keyedCase + ")::int v FROM sw")
                        .noLeakCheck()
                        .expectSize()
                        .returns(nullRows);
            }
            // a symbol computed by the query has no static symbol table
            assertQuery("SELECT (CASE s WHEN 'A' THEN NULL WHEN 'B' THEN NULL WHEN NULL THEN NULL ELSE NULL END)::int v"
                    + " FROM (SELECT concat(k_symbol, '')::symbol s FROM sw)")
                    .noLeakCheck()
                    .expectSize()
                    .returns(nullRows);
        });
    }

    @Test
    public void testArrayKeyEmptyArray() throws Exception {
        // '=' types the ARRAY[] literal as a DOUBLE array of its own dimensionality, so it equals
        // every empty DOUBLE[], whether ARRAY[], a text cast or a slice made it, and no DOUBLE[][]
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, a DOUBLE[], m DOUBLE[][])");
            execute("""
                    INSERT INTO t VALUES
                      (1, ARRAY[], '{}'::double[][]),
                      (2, '{}'::double[], ARRAY[[1.0]]),
                      (3, ARRAY[]::double[], NULL),
                      (4, ARRAY[1.0, 2.0][2:2], '{}'::double[][]),
                      (5, ARRAY[1.0], ARRAY[[1.0]]),
                      (6, NULL, NULL)""");
            assertQuery("""
                    SELECT x,
                        CASE a WHEN ARRAY[] THEN 'empty' WHEN ARRAY[1.0] THEN 'one' WHEN NULL THEN 'null' ELSE 'other' END ka,
                        a = ARRAY[] eq_a,
                        CASE m WHEN ARRAY[] THEN 'flat' WHEN '{}'::double[][] THEN 'empty' WHEN NULL THEN 'null' ELSE 'other' END km,
                        m = ARRAY[] eq_m_flat, m = '{}'::double[][] eq_m
                    FROM t""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tka\teq_a\tkm\teq_m_flat\teq_m
                            1\tempty\ttrue\tempty\tfalse\ttrue
                            2\tempty\ttrue\tother\tfalse\tfalse
                            3\tempty\ttrue\tnull\tfalse\tfalse
                            4\tempty\ttrue\tempty\tfalse\ttrue
                            5\tone\tfalse\tother\tfalse\tfalse
                            6\tnull\tfalse\tnull\tfalse\tfalse
                            """);
            for (String key : new String[]{"ARRAY[]", "'{}'::double[]", "ARRAY[]::double[]", "ARRAY[1.0, 2.0][2:2]"}) {
                assertQuery("SELECT x FROM t WHERE CASE a WHEN " + key + " THEN true ELSE false END")
                        .noLeakCheck()
                        .returns("""
                                x
                                1
                                2
                                3
                                4
                                """);
            }
            // an ARRAY[] operand takes the DOUBLE[] type too
            assertQuery("SELECT CASE ARRAY[] WHEN ARRAY[1.0] THEN 'one' WHEN ARRAY[] THEN 'empty' END k, ARRAY[] = ARRAY[] eq")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\teq
                            empty\ttrue
                            """);
        });
    }

    @Test
    public void testArrayKeyIsClosedOnError() throws Exception {
        // An array key holds native memory, and switch() frees the keys it converted when a later
        // key fails. Every value type has a CASE, so a duplicate key is the failure that remains.
        final String sql = "SELECT CASE ARRAY[1.0] WHEN ARRAY[1.0] THEN 1 WHEN ARRAY[1.0] THEN 2 END";
        assertQuery(sql).fails(sql.lastIndexOf("ARRAY[") + 5, "duplicate branch");
    }

    @Test
    public void testArrayKeyMatchesAsEquals() throws Exception {
        // '=' compares DOUBLE arrays element by element within the DOUBLE tolerance, so the first key
        // equal to the value picks the branch. An array of other dimensions equals no value.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, a DOUBLE[])");
            execute("INSERT INTO t VALUES (1, ARRAY[1.0, 2.0]), (2, ARRAY[1.00000000001, 2.0]), (3, ARRAY[3.0]), (4, ARRAY[4.0]), (5, NULL)");
            assertQuery("""
                    SELECT x, CASE a WHEN ARRAY[[1.0, 2.0]] THEN 'matrix' WHEN ARRAY[1.0, 2.0] THEN 'one two'
                        WHEN ARRAY[3.0] THEN 'three' WHEN NULL THEN 'null' ELSE 'other' END k,
                        a = ARRAY[1.0, 2.0] eq
                    FROM t""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tk\teq
                            1\tone two\ttrue
                            2\tone two\ttrue
                            3\tthree\tfalse
                            4\tother\tfalse
                            5\tnull\tfalse
                            """);
        });
    }

    @Test
    public void testArrayKeyWeakDimensions() throws Exception {
        // An undefined $1 leaves 'a + $1' without dimensionality until it is bound, so switch()
        // keeps the keys of every dimensionality and compares them at run time, as '=' does
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, a DOUBLE[])");
            execute("INSERT INTO t VALUES (1, ARRAY[1.0, 2.0]), (2, ARRAY[5.0, 5.0]), (3, NULL)");
            bindVariableService.clear();
            try (
                    RecordCursorFactory factory = select("""
                            SELECT x,
                                CASE a + $1 WHEN ARRAY[[2.0, 4.0]] THEN 'matrix' WHEN ARRAY[] THEN 'empty'
                                    WHEN ARRAY[2.0, 4.0] THEN 'match' ELSE 'other' END k,
                                a + $1 = ARRAY[2.0, 4.0] eq
                            FROM t""");
                    DirectArray first = doubleArray(1.0, 2.0);
                    DirectArray second = doubleArray(-3.0, -1.0)
            ) {
                bindVariableService.setArray(0, first);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor("""
                            x\tk\teq
                            1\tmatch\ttrue
                            2\tother\tfalse
                            3\tother\tfalse
                            """, cursor, factory.getMetadata(), true);
                }
                bindVariableService.setArray(0, second);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor("""
                            x\tk\teq
                            1\tother\tfalse
                            2\tmatch\ttrue
                            3\tother\tfalse
                            """, cursor, factory.getMetadata(), true);
                }
            }
        });
    }

    @Test
    public void testBinaryKeyMatchesAsEquals() throws Exception {
        // A BINARY key matches a value of the same bytes, as with '=': row 2 differs from the first
        // key in its last byte only, and row 3 is a prefix of it
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, from_base64(CASE x WHEN 1 THEN 'AQI=' WHEN 2 THEN 'AQM=' WHEN 3 THEN 'AQ==' END) b
                        FROM long_sequence(4)
                    )""");
            assertQuery("""
                    SELECT x, CASE b WHEN from_base64('AQI=') THEN '1,2' WHEN from_base64('AQM=') THEN '1,3'
                        WHEN NULL THEN 'null' ELSE 'other' END k,
                        b = from_base64('AQI=') eq, b = NULL eq_null
                    FROM t""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tk\teq\teq_null
                            1\t1,2\ttrue\tfalse
                            2\t1,3\tfalse\tfalse
                            3\tother\tfalse\tfalse
                            4\tnull\tfalse\ttrue
                            """);
        });
    }

    @Test
    public void testBindVar() throws Exception {
        assertQuery("""
                select\s
                    a,
                    case a
                        when '1' then $1
                        when '2' then $2
                        else $3
                    end k
                from test""")
                .ddl("create table test as (select cast(x as varchar) a, timestamp_sequence(0, 1000000) ts from long_sequence(5))")
                .fails(48, "CASE values cannot be bind variables");
    }

    @Test
    public void testBindVarAsKey() throws Exception {
        assertQuery("SELECT CASE $1 WHEN 'a' THEN b ELSE c END FROM test")
                .ddl("CREATE TABLE test AS (SELECT rnd_str('a', 'b') b, rnd_str('c', 'd') c FROM long_sequence(5))")
                .fails(12, "bind variable is not supported here, please use column instead");
    }

    @Test
    public void testBooleanDuplicateFalse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when false then 'HELLO'
                        when false then 'HELLO2'
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_boolean() x," +
                        " rnd_str() a," +
                        " rnd_str() b," +
                        " rnd_str() c" +
                        " from long_sequence(20)" +
                        ")")
                .fails(92, "duplicate branch");
    }

    @Test
    public void testBooleanDuplicateTrue() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when true then 'HELLO'
                        when true then 'HELLO2'
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_boolean() x," +
                        " rnd_str() a," +
                        " rnd_str() b," +
                        " rnd_str() c" +
                        " from long_sequence(20)" +
                        ")")
                .fails(91, "duplicate branch");
    }

    @Test
    public void testBooleanDuplicateWayTooManyBranches() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when false then 'HELLO'
                        when true then 'HELLO2'
                        when false then 'HELLO3'
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_boolean() x," +
                        " rnd_str() a," +
                        " rnd_str() b," +
                        " rnd_str() c" +
                        " from long_sequence(20)" +
                        ")")
                .fails(124, "too many branches");
    }

    @Test
    public void testBooleanIgnoredElseIsClosed() throws Exception {
        // WHEN true and WHEN false leave the ELSE nothing to match, and switch() frees it
        assertQuery("SELECT b, CASE b WHEN true THEN 'yes' WHEN false THEN 'no' ELSE trim(v) END k FROM t")
                .ddl("CREATE TABLE t AS (SELECT x % 2 = 0 b, (' v' || x)::VARCHAR v FROM long_sequence(3))")
                .expectSize()
                .returns("""
                        b\tk
                        false\tno
                        true\tyes
                        false\tno
                        """);
    }

    @Test
    public void testBooleanToStrOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when true then 'HELLO'
                        else c
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_boolean() x," +
                        " rnd_str() a," +
                        " rnd_str() b," +
                        " rnd_str() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        false\tWCPS\tYRXPE\tRXG\tRXG
                        false\tUXIBBT\tGWFFYUD\tYQEHBH\tYQEHBH
                        false\tLPD\tSBEOUOJS\tUED\tUED
                        true\tULOFJGE\tRSZSRYRF\tTMHGOOZZVD\tHELLO
                        true\tYICCXZOUIC\tKGH\tVSDOTS\tHELLO
                        true\tYCTGQO\tXWCK\tSUWDSWU\tHELLO
                        false\tOLNVTI\tZXIOVI\tSMSSUQ\tSMSSUQ
                        false\tTKVV\tOJIPHZ\tIHVL\tIHVL
                        true\tLJU\tGLHMLLEOYP\tIPZIMNZZR\tHELLO
                        true\tBEZGHWVD\tLOPJOX\tRGIIHYH\tHELLO
                        true\tMYSSMPGLUO\tZHZSQLDGL\tIFOUSZM\tHELLO
                        true\tEBNDCQ\tHNOMVELLKK\tWNWIFFLR\tHELLO
                        true\tMNXKUIZ\tIGYV\tFKWZ\tHELLO
                        true\tGXHFVWSWSR\tONFCLTJCKF\tNTO\tHELLO
                        false\tUKL\tXSLUQD\tPHNIMYF\tPHNIMYF
                        true\tNPH\tPBNH\tWWC\tHELLO
                        false\tTNLE\tUHH\tGGLN\tGGLN
                        false\tLCBDMIGQ\tKHT\tZSLQVFGPP\tZSLQVFGPP
                        true\tXBHYSBQYMI\tSVTNPIW\tFKPEV\tHELLO
                        false\tFNWG\tDGGI\tDVRVNGS\tDVRVNGS
                        """);
    }

    @Test
    public void testBooleanToStrOrElseReversed() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when false then c
                        else 'HELLO'
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_boolean() x," +
                        " rnd_str() a," +
                        " rnd_str() b," +
                        " rnd_str() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        false\tWCPS\tYRXPE\tRXG\tRXG
                        false\tUXIBBT\tGWFFYUD\tYQEHBH\tYQEHBH
                        false\tLPD\tSBEOUOJS\tUED\tUED
                        true\tULOFJGE\tRSZSRYRF\tTMHGOOZZVD\tHELLO
                        true\tYICCXZOUIC\tKGH\tVSDOTS\tHELLO
                        true\tYCTGQO\tXWCK\tSUWDSWU\tHELLO
                        false\tOLNVTI\tZXIOVI\tSMSSUQ\tSMSSUQ
                        false\tTKVV\tOJIPHZ\tIHVL\tIHVL
                        true\tLJU\tGLHMLLEOYP\tIPZIMNZZR\tHELLO
                        true\tBEZGHWVD\tLOPJOX\tRGIIHYH\tHELLO
                        true\tMYSSMPGLUO\tZHZSQLDGL\tIFOUSZM\tHELLO
                        true\tEBNDCQ\tHNOMVELLKK\tWNWIFFLR\tHELLO
                        true\tMNXKUIZ\tIGYV\tFKWZ\tHELLO
                        true\tGXHFVWSWSR\tONFCLTJCKF\tNTO\tHELLO
                        false\tUKL\tXSLUQD\tPHNIMYF\tPHNIMYF
                        true\tNPH\tPBNH\tWWC\tHELLO
                        false\tTNLE\tUHH\tGGLN\tGGLN
                        false\tLCBDMIGQ\tKHT\tZSLQVFGPP\tZSLQVFGPP
                        true\tXBHYSBQYMI\tSVTNPIW\tFKPEV\tHELLO
                        false\tFNWG\tDGGI\tDVRVNGS\tDVRVNGS
                        """);
    }

    @Test
    public void testBooleanToStrOrMoreBranches() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when true then 'HELLO'
                        when false then c
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_boolean() x," +
                        " rnd_str() a," +
                        " rnd_str() b," +
                        " rnd_str() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        false\tWCPS\tYRXPE\tRXG\tRXG
                        false\tUXIBBT\tGWFFYUD\tYQEHBH\tYQEHBH
                        false\tLPD\tSBEOUOJS\tUED\tUED
                        true\tULOFJGE\tRSZSRYRF\tTMHGOOZZVD\tHELLO
                        true\tYICCXZOUIC\tKGH\tVSDOTS\tHELLO
                        true\tYCTGQO\tXWCK\tSUWDSWU\tHELLO
                        false\tOLNVTI\tZXIOVI\tSMSSUQ\tSMSSUQ
                        false\tTKVV\tOJIPHZ\tIHVL\tIHVL
                        true\tLJU\tGLHMLLEOYP\tIPZIMNZZR\tHELLO
                        true\tBEZGHWVD\tLOPJOX\tRGIIHYH\tHELLO
                        true\tMYSSMPGLUO\tZHZSQLDGL\tIFOUSZM\tHELLO
                        true\tEBNDCQ\tHNOMVELLKK\tWNWIFFLR\tHELLO
                        true\tMNXKUIZ\tIGYV\tFKWZ\tHELLO
                        true\tGXHFVWSWSR\tONFCLTJCKF\tNTO\tHELLO
                        false\tUKL\tXSLUQD\tPHNIMYF\tPHNIMYF
                        true\tNPH\tPBNH\tWWC\tHELLO
                        false\tTNLE\tUHH\tGGLN\tGGLN
                        false\tLCBDMIGQ\tKHT\tZSLQVFGPP\tZSLQVFGPP
                        true\tXBHYSBQYMI\tSVTNPIW\tFKPEV\tHELLO
                        false\tFNWG\tDGGI\tDVRVNGS\tDVRVNGS
                        """);
    }

    @Test
    public void testBooleanToStrOrMoreBranchesReversed() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when false then c
                        when true then 'HELLO'
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_boolean() x," +
                        " rnd_str() a," +
                        " rnd_str() b," +
                        " rnd_str() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        false\tWCPS\tYRXPE\tRXG\tRXG
                        false\tUXIBBT\tGWFFYUD\tYQEHBH\tYQEHBH
                        false\tLPD\tSBEOUOJS\tUED\tUED
                        true\tULOFJGE\tRSZSRYRF\tTMHGOOZZVD\tHELLO
                        true\tYICCXZOUIC\tKGH\tVSDOTS\tHELLO
                        true\tYCTGQO\tXWCK\tSUWDSWU\tHELLO
                        false\tOLNVTI\tZXIOVI\tSMSSUQ\tSMSSUQ
                        false\tTKVV\tOJIPHZ\tIHVL\tIHVL
                        true\tLJU\tGLHMLLEOYP\tIPZIMNZZR\tHELLO
                        true\tBEZGHWVD\tLOPJOX\tRGIIHYH\tHELLO
                        true\tMYSSMPGLUO\tZHZSQLDGL\tIFOUSZM\tHELLO
                        true\tEBNDCQ\tHNOMVELLKK\tWNWIFFLR\tHELLO
                        true\tMNXKUIZ\tIGYV\tFKWZ\tHELLO
                        true\tGXHFVWSWSR\tONFCLTJCKF\tNTO\tHELLO
                        false\tUKL\tXSLUQD\tPHNIMYF\tPHNIMYF
                        true\tNPH\tPBNH\tWWC\tHELLO
                        false\tTNLE\tUHH\tGGLN\tGGLN
                        false\tLCBDMIGQ\tKHT\tZSLQVFGPP\tZSLQVFGPP
                        true\tXBHYSBQYMI\tSVTNPIW\tFKPEV\tHELLO
                        false\tFNWG\tDGGI\tDVRVNGS\tDVRVNGS
                        """);
    }

    @Test
    public void testBooleanTooManyBranchesIgnoreElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when true then 'HELLO'
                        when false then 'HELLO2'
                        else c
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_boolean() x," +
                        " rnd_str() a," +
                        " rnd_str() b," +
                        " rnd_str() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        false\tWCPS\tYRXPE\tRXG\tHELLO2
                        false\tUXIBBT\tGWFFYUD\tYQEHBH\tHELLO2
                        false\tLPD\tSBEOUOJS\tUED\tHELLO2
                        true\tULOFJGE\tRSZSRYRF\tTMHGOOZZVD\tHELLO
                        true\tYICCXZOUIC\tKGH\tVSDOTS\tHELLO
                        true\tYCTGQO\tXWCK\tSUWDSWU\tHELLO
                        false\tOLNVTI\tZXIOVI\tSMSSUQ\tHELLO2
                        false\tTKVV\tOJIPHZ\tIHVL\tHELLO2
                        true\tLJU\tGLHMLLEOYP\tIPZIMNZZR\tHELLO
                        true\tBEZGHWVD\tLOPJOX\tRGIIHYH\tHELLO
                        true\tMYSSMPGLUO\tZHZSQLDGL\tIFOUSZM\tHELLO
                        true\tEBNDCQ\tHNOMVELLKK\tWNWIFFLR\tHELLO
                        true\tMNXKUIZ\tIGYV\tFKWZ\tHELLO
                        true\tGXHFVWSWSR\tONFCLTJCKF\tNTO\tHELLO
                        false\tUKL\tXSLUQD\tPHNIMYF\tHELLO2
                        true\tNPH\tPBNH\tWWC\tHELLO
                        false\tTNLE\tUHH\tGGLN\tHELLO2
                        false\tLCBDMIGQ\tKHT\tZSLQVFGPP\tHELLO2
                        true\tXBHYSBQYMI\tSVTNPIW\tFKPEV\tHELLO
                        false\tFNWG\tDGGI\tDVRVNGS\tHELLO2
                        """);
    }

    @Test
    public void testDiscardedBranchColumnKeysImplicitAggregate() throws Exception {
        // a CASE that reads a column only in a branch no key value selects still reads the column: next to an
        // aggregate it keys the rows, as the same CASE that folds to a constant does, so it returns no row over no
        // rows, where a key that reads no column returns one
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::INT i FROM long_sequence(4))");
            bindVariableService.clear();
            bindVariableService.setBoolean("b", true);
            bindVariableService.setBoolean("f", false);
            final String[] decimalKeyed = {
                    "SELECT CASE (null % 1)::DECIMAL(2, 2) WHEN 1 THEN i > 0 WHEN 4 THEN :f ELSE :b END k, avg(i) a FROM t",
                    "SELECT CASE (null % 1)::DECIMAL(2, 2) WHEN 1 THEN i > 0 WHEN 4 THEN false ELSE true END k, avg(i) a FROM t"
            };
            for (String sql : decimalKeyed) {
                assertQuery(sql).noLeakCheck().expectSize().returns("k\ta\ntrue\t2.5\n");
                assertQuery(sql + " WHERE i > 10").noLeakCheck().expectSize().returns("k\ta\n");
            }
            final String[] booleanKeyed = {
                    "SELECT CASE :b WHEN true THEN 1 WHEN false THEN 2 ELSE i END k, sum(i) s FROM t",
                    "SELECT CASE true WHEN true THEN 1 WHEN false THEN 2 ELSE i END k, sum(i) s FROM t"
            };
            for (String sql : booleanKeyed) {
                assertQuery(sql).noLeakCheck().expectSize().returns("k\ts\n1\t10\n");
                assertQuery(sql + " WHERE i > 10").noLeakCheck().expectSize().returns("k\ts\n");
            }
            assertQuery("SELECT CASE :b WHEN true THEN 1 WHEN false THEN 2 ELSE 3 END k, sum(i) s FROM t WHERE i > 10")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("k\ts\n1\tnull\n");
        });
    }

    @Test
    public void testBooleanIgnoredElseDecidesNoFlag() throws Exception {
        // WHEN true and WHEN false leave the ELSE nothing to match: the CASE is as constant as its key and other
        // branches, and neither random nor serial for an ELSE that is, on either planner
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::INT i, x % 2 = 0 bo, ('s' || x) s FROM long_sequence(3))");
            for (String isLegacy : new String[]{"false", "true"}) {
                setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, isLegacy);
                bindVariableService.clear();
                bindVariableService.setBoolean("b", true);
                assertQuery("SELECT CASE :b WHEN true THEN 1 WHEN false THEN 2 ELSE i END k FROM t")
                        .noLeakCheck()
                        .expectSize()
                        .returns("k\n1\n1\n1\n");
                bindVariableService.setBoolean("b", false);
                assertQuery("SELECT CASE :b WHEN false THEN 2 WHEN true THEN 1 ELSE i END k FROM t")
                        .noLeakCheck()
                        .expectSize()
                        .returns("k\n2\n2\n2\n");
                assertQuery("SELECT CASE bo WHEN true THEN 'a'::SYMBOL WHEN false THEN 'b'::SYMBOL ELSE s::SYMBOL END k FROM t")
                        .noLeakCheck()
                        .expectSize()
                        .returns("k\nb\na\nb\n");
                assertQuery("SELECT CASE bo WHEN true THEN 1 WHEN false THEN 2 ELSE rnd_int() END k FROM t")
                        .noLeakCheck()
                        .expectSize()
                        .returns("k\n2\n1\n2\n");
                assertQuery("SELECT CASE true WHEN true THEN 1 WHEN false THEN i ELSE rnd_int() END k FROM t")
                        .noLeakCheck()
                        .expectSize()
                        .returns("k\n1\n1\n1\n");
            }
        });
    }

    @Test
    public void testUnmatchableWhenDecidesNoFlag() throws Exception {
        // a WHEN constant that no key value equals leaves its branch nothing to match: the CASE is as constant as its
        // key and other branches, and neither random nor serial for a branch that is, on either planner
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x::INT i, x::BYTE b, x::SHORT sh, x l, x % 2 = 0 bo, ('s' || x) s,
                            (x * 1_000)::DATE d, (x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(3)
                    )""");
            final String[] unmatchable = {
                    "CASE b WHEN 1000 THEN %s ELSE 7 END",
                    "CASE b WHEN -129 THEN %s ELSE 7 END",
                    "CASE b WHEN NULL THEN %s ELSE 7 END",
                    "CASE b WHEN NULL::STRING THEN %s ELSE 7 END",
                    "CASE b WHEN NULL::VARCHAR THEN %s ELSE 7 END",
                    "CASE sh WHEN 100_000 THEN %s ELSE 7 END",
                    "CASE sh WHEN NULL THEN %s ELSE 7 END",
                    "CASE sh WHEN -40_000 THEN %s ELSE 7 END",
                    "CASE i WHEN 3_000_000_000L THEN %s ELSE 7 END",
                    "CASE i WHEN -2_147_483_648L THEN %s ELSE 7 END",
                    "CASE bo WHEN NULL THEN %s ELSE 7 END",
                    "CASE d WHEN '1970-01-01T00:00:01.000001Z'::TIMESTAMP THEN %s ELSE 7 END",
                    "CASE ts WHEN '1970-01-01T00:00:01.000000001Z'::TIMESTAMP_NS THEN %s ELSE 7 END",
                    "CASE 1::BYTE WHEN 1000 THEN %s ELSE 7 END",
                    "CASE true WHEN NULL THEN %s ELSE 7 END",
                    "CASE i WHEN 3_000_000_000L THEN %s WHEN 2 THEN 8 ELSE 7 END",
                    "CASE b WHEN 1000 THEN %s WHEN NULL THEN %<s WHEN 2 THEN 8 ELSE 7 END"
            };
            final String[] branches = {"i", "rnd_int()", "s::SYMBOL::INT", "l + i"};
            for (String isLegacy : new String[]{"false", "true"}) {
                setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, isLegacy);
                for (String sql : unmatchable) {
                    final boolean isTwoBranched = sql.contains("WHEN 2 THEN 8");
                    for (String branch : branches) {
                        assertQuery("SELECT " + String.format(sql, branch) + " k FROM t")
                                .noLeakCheck()
                                .expectSize()
                                .returns(isTwoBranched ? "k\n7\n8\n7\n" : "k\n7\n7\n7\n");
                    }
                }
            }
        });
    }

    @Test
    public void testBooleanKeyWhenNullMatchesNothing() throws Exception {
        assertQuery("""
                SELECT b,
                    CASE b WHEN null THEN 'null' ELSE 'other' END k,
                    CASE WHEN b = null THEN 'null' ELSE 'other' END s,
                    CASE b WHEN null THEN 'null' WHEN true THEN 't' WHEN false THEN 'f' END k3
                FROM t""")
                .ddl("CREATE TABLE t AS (SELECT x % 2 = 0 b FROM long_sequence(2))")
                .expectSize()
                .returns("""
                        b\tk\ts\tk3
                        false\tother\tother\tf
                        true\tother\tother\tt
                        """);
    }

    @Test
    public void testBranchTypeMismatch() throws Exception {
        assertQuery("SELECT CASE u WHEN 123 THEN 'a' ELSE 'b' END FROM test")
                .ddl("CREATE TABLE test AS (SELECT rnd_uuid4() u FROM long_sequence(5))")
                .fails(19, "type mismatch [expected=UUID, actual=INT]");
    }

    @Test
    public void testBranchTypeNotConvertibleToLaterBranchType() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, 'a'::char c, 'abc' s, 'abc'::symbol sym, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid u, '1.2.3.4'::ipv4 ip
                        FROM long_sequence(1)
                    )""");
            assertQuery("SELECT CASE x WHEN 1 THEN c WHEN 2 THEN u ELSE s END FROM t")
                    .noLeakCheck()
                    .fails(26, "inconvertible types: CHAR -> UUID [from=CHAR, to=UUID]");
            assertQuery("SELECT CASE x WHEN 1 THEN sym WHEN 2 THEN ip ELSE s END FROM t")
                    .noLeakCheck()
                    .fails(26, "inconvertible types: SYMBOL -> IPv4 [from=SYMBOL, to=IPv4]");
        });
    }

    @Test
    public void testByteOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when cast(90 as byte) then a
                        when cast(57 as byte) then c
                        when cast(31 as byte) then 'Z'
                        else b
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_byte() x," +
                        " rnd_char() a," +
                        " rnd_char() b," +
                        " rnd_char() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        76\tT\tJ\tW\tJ
                        79\tP\tS\tW\tS
                        90\tY\tR\tX\tY
                        74\tE\tH\tN\tH
                        32\tX\tG\tZ\tG
                        77\tX\tU\tX\tU
                        101\tB\tB\tT\tB
                        89\tP\tG\tW\tG
                        112\tF\tY\tU\tY
                        117\tE\tY\tY\tY
                        86\tE\tH\tB\tH
                        65\tF\tO\tW\tO
                        73\tP\tD\tX\tD
                        119\tS\tB\tE\tB
                        57\tU\tO\tJ\tJ
                        103\tH\tR\tU\tR
                        58\tD\tR\tQ\tR
                        20\tU\tL\tO\tL
                        54\tJ\tG\tE\tG
                        31\tJ\tR\tS\tZ
                        """);
    }

    @Test
    public void testCastValueToIPv4_1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select x, rnd_ipv4('54.23.11.87/8', 2) ip from long_sequence(5))");
            assertQuery("""
                    select\s
                        x,
                        ip,
                        case x
                            when 1 then ip
                            when 2 then null
                            else '127.0.0.1'
                        end k
                    from x""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tip\tk
                            1\t54.206.96.238\t54.206.96.238
                            2\t\t
                            3\t54.98.173.21\t127.0.0.1
                            4\t54.15.250.138\t127.0.0.1
                            5\t\t127.0.0.1
                            """);
        });
    }

    @Test
    public void testCastValueToIPv4_2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select x, rnd_ipv4('54.23.11.87/8', 2) ip from long_sequence(5))");
            assertQuery("""
                    select\s
                        x,
                        ip,
                        case x
                            when 1 then '192.168.1.1'
                            else ip
                        end k
                    from x""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tip\tk
                            1\t54.206.96.238\t192.168.1.1
                            2\t\t
                            3\t54.98.173.21\t54.98.173.21
                            4\t54.15.250.138\t54.15.250.138
                            5\t\t
                            """);
        });
    }

    @Test
    public void testCastValueToLong256() throws Exception {
        execute(
                "create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_int() a," +
                        " rnd_long() b," +
                        " rnd_long256() c" +
                        " from long_sequence(20)" +
                        ")"
        );

        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when -920 then a
                        when 701 then c
                        when -714 then 350
                    end k
                from tanc""")
                .fails(94, "inconvertible types: LONG256 -> INT [from=LONG256, to=INT]");
    }

    @Test
    public void testCastValueToUuid1() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table tanc as (" +
                            "select rnd_int() % 1000 x," +
                            " rnd_int() a," +
                            " rnd_long() b," +
                            " rnd_long256() c, " +
                            " rnd_uuid4() d" +
                            " from long_sequence(20)" +
                            ")"
            );
            assertQuery("""
                    select\s
                        x,
                        a,
                        b,
                        c,
                        d,
                        case x
                            when -920 then a
                            when -405 then 350
                            when 968 then d
                        end k
                    from tanc""")
                    .noLeakCheck()
                    .fails(128, "inconvertible types: UUID -> INT [from=UUID, to=INT]");
        });
    }

    @Test
    public void testCastValueToUuid2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select x, rnd_uuid4() u from long_sequence(5))");
            assertQuery("""
                    select\s
                        x,
                        u,
                        case x
                            when 1 then u
                            when 2 then 'b5b2159a-2356-4217-965d-4c984f0ffa8a'
                            when 3 then null
                            else '00000000-0000-0000-0000-000000000000'
                        end k
                    from x""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tu\tk
                            1\t0010cde8-12ce-40ee-8010-a928bb8b9650\t0010cde8-12ce-40ee-8010-a928bb8b9650
                            2\t9f9b2131-d49f-4d1d-ab81-39815c50d341\tb5b2159a-2356-4217-965d-4c984f0ffa8a
                            3\t7bcd48d8-c77a-4655-b2a2-15ba0462ad15\t
                            4\tb5b2159a-2356-4217-965d-4c984f0ffa8a\t00000000-0000-0000-0000-000000000000
                            5\te8beef38-cd7b-43d8-9b2d-34586f6275fa\t00000000-0000-0000-0000-000000000000
                            """);
        });
    }

    @Test
    public void testCastValueToUuid3() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select x, rnd_uuid4() u from long_sequence(5))");
            assertQuery("""
                    select\s
                        x,
                        u,
                        case x
                            when 1 then '00000000-0000-0000-0000-000000000000'
                            else u
                        end k
                    from x""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tu\tk
                            1\t0010cde8-12ce-40ee-8010-a928bb8b9650\t00000000-0000-0000-0000-000000000000
                            2\t9f9b2131-d49f-4d1d-ab81-39815c50d341\t9f9b2131-d49f-4d1d-ab81-39815c50d341
                            3\t7bcd48d8-c77a-4655-b2a2-15ba0462ad15\t7bcd48d8-c77a-4655-b2a2-15ba0462ad15
                            4\tb5b2159a-2356-4217-965d-4c984f0ffa8a\tb5b2159a-2356-4217-965d-4c984f0ffa8a
                            5\te8beef38-cd7b-43d8-9b2d-34586f6275fa\te8beef38-cd7b-43d8-9b2d-34586f6275fa
                            """);
        });
    }

    @Test
    public void testCastValueToUuid4() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select x, rnd_uuid4() u from long_sequence(5))");
            assertQuery("""
                    select\s
                        x,
                        u,
                        case x
                            when 1 then null
                            else u
                        end k
                    from x""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tu\tk
                            1\t0010cde8-12ce-40ee-8010-a928bb8b9650\t
                            2\t9f9b2131-d49f-4d1d-ab81-39815c50d341\t9f9b2131-d49f-4d1d-ab81-39815c50d341
                            3\t7bcd48d8-c77a-4655-b2a2-15ba0462ad15\t7bcd48d8-c77a-4655-b2a2-15ba0462ad15
                            4\tb5b2159a-2356-4217-965d-4c984f0ffa8a\tb5b2159a-2356-4217-965d-4c984f0ffa8a
                            5\te8beef38-cd7b-43d8-9b2d-34586f6275fa\te8beef38-cd7b-43d8-9b2d-34586f6275fa
                            """);
        });
    }

    @Test
    public void testCharOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when 'L' then a
                        when 'O' then c
                        when 'T' then 'Z'
                        else b
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_char() x," +
                        " rnd_char() a," +
                        " rnd_char() b," +
                        " rnd_char() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        V\tT\tJ\tW\tJ
                        C\tP\tS\tW\tS
                        H\tY\tR\tX\tR
                        P\tE\tH\tN\tH
                        R\tX\tG\tZ\tG
                        S\tX\tU\tX\tU
                        I\tB\tB\tT\tB
                        G\tP\tG\tW\tG
                        F\tF\tY\tU\tY
                        D\tE\tY\tY\tY
                        Q\tE\tH\tB\tH
                        H\tF\tO\tW\tO
                        L\tP\tD\tX\tP
                        Y\tS\tB\tE\tB
                        O\tU\tO\tJ\tJ
                        S\tH\tR\tU\tR
                        E\tD\tR\tQ\tR
                        Q\tU\tL\tO\tL
                        F\tJ\tG\tE\tG
                        T\tJ\tR\tS\tZ
                        """);
    }

    @Test
    public void testCharOrSymbolBranchWithIPv4OrUuidResult() throws Exception {
        // a STRING branch takes the result type of a CHAR or SYMBOL branch to IPv4 or UUID, which
        // the CHAR or SYMBOL branch cannot be read as: the query fails to compile in any order,
        // and an explicit cast of the CHAR or SYMBOL branch makes it work; SWITCH folds the ELSE
        // branch type first
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, ch CHAR, sym_ip SYMBOL, sym_uid SYMBOL, ip IPv4, uid UUID)");
            execute("""
                    INSERT INTO t VALUES
                        (0, 'a', '9.9.9.9', '11111111-1111-1111-1111-111111111111', '1.2.3.4', '22222222-2222-2222-2222-222222222222'),
                        (1, 'b', null, null, null, null),
                        (2, 'c', '8.8.8.8', '33333333-3333-3333-3333-333333333333', '4.3.2.1', '44444444-4444-4444-4444-444444444444')
                    """);
            assertQuery("SELECT CASE k WHEN 0 THEN sym_ip WHEN 1 THEN ip ELSE '5.6.7.8' END FROM t")
                    .noLeakCheck()
                    .fails(26, "inconvertible types: SYMBOL -> IPv4 [from=SYMBOL, to=IPv4]");
            assertQuery("SELECT CASE k WHEN 0 THEN ch WHEN 1 THEN ip ELSE sym_ip END FROM t")
                    .noLeakCheck()
                    .fails(26, "inconvertible types: CHAR -> IPv4 [from=CHAR, to=IPv4]");
            assertQuery("SELECT CASE k WHEN 0 THEN sym_ip WHEN 1 THEN ip ELSE ch END FROM t")
                    .noLeakCheck()
                    .fails(26, "inconvertible types: SYMBOL -> IPv4 [from=SYMBOL, to=IPv4]");
            assertQuery("SELECT CASE k WHEN 0 THEN ch WHEN 1 THEN uid ELSE '55555555-5555-5555-5555-555555555555' END FROM t")
                    .noLeakCheck()
                    .fails(26, "inconvertible types: CHAR -> UUID [from=CHAR, to=UUID]");
            assertQuery("SELECT CASE k WHEN 0 THEN sym_uid WHEN 1 THEN uid ELSE '55555555-5555-5555-5555-555555555555' END FROM t")
                    .noLeakCheck()
                    .fails(26, "inconvertible types: SYMBOL -> UUID [from=SYMBOL, to=UUID]");
            assertQuery("""
                    SELECT k,
                        CASE k WHEN 0 THEN sym_ip::IPv4 WHEN 1 THEN '5.6.7.8' ELSE ip END a,
                        CASE k WHEN 0 THEN ch::IPv4 WHEN 1 THEN '5.6.7.8' ELSE ip END b,
                        CASE k WHEN 0 THEN sym_uid::UUID WHEN 1 THEN '55555555-5555-5555-5555-555555555555' ELSE uid END c,
                        CASE k WHEN 0 THEN ch::UUID WHEN 1 THEN '55555555-5555-5555-5555-555555555555' ELSE uid END d
                    FROM t""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\ta\tb\tc\td
                            0\t9.9.9.9\t\t11111111-1111-1111-1111-111111111111\t
                            1\t5.6.7.8\t5.6.7.8\t55555555-5555-5555-5555-555555555555\t55555555-5555-5555-5555-555555555555
                            2\t4.3.2.1\t4.3.2.1\t44444444-4444-4444-4444-444444444444\t44444444-4444-4444-4444-444444444444
                            """);
        });
    }

    @Test
    public void testDateOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when cast('1970-01-01T00:55:56.086Z' as date) then a
                        when cast('1970-01-01T00:48:12.010Z' as date) then c
                        when cast('1970-01-01T00:43:07.029Z' as date) then 'Z'
                        else b
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_date() x," +
                        " rnd_char() a," +
                        " rnd_char() b," +
                        " rnd_char() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        1970-01-01T02:07:23.856Z\tT\tJ\tW\tJ
                        1970-01-01T00:43:07.029Z\tP\tS\tW\tZ
                        1970-01-01T00:14:24.006Z\tY\tR\tX\tR
                        1970-01-01T00:32:57.934Z\tE\tH\tN\tH
                        1970-01-01T01:00:00.060Z\tX\tG\tZ\tG
                        1970-01-01T01:52:00.859Z\tX\tU\tX\tU
                        1970-01-01T02:37:52.057Z\tB\tB\tT\tB
                        1970-01-01T02:03:42.727Z\tP\tG\tW\tG
                        1970-01-01T02:45:57.016Z\tF\tY\tU\tY
                        1970-01-01T02:30:11.353Z\tE\tY\tY\tY
                        1970-01-01T00:55:56.086Z\tE\tH\tB\tE
                        1970-01-01T01:24:20.057Z\tF\tO\tW\tO
                        1970-01-01T01:04:57.951Z\tP\tD\tX\tD
                        1970-01-01T01:38:37.157Z\tS\tB\tE\tB
                        1970-01-01T02:37:52.839Z\tU\tO\tJ\tO
                        1970-01-01T00:38:26.717Z\tH\tR\tU\tR
                        1970-01-01T00:48:12.010Z\tD\tR\tQ\tQ
                        1970-01-01T01:53:35.364Z\tU\tL\tO\tL
                        1970-01-01T00:08:55.106Z\tJ\tG\tE\tG
                        1970-01-01T02:04:44.767Z\tJ\tR\tS\tR
                        """);
    }

    @Test
    public void testDecimalKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT x::decimal(10,2) d FROM long_sequence(2))");
            assertQuery("SELECT d, CASE d WHEN 1.00m THEN 'one' WHEN 2.5m THEN 'two' ELSE 'other' END k FROM test")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            d\tk
                            1.00\tone
                            2.00\tother
                            """);
            // a NULL of another type is the NULL of the column's type, as with =
            execute("INSERT INTO test VALUES (NULL)");
            assertQuery("SELECT d, CASE d WHEN NULL::int THEN 'null' WHEN 1 THEN 'one' ELSE 'other' END k, d = NULL::int n FROM test")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            d\tk\tn
                            1.00\tone\tfalse
                            2.00\tother\tfalse
                            \tnull\ttrue
                            """);
            assertQuery("SELECT CASE d WHEN 'a' THEN 1 ELSE 2 END FROM test")
                    .noLeakCheck()
                    .fails(19, "type mismatch [expected=DECIMAL(10,2), actual=CHAR]");
        });
    }

    @Test
    public void testDecimalKeyBeyondPrecision() throws Exception {
        // A key with more digits than the column's precision equals no value, as with '=', though
        // its bits fit the column's storage: the switch leaves it out, and two such keys that are
        // equal make no duplicate branch.
        assertMemoryLeak(() -> {
            // the column's type, its largest value, a key just over it, the same key spelled
            // otherwise, and how '=' lists that key in the plan
            final String[][] typeMaxAndOver = {
                    {"DECIMAL(1,0)", "9", "10", "10L", "10",
                            "switch(d, 9, 'max', 10, 'over', -10, '-over', 10, 'over again', -9, 'min', 'other') AS k, d = DECIMAL(2,0) constant AS eq"},
                    {"DECIMAL(19,0)", "9999999999999999999m", "10000000000000000000m", "10000000000000000000.0m", "10000000000000000000",
                            "switch(d, DECIMAL(19,0) constant, 'max', DECIMAL(20,0) constant, 'over', DECIMAL(20,0) constant, '-over', DECIMAL(21,1) constant, 'over again', DECIMAL(19,0) constant, 'min', 'other') AS k, d = DECIMAL(20,0) constant AS eq"},
                    {"DECIMAL(20,2)", "999999999999999999.99m", "1000000000000000000", "1000000000000000000.0m", "1000000000000000000.00",
                            "switch(d, DECIMAL(20,2) constant, 'max', 1000000000000000000, 'over', -1000000000000000000, '-over', DECIMAL(20,1) constant, 'over again', DECIMAL(20,2) constant, 'min', 'other') AS k, d = DECIMAL(19,0) constant AS eq"},
                    {"DECIMAL(39,0)", "9".repeat(39) + "m", "1" + "0".repeat(39) + "m", "1" + "0".repeat(39) + ".0m", "1" + "0".repeat(39),
                            "switch(d, DECIMAL(39,0) constant, 'max', DECIMAL(40,0) constant, 'over', DECIMAL(40,0) constant, '-over', DECIMAL(41,1) constant, 'over again', DECIMAL(39,0) constant, 'min', 'other') AS k, d = DECIMAL(40,0) constant AS eq"}
            };
            for (String[] row : typeMaxAndOver) {
                final String max = row[1];
                final String over = row[2];
                execute("CREATE TABLE t AS (SELECT x, CASE x WHEN 1 THEN " + max + " WHEN 2 THEN -" + max + " END::" + row[0] + " d FROM long_sequence(3))");
                assertQuery("SELECT x, CASE d WHEN " + max + " THEN 'max' WHEN " + over + " THEN 'over' WHEN -" + over + " THEN '-over'"
                        + " WHEN " + row[3] + " THEN 'over again' WHEN -" + max + " THEN 'min' ELSE 'other' END k, d = " + over + " eq FROM t")
                        .noLeakCheck()
                        .expectSize()
                        .withBatchPlan("""
                                ---------------------------------------
                                | Id | Operation    | Table | Workers |
                                ---------------------------------------
                                |  0 | Projection   |       |       1 |
                                |  1 | └─Table Scan | t     |       1 |
                                ---------------------------------------
                                
                                  0 - columns: [x, #b]
                                """.replace("#b", row[5]))
                        .withPlan("""
                                VirtualRecord
                                  functions: [x,case(['max','min','other',switch(d,#max,'max',-#max,'min','other')]),d=#over]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                                """
                                .replace("#max", max.replace("m", ""))
                                .replace("#over", row[4]))
                        .returns("""
                                x\tk\teq
                                1\tmax\tfalse
                                2\tmin\tfalse
                                3\tother\tfalse
                                """);
                execute("DROP TABLE t");
            }
        });
    }

    @Test
    public void testDecimalKeyDiffersInOneWord() throws Exception {
        // Keys that differ in one 64-bit word of a DECIMAL128 or DECIMAL256 are different keys: the
        // DECIMAL128 values share their low word, the DECIMAL256 ones their highest and lowest words
        assertMemoryLeak(() -> {
            final String[][] typeAndValues = {
                    {"DECIMAL(38,0)", "18446744073709551617m", "36893488147419103233m", "55340232221128654849m"},
                    {"DECIMAL(76,0)", "1m", "18446744073709551617m", "340282366920938463463374607431768211457m"}
            };
            for (String[] row : typeAndValues) {
                execute("CREATE TABLE t AS (SELECT x, CASE x WHEN 1 THEN " + row[1] + " WHEN 2 THEN " + row[2] + " WHEN 3 THEN " + row[3]
                        + " END::" + row[0] + " d FROM long_sequence(4))");
                assertQuery("SELECT x, CASE d WHEN " + row[1] + " THEN 'a' WHEN " + row[2] + " THEN 'b' WHEN " + row[3] + " THEN 'c' ELSE 'other' END k FROM t")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                x\tk
                                1\ta
                                2\tb
                                3\tc
                                4\tother
                                """);
                execute("DROP TABLE t");
            }
        });
    }

    @Test
    public void testDecimalKeyDuplicateBranch() throws Exception {
        // a key that '=' finds equal to an earlier one could never match, at any scale or type
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d64 DECIMAL(18,1), d128 DECIMAL(38,3), d256 DECIMAL(76,4))");
            for (String column : new String[]{"d64", "d128", "d256"}) {
                final String[] cases = {
                        "CASE " + column + " WHEN 1.5m THEN 1 WHEN 1.50m THEN 2 END",
                        "CASE " + column + " WHEN 2 THEN 1 WHEN 2.0m THEN 2 END",
                        "CASE " + column + " WHEN 3.0m THEN 1 WHEN 3L THEN 2 END",
                        "CASE " + column + " WHEN NULL THEN 1 WHEN 1 THEN 2 WHEN NULL THEN 3 END",
                        "CASE " + column + " WHEN NULL::int THEN 1 WHEN NULL THEN 2 END"
                };
                for (String caseExpr : cases) {
                    final String sql = "SELECT " + caseExpr + " FROM t";
                    assertQuery(sql).noLeakCheck().fails(sql.lastIndexOf("WHEN") + 5, "duplicate branch");
                }
            }
        });
    }

    @Test
    public void testDecimalKeyEveryWidth() throws Exception {
        // A DECIMAL key matches as '=' does, at every width: a key of another scale or of an
        // integer type matches the equal value, and NULL matches NULL. A key whose fractional
        // digits beyond the column's scale are not all zero matches nothing.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        x INT, d8 DECIMAL(2,1), d16 DECIMAL(4,1), d32 DECIMAL(9,2), d64 DECIMAL(18,1),
                        d128 DECIMAL(38,3), d256 DECIMAL(76,4)
                    )""");
            execute("""
                    INSERT INTO t SELECT x, v, v, v, v, v, v FROM (
                        SELECT x::int x, CASE x
                            WHEN 1 THEN 1.5m WHEN 2 THEN -1.5m WHEN 3 THEN 0.0m WHEN 4 THEN 2.0m WHEN 5 THEN NULL
                            WHEN 6 THEN 9.9m WHEN 7 THEN 3.0m WHEN 8 THEN -3.0m WHEN 9 THEN 4.0m
                        END v
                        FROM long_sequence(9)
                    )""");
            for (String column : new String[]{"d8", "d16", "d32", "d64", "d128", "d256"}) {
                assertQuery(("""
                        SELECT
                            x,
                            CASE #c
                                WHEN 1.5m THEN 'a' WHEN -1.50m THEN 'b' WHEN 2 THEN 'int' WHEN 3L THEN 'long'
                                WHEN (-3)::short THEN 'short' WHEN 4::byte THEN 'byte' WHEN 1.00001m THEN 'never'
                                WHEN NULL THEN 'null' ELSE 'other'
                            END simple,
                            CASE
                                WHEN #c = 1.5m THEN 'a' WHEN #c = -1.50m THEN 'b' WHEN #c = 2 THEN 'int' WHEN #c = 3L THEN 'long'
                                WHEN #c = (-3)::short THEN 'short' WHEN #c = 4::byte THEN 'byte' WHEN #c = 1.00001m THEN 'never'
                                WHEN #c IS NULL THEN 'null' ELSE 'other'
                            END searched
                        FROM t
                        """).replace("#c", column))
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                x\tsimple\tsearched
                                1\ta\ta
                                2\tb\tb
                                3\tother\tother
                                4\tint\tint
                                5\tnull\tnull
                                6\tother\tother
                                7\tlong\tlong
                                8\tshort\tshort
                                9\tbyte\tbyte
                                """);
            }
        });
    }

    @Test
    public void testDecimalKeyInFilterWithBindVariables() throws Exception {
        // The query fuzzer's shape: with bind variables the filter keeps the CASE, which the parser
        // turns into switch() over the DECIMAL column, where the literal form folds it away.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, CASE WHEN x % 2 = 0 THEN x::DECIMAL(18,1) END d FROM long_sequence(4))");
            final String filter = "(CASE WHEN d IS NULL THEN NULL END)::LONG > x OR CASE WHEN d IS NULL THEN 'n' END IS NOT NULL";
            for (boolean isTrue : new boolean[]{true, false}) {
                bindVariableService.clear();
                bindVariableService.setBoolean(0, isTrue);
                bindVariableService.setBoolean(1, true);
                assertQuery("SELECT x FROM t WHERE $1 = $2 AND (" + filter + ")")
                        .noLeakCheck()
                        .returns(isTrue ? "x\n1\n3\n" : "x\n");
                assertQuery("SELECT x FROM t WHERE " + isTrue + " = true AND (" + filter + ")")
                        .noLeakCheck()
                        .returns(isTrue ? "x\n1\n3\n" : "x\n");
            }
        });
    }

    @Test
    public void testDecimalKeyMatchesAsEquals() throws Exception {
        // The reference spells each key as 'NOT (d != k)', which the parser does not turn into
        // switch(). Keys carry up to one more fractional digit than the column, come as decimals
        // and integers, and outnumber what the hash maps hold before they grow.
        assertMemoryLeak(() -> {
            final int[][] precisionScales = {{2, 1}, {4, 1}, {9, 2}, {18, 1}, {38, 3}, {76, 4}};
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final ObjList<BigDecimal> keys = new ObjList<>();
            final StringBuilder sql = new StringBuilder();
            for (int[] precisionScale : precisionScales) {
                final int precision = precisionScale[0];
                final int scale = precisionScale[1];
                execute("CREATE TABLE t (d DECIMAL(" + precision + "," + scale + "))");
                final long bound = (long) Math.pow(10, Math.min(precision, 15));
                for (int iteration = 0; iteration < 5; iteration++) {
                    keys.clear();
                    for (int i = 0, n = 1 + rnd.nextInt(40); i < n; i++) {
                        final long unscaled = rnd.nextLong() % bound;
                        final BigDecimal key = switch (rnd.nextInt(3)) {
                            case 0 -> BigDecimal.valueOf(unscaled, scale);
                            case 1 -> BigDecimal.valueOf(unscaled, scale + 1);
                            default -> BigDecimal.valueOf(unscaled % (bound / (long) Math.pow(10, scale)));
                        };
                        boolean isDuplicate = false;
                        for (int j = 0, m = keys.size(); j < m; j++) {
                            isDuplicate |= keys.getQuick(j).compareTo(key) == 0;
                        }
                        if (!isDuplicate) {
                            keys.add(key);
                        }
                    }
                    sql.setLength(0);
                    sql.append("INSERT INTO t VALUES (NULL), (").append(BigDecimal.valueOf(rnd.nextLong() % bound, scale)).append("m)");
                    for (int i = 0, n = keys.size(); i < n; i++) {
                        final BigDecimal key = keys.getQuick(i);
                        if (key.stripTrailingZeros().scale() <= scale && key.precision() - key.scale() <= precision - scale) {
                            sql.append(", (").append(key.setScale(scale, RoundingMode.UNNECESSARY).toPlainString()).append("m)");
                        }
                    }
                    execute(sql);
                    final boolean hasNullKey = rnd.nextBoolean();
                    sql.setLength(0);
                    sql.append("SELECT d, CASE d");
                    for (int i = 0, n = keys.size(); i < n; i++) {
                        sql.append(" WHEN ").append(decimalKeyLiteral(keys.getQuick(i))).append(" THEN ").append(i);
                    }
                    if (hasNullKey) {
                        sql.append(" WHEN NULL THEN -1");
                    }
                    final String actual = sql.append(" ELSE -2 END r FROM t").toString();
                    sql.setLength(0);
                    sql.append("SELECT d, CASE");
                    for (int i = 0, n = keys.size(); i < n; i++) {
                        sql.append(" WHEN NOT (d != ").append(decimalKeyLiteral(keys.getQuick(i))).append(") THEN ").append(i);
                    }
                    if (hasNullKey) {
                        sql.append(" WHEN NOT (d != NULL) THEN -1");
                    }
                    assertSqlCursors(sql.append(" ELSE -2 END r FROM t"), actual);
                    execute("TRUNCATE TABLE t");
                }
                execute("DROP TABLE t");
            }
        });
    }

    @Test
    public void testDecimalKeyNoValueEquals() throws Exception {
        // A key that no value of the column's type equals matches nothing, as with '=': one with
        // more fractional digits than the column, one wider than the column's storage, one whose
        // rescaled digits overflow every decimal, and one that has the bits of the column's NULL.
        assertMemoryLeak(() -> {
            final String[][] typeSentinelWide = {
                    {"DECIMAL(2,1)", "-12.8m", "12.8m"},
                    {"DECIMAL(4,1)", "-3276.8m", "3276.8m"},
                    {"DECIMAL(9,0)", "-2147483648m", "2147483648m"},
                    {"DECIMAL(18,0)", "-9223372036854775808m", "9223372036854775808m"},
                    {"DECIMAL(38,0)", "-170141183460469231731687303715884105728m", "170141183460469231731687303715884105728m"}
            };
            for (String[] row : typeSentinelWide) {
                final String type = row[0];
                final String sentinel = row[1];
                final String wide = row[2];
                final String table = "(SELECT x, CASE x WHEN 1 THEN 1.0m WHEN 2 THEN -1.0m END::" + type + " d FROM long_sequence(3))";
                assertQuery("SELECT x, CASE d WHEN " + sentinel + " THEN 'sentinel' WHEN " + wide + " THEN 'wide'"
                        + " WHEN 1.01m THEN 'fraction' WHEN 1.00m THEN 'one' ELSE 'other' END k,"
                        + " d = " + sentinel + " eq_sentinel FROM " + table)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                x\tk\teq_sentinel
                                1\tone\tfalse
                                2\tother\tfalse
                                3\tother\tfalse
                                """);
                assertQuery("SELECT x, CASE d WHEN " + sentinel + " THEN 'sentinel' WHEN NULL THEN 'null' ELSE 'other' END k FROM " + table)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                x\tk
                                1\tother
                                2\tother
                                3\tnull
                                """);
            }
            final String wideKey = "1" + "0".repeat(70) + "m";
            final String rowKey = "1" + "0".repeat(65) + "m";
            assertQuery("SELECT x, CASE d WHEN " + wideKey + " THEN 'overflow' WHEN " + rowKey + " THEN '10^65' ELSE 'other' END k,"
                    + " d = " + wideKey + " eq_overflow"
                    + " FROM (SELECT x, CASE x WHEN 1 THEN " + rowKey + " END::DECIMAL(76,10) d FROM long_sequence(2))")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tk\teq_overflow
                            1\t10^65\tfalse
                            2\tother\tfalse
                            """);
            // a NULL operand has no type to read the keys at, and matches only the NULL key
            assertQuery("SELECT CASE NULL WHEN 1.5m THEN 'a' WHEN 100.25m THEN 'b' WHEN NULL THEN 'null' END k FROM long_sequence(1)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("k\nnull\n");
        });
    }

    @Test
    public void testDecimalKeyParallel() throws Exception {
        // Four workers share the tasks of the parallel filter and GROUP BY, page frames of 100 rows
        // apart. A DECIMAL128 or DECIMAL256 switch reads the operand into decimals of its own, so
        // each worker compiles its own copy of it.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(pool, (engine, compiler, context) -> {
                engine.execute("""
                        CREATE TABLE p AS (
                            SELECT (x * 1_000_000)::timestamp ts,
                                CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 5)::DECIMAL(18,1) END d64,
                                CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 5)::DECIMAL(38,3) END d128,
                                CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 5)::DECIMAL(76,4) END d256
                            FROM long_sequence(20_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
                final StringSink plan = new StringSink();
                for (boolean isParallel : new boolean[]{true, false}) {
                    context.setParallelFilterEnabled(isParallel);
                    context.setParallelGroupByEnabled(isParallel);
                    for (String column : new String[]{"d64", "d128", "d256"}) {
                        final String simple = "CASE #c WHEN 1 THEN 'one' WHEN 2.5m THEN 'never' WHEN 3.0m THEN 'three' WHEN NULL THEN 'null' ELSE 'other' END"
                                .replace("#c", column);
                        final String searched = """
                                CASE WHEN NOT (#c != 1) THEN 'one' WHEN NOT (#c != 2.5m) THEN 'never' WHEN NOT (#c != 3.0m) THEN 'three'
                                WHEN #c IS NULL THEN 'null' ELSE 'other' END""".replace("#c", column);
                        final String filter = "SELECT ts, " + column + " FROM p WHERE " + simple + " IN ('one', 'null')";
                        final String groupBy = "SELECT " + simple + " k, count() c FROM p";
                        TestUtils.printSql(compiler, context, "EXPLAIN " + filter, plan);
                        if (context.getQueryEngine() == QueryEngine.BATCH) {
                            // Batch parallelism uses QueryParallelFiberDispatcher (FIBER_HOST pool), not the legacy isParallelFilterEnabled flag.
                            TestUtils.assertContains(plan.toString(), "Table Scan");
                            TestUtils.assertContains(plan.toString(), "switch(");
                            if (pool.isFiberHost()) {
                                TestUtils.assertContains(plan.toString(), "Ordered Gather");
                                TestUtils.assertContains(plan.toString(), "|       4 |");
                            } else {
                                Assert.assertFalse(plan.toString(), Chars.contains(plan, "Ordered Gather"));
                            }
                        } else {
                            Assert.assertEquals(plan.toString(), isParallel, Chars.contains(plan, "Async Filter workers: 4"));
                        }
                        TestUtils.printSql(compiler, context, "EXPLAIN " + groupBy, plan);
                        if (context.getQueryEngine() == QueryEngine.BATCH) {
                            TestUtils.assertContains(plan.toString(), "Group By");
                            TestUtils.assertContains(plan.toString(), "switch(");
                            if (pool.isFiberHost()) {
                                TestUtils.assertContains(plan.toString(), "Partial Group By");
                                TestUtils.assertContains(plan.toString(), "|       4 |");
                            } else {
                                Assert.assertFalse(plan.toString(), Chars.contains(plan, "Partial Group By"));
                            }
                        } else {
                            Assert.assertEquals(plan.toString(), isParallel, Chars.contains(plan, "Async Group By workers: 4"));
                        }
                        TestUtils.assertSqlCursors(
                                compiler,
                                context,
                                "SELECT ts, " + column + " FROM p WHERE " + searched + " IN ('one', 'null')",
                                filter,
                                LOG
                        );
                        TestUtils.assertSqlCursors(
                                compiler,
                                context,
                                "SELECT k, c FROM (SELECT " + searched + " k, count() c FROM p) ORDER BY k",
                                "SELECT k, c FROM (" + groupBy + ") ORDER BY k",
                                LOG
                        );
                    }
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testDecimalKeyPlan() throws Exception {
        // A DECIMAL switch lists its keys read at the column's scale, without the key that no value
        // equals and its branch.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d64 DECIMAL(18,1), d128 DECIMAL(38,3), d256 DECIMAL(76,4))");
            final String withNull = " WHEN 1.5m THEN 'a' WHEN 2 THEN 'b' WHEN 1.00001m THEN 'c' WHEN NULL THEN 'n' ELSE 'e' END";
            final String withoutNull = " WHEN 1.5m THEN 'a' WHEN 2 THEN 'b' WHEN 1.00001m THEN 'c' ELSE 'e' END";
            final String[][] columnWhensAndFunction = {
                    {"d64", withNull, "case(['a','b','n','e',switch(d64,1.5,'a',2.0,'b',null,'n','e')])",
                            "switch(d64, DECIMAL(2,1) constant, 'a', 2, 'b', DECIMAL(6,5) constant, 'c', null, 'n', 'e')"},
                    {"d128", withNull, "case(['a','b','n','e',switch(d128,1.500,'a',2.000,'b',null,'n','e')])",
                            "switch(d128, DECIMAL(2,1) constant, 'a', 2, 'b', DECIMAL(6,5) constant, 'c', null, 'n', 'e')"},
                    {"d256", withNull, "case(['a','b','n','e',switch(d256,1.5000,'a',2.0000,'b',null,'n','e')])",
                            "switch(d256, DECIMAL(2,1) constant, 'a', 2, 'b', DECIMAL(6,5) constant, 'c', null, 'n', 'e')"},
                    {"d128", withoutNull, "case(['a','b','e',switch(d128,1.500,'a',2.000,'b','e')])",
                            "switch(d128, DECIMAL(2,1) constant, 'a', 2, 'b', DECIMAL(6,5) constant, 'c', 'e')"},
                    {"d256", withoutNull, "case(['a','b','e',switch(d256,1.5000,'a',2.0000,'b','e')])",
                            "switch(d256, DECIMAL(2,1) constant, 'a', 2, 'b', DECIMAL(6,5) constant, 'c', 'e')"}
            };
            for (String[] row : columnWhensAndFunction) {
                assertQuery("SELECT CASE " + row[0] + row[1] + " FROM t")
                        .noLeakCheck()
                        .withBatchPlan("""
                                ---------------------------------------
                                | Id | Operation    | Table | Workers |
                                ---------------------------------------
                                |  0 | Projection   |       |       1 |
                                |  1 | └─Table Scan | t     |       1 |
                                ---------------------------------------
                                
                                  0 - columns: [#b]
                                """.replace("#b", row[3]))
                        .assertsPlan("""
                                VirtualRecord
                                  functions: [#f]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                                """.replace("#f", row[2]));
            }
        });
    }

    @Test
    public void testDecimalKeyTypeMismatch() throws Exception {
        // '=' compares a DECIMAL only with a DECIMAL, an integer or NULL
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (d DECIMAL(10,2), d256 DECIMAL(76,4))");
            final String[][] keyAndType = {
                    {"'a'", "CHAR"},
                    {"1.5", "DOUBLE"},
                    {"1.5f", "FLOAT"},
                    {"'1.5'::string", "STRING"},
                    {"'1.5'::varchar", "VARCHAR"},
                    {"true", "BOOLEAN"},
                    {"'1970-01-01'::timestamp", "TIMESTAMP"},
                    {"'1970-01-01'::date", "DATE"}
            };
            for (String[] row : keyAndType) {
                for (String column : new String[]{"d", "d256"}) {
                    final String sql = "SELECT CASE " + column + " WHEN 1 THEN 1 WHEN " + row[0] + " THEN 2 ELSE 3 END FROM test";
                    // a cast reports the position of its '::'
                    final int castPosition = row[0].indexOf("::");
                    assertQuery(sql).noLeakCheck().fails(
                            sql.indexOf(row[0]) + Math.max(castPosition, 0),
                            "type mismatch [expected=" + (column.equals("d") ? "DECIMAL(10,2)" : "DECIMAL(76,4)") + ", actual=" + row[1] + "]"
                    );
                }
            }
        });
    }

    @Test
    public void testDouble() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when  322.0d then a
                        when -431.0d then c
                        when -616.0d then 350
                        when null then 1
                        when 0.0 then 4
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select round(rnd_double() * 2000 - 1000) x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(15)" +
                        "union all " +
                        "select " +
                        "case x when 1 then null::double " +
                        "       when 2 then 'Infinity'::double " +
                        "       when 3 then '-Infinity'::double " +
                        "       when 4 then  0.0::double " +
                        "       when 5 then -0.0::double end x, " +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(5) )")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        322.0\t1548800833\t-727724771\t73575701\t1548800833
                        -431.0\t592859671\t1868723706\t-847531048\t-847531048
                        302.0\t-1436881714\t-1575378703\t806715481\tnull
                        -616.0\t1573662097\t-409854405\t339631474\t350
                        251.0\t-1532328444\t-1458132197\t1125579207\tnull
                        -156.0\t426455968\t-85170055\t-1792928964\tnull
                        -522.0\t-1101822104\t-1153445279\t1404198\tnull
                        419.0\t1631244228\t-1975183723\t-1252906348\tnull
                        760.0\t-2119387831\t-212807500\t1699553881\tnull
                        381.0\t-113506296\t-422941535\t-938514914\tnull
                        243.0\t-303295973\t-342047842\t-2132716300\tnull
                        -618.0\t-27395319\t264240638\t2085282008\tnull
                        808.0\t1890602616\t-1272693194\t68265578\tnull
                        340.0\t44173540\t458818940\t410717394\tnull
                        -154.0\t-1418341054\t-1162267908\t2031014705\tnull
                        null\t-530317703\t-1575135393\t-296610933\t1
                        null\t936627841\t326010667\t-667031149\t1
                        null\t-1870444467\t-2034804966\t171200398\t1
                        0.0\t1637847416\t-419093579\t-1819240775\t4
                        -0.0\t-1533414895\t-1787109293\t-66297136\t4
                        """);
    }

    @Test
    public void testDoubleDuplicateBranch() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when -920.0d then a
                        when 701.0d then c
                        when -714.0d then 350
                        when 701.0d then c
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select round(rnd_double() * 2000 - 1000) x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .fails(145, "duplicate branch");
    }

    @Test
    public void testDoubleDuplicateBranchUnderEquals() throws Exception {
        // a key that '=' finds equal to an earlier one could never match: -0.0 equals 0.0,
        // Infinity reads as NULL, and keys within 1e-10 of each other are equal
        assertQuery("SELECT CASE x::DOUBLE WHEN 0.0 THEN 1 WHEN -0.0 THEN 2 END FROM long_sequence(1)")
                .fails(43, "duplicate branch");
        assertQuery("SELECT CASE x::DOUBLE WHEN null THEN 1 WHEN 'Infinity' THEN 2 END FROM long_sequence(1)")
                .fails(44, "duplicate branch");
        assertQuery("SELECT CASE x::DOUBLE WHEN 0.3 THEN 1 WHEN 0.30000000000000004 THEN 2 END FROM long_sequence(1)")
                .fails(43, "duplicate branch");
        // more keys than switch() compares one by one, so it finds the earlier key by hash
        assertQuery("SELECT CASE x::DOUBLE WHEN 1 THEN 1 WHEN 2 THEN 2 WHEN 3 THEN 3 WHEN 4 THEN 4 WHEN 5 THEN 5 WHEN 2.00000000005 THEN 6 END FROM long_sequence(1)")
                .fails(97, "duplicate branch");
        assertQuery("SELECT CASE x::DOUBLE WHEN 1 THEN 1 WHEN 2 THEN 2 WHEN 3 THEN 3 WHEN 4 THEN 4 WHEN 1_073_741_824 THEN 5 WHEN 1073741824.0 THEN 6 END FROM long_sequence(1)")
                .fails(109, "duplicate branch");
    }

    @Test
    public void testDoubleKeysMatchAsSearchedForm() throws Exception {
        // The reference spells each key as 'v - k = 0': the tolerance of '=' in a searched CASE,
        // which the parser does not turn into switch(). Keys come close to each other, reach 2^30
        // and beyond, and outnumber the keys switch() compares one by one.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DOUBLE, f FLOAT)");
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final DoubleList keys = new DoubleList();
            final StringBuilder sql = new StringBuilder();
            for (int iteration = 0; iteration < 10; iteration++) {
                keys.clear();
                for (int i = 0, n = 1 + rnd.nextInt(40); i < n; i++) {
                    final double key = switch (rnd.nextInt(4)) {
                        case 0 -> rnd.nextInt(20) - 10;
                        case 1 -> (rnd.nextInt(20) - 10) / 4.0 + rnd.nextInt(3) * 0.75e-10;
                        case 2 -> (1L << 30) + rnd.nextInt(8) * 0.25;
                        default -> rnd.nextInt(1_000_000) / 1000.0;
                    };
                    boolean isDuplicate = false;
                    for (int j = 0, m = keys.size(); j < m; j++) {
                        isDuplicate |= Numbers.equals(keys.getQuick(j), key);
                    }
                    if (!isDuplicate) {
                        keys.add(key);
                    }
                }
                sql.setLength(0);
                sql.append("INSERT INTO t VALUES (NULL, NULL)");
                for (int i = 0, n = keys.size(); i < n; i++) {
                    for (double offset : new double[]{0, 0.5, -0.5, 1.5, -1.5}) {
                        final double value = keys.getQuick(i) + offset * Numbers.DOUBLE_TOLERANCE;
                        sql.append(", (").append(value).append(", ").append(value).append(')');
                    }
                }
                execute(sql);
                final boolean hasNullKey = rnd.nextBoolean();
                for (String column : new String[]{"d", "f"}) {
                    sql.setLength(0);
                    sql.append("SELECT d, f, CASE ").append(column);
                    for (int i = 0, n = keys.size(); i < n; i++) {
                        sql.append(" WHEN ").append(keys.getQuick(i)).append(" THEN ").append(i);
                    }
                    if (hasNullKey) {
                        sql.append(" WHEN null THEN -1");
                    }
                    final String actual = sql.append(" ELSE -2 END r FROM t").toString();
                    sql.setLength(0);
                    sql.append("SELECT d, f, CASE");
                    for (int i = 0, n = keys.size(); i < n; i++) {
                        sql.append(" WHEN ").append(column).append(" - ").append(keys.getQuick(i)).append(" = 0 THEN ").append(i);
                    }
                    if (hasNullKey) {
                        sql.append(" WHEN ").append(column).append(" = null THEN -1");
                    }
                    assertSqlCursors(sql.append(" ELSE -2 END r FROM t"), actual);
                }
                execute("TRUNCATE TABLE t");
            }
        });
    }

    @Test
    public void testDoubleManyKeys() throws Exception {
        // more keys than switch() compares one by one; from 2^30 up it matches the bits
        assertQuery("""
                SELECT x, CASE d
                    WHEN 0 THEN 'zero' WHEN 1 THEN 'one' WHEN 2 THEN 'two' WHEN 3 THEN 'three'
                    WHEN 1_073_741_824 THEN '2^30' WHEN 1073741824.5 THEN '2^30 + 0.5' WHEN null THEN 'null'
                    ELSE 'other'
                END k
                FROM t
                """)
                .ddl("""
                        CREATE TABLE t AS (
                            SELECT x, CASE x
                                WHEN 1 THEN 0.0 WHEN 2 THEN -0.0 WHEN 3 THEN 3.0 WHEN 4 THEN 3.00000000005
                                WHEN 5 THEN 1073741824.0 WHEN 6 THEN 1073741824.5 WHEN 7 THEN 7.5
                            END d
                            FROM long_sequence(8)
                        )
                        """)
                .expectSize()
                .returns("""
                        x\tk
                        1\tzero
                        2\tzero
                        3\tthree
                        4\tthree
                        5\t2^30
                        6\t2^30 + 0.5
                        7\tother
                        8\tnull
                        """);
    }

    @Test
    public void testDoubleMatchesAsEquals() throws Exception {
        // A DOUBLE key matches as '=' does, in both forms of CASE: -0.0 equals 0, as in
        // PostgreSQL, values within 1e-10 of each other are equal, and NULL equals NULL.
        assertQuery("""
                SELECT
                    d,
                    d = 0 eq_zero,
                    d = 0.3 eq_point_three,
                    CASE d WHEN 0 THEN 'zero' WHEN 0.3 THEN 'point three' WHEN null THEN 'null' ELSE 'other' END simple,
                    CASE WHEN d = 0 THEN 'zero' WHEN d = 0.3 THEN 'point three' WHEN d = null THEN 'null' ELSE 'other' END searched
                FROM t
                """)
                .ddl("CREATE TABLE t AS (SELECT CASE x WHEN 1 THEN 0.0 WHEN 2 THEN -0.0 WHEN 3 THEN 0.1 + 0.2 WHEN 4 THEN 0.3 + 1e-9 END d FROM long_sequence(5))")
                .expectSize()
                .returns("""
                        d\teq_zero\teq_point_three\tsimple\tsearched
                        0.0\ttrue\tfalse\tzero\tzero
                        -0.0\ttrue\tfalse\tzero\tzero
                        0.30000000000000004\tfalse\ttrue\tpoint three\tpoint three
                        0.300000001\tfalse\tfalse\tother\tother
                        null\tfalse\tfalse\tnull\tnull
                        """);
    }

    @Test
    public void testDoubleOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when  322.0d then a
                        when -431.0 then c
                        when -616.0 then 350
                        when null then 1
                        when 0.0 then 4
                        else b
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select round(rnd_double() * 2000 - 1000) x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(15)" +
                        "union all " +
                        "select " +
                        "case x when 1 then null::double " +
                        "       when 2 then 'Infinity'::double " +
                        "       when 3 then '-Infinity'::double " +
                        "       when 4 then  0.0::double " +
                        "       when 5 then -0.0::double end x, " +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(5) )")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        322.0\t1548800833\t-727724771\t73575701\t1548800833
                        -431.0\t592859671\t1868723706\t-847531048\t-847531048
                        302.0\t-1436881714\t-1575378703\t806715481\t-1575378703
                        -616.0\t1573662097\t-409854405\t339631474\t350
                        251.0\t-1532328444\t-1458132197\t1125579207\t-1458132197
                        -156.0\t426455968\t-85170055\t-1792928964\t-85170055
                        -522.0\t-1101822104\t-1153445279\t1404198\t-1153445279
                        419.0\t1631244228\t-1975183723\t-1252906348\t-1975183723
                        760.0\t-2119387831\t-212807500\t1699553881\t-212807500
                        381.0\t-113506296\t-422941535\t-938514914\t-422941535
                        243.0\t-303295973\t-342047842\t-2132716300\t-342047842
                        -618.0\t-27395319\t264240638\t2085282008\t264240638
                        808.0\t1890602616\t-1272693194\t68265578\t-1272693194
                        340.0\t44173540\t458818940\t410717394\t458818940
                        -154.0\t-1418341054\t-1162267908\t2031014705\t-1162267908
                        null\t-530317703\t-1575135393\t-296610933\t1
                        null\t936627841\t326010667\t-667031149\t1
                        null\t-1870444467\t-2034804966\t171200398\t1
                        0.0\t1637847416\t-419093579\t-1819240775\t4
                        -0.0\t-1533414895\t-1787109293\t-66297136\t4
                        """);
    }

    @Test
    public void testDoubleTieTakesFirstBranch() throws Exception {
        // 0.75e-10 equals both 0 and 1.5e-10 under '=', which do not equal each other. The first
        // WHEN wins, as in the searched form, with few keys and with many.
        assertQuery("""
                SELECT
                    CASE d WHEN 0 THEN 'a' WHEN 1.5e-10 THEN 'b' END ab,
                    CASE d WHEN 1.5e-10 THEN 'b' WHEN 0 THEN 'a' END ba,
                    CASE d WHEN 0 THEN 'a' WHEN 1.5e-10 THEN 'b' WHEN 1 THEN 'c' WHEN 2 THEN 'c' WHEN 3 THEN 'c' END ab_many,
                    CASE d WHEN 1 THEN 'c' WHEN 2 THEN 'c' WHEN 3 THEN 'c' WHEN 1.5e-10 THEN 'b' WHEN 0 THEN 'a' END ba_many
                FROM t
                """)
                .ddl("CREATE TABLE t AS (SELECT 0.75e-10 d FROM long_sequence(1))")
                .expectSize()
                .returns("""
                        ab\tba\tab_many\tba_many
                        a\tb\ta\tb
                        """);
    }

    @Test
    public void testDuplicateBranchStringToLongCast() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when -920 then a
                        when 701 then c
                        when -714 then 350
                        when '701' then c
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_long() % 1000 x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .fails(136, "duplicate branch");
    }

    @Test
    public void testDuplicateNullKeyCharSequenceOperand() throws Exception {
        // A second WHEN NULL could never match, just as a repeated non-NULL key could not. The THEN
        // values own native memory, so the leak check catches a value the error path drops.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tanc (s STRING, v VARCHAR, sym SYMBOL, j VARCHAR)");
            execute("""
                    INSERT INTO tanc VALUES (NULL, NULL, NULL, '{"a":"A","b":"B"}')
                    """);
            // s::symbol has no static symbol table, so it takes the CharSequence-keyed path
            for (String operand : new String[]{"s", "v", "sym", "s::symbol"}) {
                final String sql = "SELECT CASE " + operand
                        + " WHEN NULL THEN json_extract(j, '$.a')"
                        + " WHEN NULL THEN json_extract(j, '$.b') END FROM tanc";
                assertQuery(sql).noLeakCheck().fails(sql.lastIndexOf("NULL"), "duplicate branch");
            }
            // the parser turns this searched CASE into the same switch()
            final String searched = "SELECT CASE"
                    + " WHEN s IS NULL THEN json_extract(j, '$.a')"
                    + " WHEN s IS NULL THEN json_extract(j, '$.b') END FROM tanc";
            assertQuery(searched).noLeakCheck().fails(searched.lastIndexOf("NULL"), "duplicate branch");
        });
    }

    @Test
    public void testEqualityKeyConstantOperand() throws Exception {
        // The keys are constants, so a CASE over a constant operand folds to the branch it picks,
        // and a filter that it makes false to an empty table, as a CASE over an INT does
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (1), (2)");
            final String[][] operandAndKey = {
                    {"1.5m", "1.50m"},
                    {"1.5::DECIMAL(38,3)", "1.5m"},
                    {"'11111111-1111-1111-1111-111111111111'::uuid", "'11111111-1111-1111-1111-111111111111'"},
                    {"0x01", "'0x01'"},
                    {"to_long128(1, 2)", "to_long128(1, 2)"},
                    {"#sp", "'sp'"},
                    {"interval(1::timestamp, 2::timestamp)", "interval(1::timestamp, 2::timestamp)"},
                    {"ARRAY[1.0]", "ARRAY[1.0]"},
                    {"ARRAY[]", "'{}'::double[]"}
            };
            for (String[] row : operandAndKey) {
                assertQuery("SELECT x, CASE " + row[0] + " WHEN NULL THEN 'null' WHEN " + row[1] + " THEN 'match' ELSE 'other' END k FROM t")
                        .noLeakCheck()
                        .expectSize()
                        .withBatchPlan("""
                                ---------------------------------------
                                | Id | Operation    | Table | Workers |
                                ---------------------------------------
                                |  0 | Projection   |       |       1 |
                                |  1 | └─Table Scan | t     |       1 |
                                ---------------------------------------
                                
                                  0 - columns: [x, 'match' AS k]
                                """)
                        .withPlan("""
                                VirtualRecord
                                  functions: [x,'match']
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                                """)
                        .returns("""
                                x\tk
                                1\tmatch
                                2\tmatch
                                """);
                assertQuery("SELECT x FROM t WHERE CASE " + row[0] + " WHEN " + row[1] + " THEN false ELSE true END")
                        .noLeakCheck()
                        .withBatchPlan("""
                                -------------------------------------
                                | Id | Operation  | Table | Workers |
                                -------------------------------------
                                |  0 | Empty Scan | t     |       1 |
                                -------------------------------------
                                """)
                        .withPlan("Empty table\n")
                        .returns("x\n");
            }
        });
    }

    @Test
    public void testEqualityKeyDuplicateBranch() throws Exception {
        // a key that '=' finds equal to an earlier key could never match
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (u UUID, l LONG256, g GEOHASH(3c), a DOUBLE[], a2 DOUBLE[][], b BINARY)");
            // the operand, two keys, and where in the second key the error points: a cast at its
            // '::', an array at its '['
            final String[][] operandKeysAndOffset = {
                    {"u", "'11111111-1111-1111-1111-111111111111'", "'11111111-1111-1111-1111-111111111111'::varchar", "38"},
                    {"l", "0x01", "'0x01'", "0"},
                    {"g", "#spx", "'spxz'", "0"},
                    {"a", "ARRAY[1.0]", "ARRAY[1.00000000001]", "5"},
                    {"a", "ARRAY[]", "'{}'::double[]", "4"},
                    {"b", "NULL", "NULL", "0"},
                    {"b", "from_base64('AQI=')", "from_base64('AQI=')", "0"},
                    {"to_long128(1, 0)", "to_long128(1, 0)", "to_long128(1, 0)", "0"},
                    {"interval(1::timestamp, 2::timestamp)", "interval(1::timestamp, 2::timestamp)", "interval(1::timestamp, 2::timestamp)", "0"}
            };
            for (String[] row : operandKeysAndOffset) {
                final String sql = "SELECT CASE " + row[0] + " WHEN " + row[1] + " THEN 1 WHEN " + row[2] + " THEN 2 END FROM t";
                assertQuery(sql).noLeakCheck().fails(sql.lastIndexOf(" WHEN ") + 6 + Integer.parseInt(row[3]), "duplicate branch");
            }
            // the switch reports the first key equal to an earlier one, as the binder does
            final String[][] caseAndFirstDuplicate = {
                    {"CASE a WHEN ARRAY[1.0] THEN 1 WHEN '{1.0}'::double[] THEN 2 WHEN ARRAY[1.0] THEN 3 END", "::double[]"},
                    {"CASE a2 WHEN ARRAY[[1.0]] THEN 1 WHEN ARRAY['{1.0}'::double[]] THEN 2 WHEN ARRAY[[1.0]] THEN 3 END", "['{1.0}'"},
                    {
                            "CASE b WHEN NULL THEN 1 WHEN from_base64('AQI=') THEN 2 WHEN from_base64('AQI=') THEN 3 WHEN NULL THEN 4 END",
                            "from_base64('AQI=') THEN 3"
                    }
            };
            for (String[] row : caseAndFirstDuplicate) {
                final String sql = "SELECT " + row[0] + " FROM t";
                assertQuery(sql).noLeakCheck().fails(sql.indexOf(row[1]), "duplicate branch");
            }
            // an array of sub-arrays of different lengths fails where it is built, before the switch
            final String ragged = "SELECT CASE a2 WHEN ARRAY[[1.0], [2.0, 3.0]] THEN 1 WHEN ARRAY[[1.0], [2.0]] THEN 2 END FROM t";
            assertQuery(ragged).noLeakCheck().fails(ragged.indexOf("[2.0, 3.0]"), "array shapes don't match");
        });
    }

    @Test
    public void testEqualityKeyErrorsInFoldedFilter() throws Exception {
        // A filter that folds to false never builds its switch, so the binder reads the keys as the
        // switch does: it reports the errors that building the switch reports, and only those. The
        // function parser builds the switch without the binder, and shows what building it reports.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (u UUID, l LONG256, g GEOHASH(3c), d DECIMAL(10,2), ts TIMESTAMP, l128 LONG128, a DOUBLE[], a2 DOUBLE[][], a3 DOUBLE[][][], b BINARY)");
            // the operand, the keys before the last separated by ' | ', the last key, where in it the
            // error points: a cast at its '::', an operator at itself, an array at its '[', and the error
            final String[][] operandKeysAndError = {
                    {"u", "'11111111-1111-1111-1111-111111111111'", "'11111111-1111-1111-1111-111111111111'::varchar", "38", "duplicate branch"},
                    {"u", "'11111111-1111-1111-1111-111111111111'", "1", "0", "type mismatch [expected=UUID, actual=INT]"},
                    {"l", "0x01", "'0x01'", "0", "duplicate branch"},
                    {"g", "#spx", "'spxz'", "0", "duplicate branch"},
                    {"g", "#spx", "'sp'", "0", "string is too short to cast to chosen GEOHASH precision [len=2, precision=15]"},
                    {"d", "1.5m", "1.50m", "0", "duplicate branch"},
                    {"d", "NULL", "NULL::decimal(10,2)", "4", "duplicate branch"},
                    {"interval(ts, ts)", "interval(1::timestamp, 2::timestamp)", "interval(1::timestamp, 2::timestamp)", "0", "duplicate branch"},
                    {"l128", "to_long128(1, 0)", "to_long128(1, 0)", "0", "duplicate branch"},
                    {"l128", "NULL", "to_long128(NULL, NULL)", "0", "duplicate branch"},
                    {"a", "ARRAY[-1.5, 2]", "ARRAY[-1.5, 2.0]", "5", "duplicate branch"},
                    {"a", "ARRAY[true, false]", "ARRAY[1.0, 0.0]", "5", "duplicate branch"},
                    {"a", "ARRAY['1.5', '2'::char, '3'::varchar]", "ARRAY[1.5, 2.0, 3.0]", "5", "duplicate branch"},
                    {"a", "ARRAY[1::byte, 2::short, 3, 4::long, 5.0::float, 6::date, 7::timestamp]", "ARRAY[1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0]", "5", "duplicate branch"},
                    {
                            "a",
                            "ARRAY[NULL, NULL::int, NULL::long, NULL::float, NULL::date, NULL::timestamp]",
                            "ARRAY[NULL::double, NULL::double, NULL::double, NULL::double, NULL::double, NULL::double]",
                            "5",
                            "duplicate branch"
                    },
                    // = finds DOUBLE NULL, which is NaN, equal to infinity, and values within 1e-10 equal
                    {"a", "ARRAY['Infinity'::double, '-Infinity'::double]", "ARRAY[NULL::double, NULL::double]", "5", "duplicate branch"},
                    {"a", "ARRAY[0.1 + 0.2]", "ARRAY[0.3]", "5", "duplicate branch"},
                    {"a", "ARRAY[]", "ARRAY[]", "5", "duplicate branch"},
                    {"a", "NULL", "NULL", "0", "duplicate branch"},
                    // the switch leaves out a key of other dimensions, unless a bind variable sets the operand's
                    {"a", "ARRAY[[1.0]] | ARRAY[1.0]", "ARRAY[1.0]", "5", "duplicate branch"},
                    {"a + $1", "ARRAY[[1.0]]", "ARRAY[[1.0]]", "5", "duplicate branch"},
                    {"a2", "ARRAY[[1.0], [2.0]]", "ARRAY[ARRAY[1.0], ARRAY[2.0]]", "5", "duplicate branch"},
                    // a BINARY that is not NULL equals no NULL key
                    {"b", "NULL | from_base64('AQI=')", "NULL", "0", "duplicate branch"},
                    // array and BINARY keys that are casts or expressions
                    {"a", "'{1.0, 2.0}'::double[]", "ARRAY[1.0, 2.0]", "5", "duplicate branch"},
                    {"a", "ARRAY[1.0, 2.0]", "'{1.0, 2.0}'::double[]", "12", "duplicate branch"},
                    {"a", "'{3.0}'::double[] | ARRAY[1.0]", "ARRAY[1.0]", "5", "duplicate branch"},
                    {"a", "ARRAY[1.0] * 2", "ARRAY[2.0]", "5", "duplicate branch"},
                    {"a", "ARRAY[]", "'{}'::double[]", "4", "duplicate branch"},
                    {"a", "'{NaN}'::double[]", "ARRAY[NULL::double]", "5", "duplicate branch"},
                    {"a2", "'{{1.0}, {2.0}}'::double[][]", "ARRAY[[1.0], [2.0]]", "5", "duplicate branch"},
                    {"a2", "ARRAY[[1.0, 2.0]]", "transpose(ARRAY[[1.0], [2.0]])", "0", "duplicate branch"},
                    {"b", "from_base64('AQI=')", "from_base64('AQI=')", "0", "duplicate branch"},
                    {"b", "from_base64('AQID') | from_base64('AQI=')", "from_base64('AQI=')", "0", "duplicate branch"},
                    {"b", "from_base64('')", "from_base64('')", "0", "duplicate branch"},
                    // = finds a NULL array equal to every other NULL one
                    {"a", "'{abc}'::double[]", "'{abc}'::double[]", "7", "duplicate branch"},
                    {"a", "NULL::double[]", "'{abc}'::double[]", "7", "duplicate branch"},
                    {"a", "'{abc}'::double[] | ARRAY[1.0]", "NULL", "0", "duplicate branch"},
                    {"a", "'{abc}'::double[] | ARRAY[1.0]", "ARRAY[1.0]", "5", "duplicate branch"},
                    // an array of sub-arrays of different shapes fails at the first sub-array whose shape is not the first one's
                    {"a2", "ARRAY[[1.0]]", "ARRAY[[1.0, 2.0], [3.0]]", "18", "array shapes don't match"},
                    {"a2", "ARRAY[[1.0]]", "ARRAY[[1, 2.0], [true]]", "16", "array shapes don't match"},
                    {"a2", "ARRAY[[1.0]]", "ARRAY['{1.0, 2.0}'::double[], '{3.0}'::double[]]", "37", "array shapes don't match"},
                    {"a3", "ARRAY[[[1.0]]]", "ARRAY[[[1.0], [2.0]], [[3.0]]]", "22", "array shapes don't match"},
                    {"a3", "ARRAY[[[1.0]]]", "ARRAY[[[1.0]], [[2.0, 3.0]]]", "15", "array shapes don't match"},
                    {"a3", "ARRAY[[[1.0]]]", "ARRAY[[[1.0], [2.0, 3.0]]]", "14", "array shapes don't match"},
                    {"a2", "ARRAY[[1.0]]", "ARRAY[[1.0], []]", "13", "array shapes don't match"},
                    {"a2", "ARRAY[[1.0]]", "ARRAY[[], [1.0]]", "10", "array shapes don't match"},
                    // an array with a NULL sub-array is NULL
                    {"a2", "NULL", "ARRAY[[1.0], NULL::double[]]", "5", "duplicate branch"}
            };
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("u", ColumnType.UUID));
            metadata.add(new TableColumnMetadata("l", ColumnType.LONG256));
            metadata.add(new TableColumnMetadata("g", ColumnType.getGeoHashTypeWithBits(15)));
            metadata.add(new TableColumnMetadata("d", ColumnType.getDecimalType(10, 2)));
            metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            metadata.add(new TableColumnMetadata("l128", ColumnType.LONG128));
            metadata.add(new TableColumnMetadata("a", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1)));
            metadata.add(new TableColumnMetadata("a2", ColumnType.encodeArrayType(ColumnType.DOUBLE, 2)));
            metadata.add(new TableColumnMetadata("a3", ColumnType.encodeArrayType(ColumnType.DOUBLE, 3)));
            metadata.add(new TableColumnMetadata("b", ColumnType.BINARY));
            // keys that = finds unequal, of which the binder reports none
            final String[][] operandAndKeys = {
                    {"l128", "to_long128(1, 0)", "to_long128(0, 1)"},
                    {"a", "ARRAY[0.3]", "ARRAY[0.3000001]"},
                    {"a", "ARRAY[1.0]", "ARRAY[1.0, 1.0]"},
                    {"a", "NULL", "ARRAY[]"},
                    {"a", "ARRAY[[1.0]]", "ARRAY[[1.0]]"},
                    {"a + $1", "ARRAY[1.0]", "ARRAY[[1.0]]"},
                    {"a2", "ARRAY[[1.0, 2.0]]", "ARRAY[[1.0], [2.0]]"},
                    {"a", "'{0.3}'::double[]", "'{0.3000001}'::double[]"},
                    {"a", "'{1.0}'::double[]", "ARRAY[1.0, 1.0]"},
                    {"a", "ARRAY[1.0] * 2", "ARRAY[1.0]"},
                    {"a2", "'{{1.0, 2.0}}'::double[][]", "'{{1.0}, {2.0}}'::double[][]"},
                    {"b", "from_base64('AQI=')", "from_base64('AQID')"},
                    {"b", "from_base64('AQI=')", "from_base64('AQM=')"},
                    {"b", "NULL", "from_base64('AQI=')"},
                    {"b", "NULL", "from_base64('')"},
                    {"a", "'{abc}'::double[]", "ARRAY[1.0]"},
                    {"a", "'{abc}'::double[]", "ARRAY[]"}
            };
            // = of the legacy engine compares a transposed array element by element, which NULL equals nothing, but any
            // other array by its values, among which NULL equals NULL. The batch engine compares every array by its values.
            final String[][] transposedKeys = {
                    {"a2", "ARRAY[[NULL::double]]", "transpose(ARRAY[[NULL::double]])", "0"},
                    {"a2", "transpose(ARRAY[[NULL::double]])", "ARRAY[[NULL::double]]", "5"}
            };
            for (String[] row : transposedKeys) {
                final String sql = "SELECT ts FROM t WHERE CASE " + row[0] + " WHEN " + row[1] + " THEN true WHEN " + row[2] + " THEN false END AND 1 = 2";
                if (!isBatchEngine()) {
                    assertQuery(sql).noLeakCheck().returns("ts\n");
                } else {
                    assertQuery(sql).noLeakCheck().failsWith("duplicate branch");
                }
            }
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String[] row : operandKeysAndError) {
                    final String caseExpr = "CASE " + row[0] + " WHEN " + row[1].replace(" | ", " THEN true WHEN ")
                            + " THEN true WHEN " + row[2] + " THEN false END";
                    final String sql = "SELECT * FROM t WHERE " + caseExpr + " AND 1 = 2";
                    assertQuery(sql).noLeakCheck().fails(sql.lastIndexOf(" WHEN ") + 6 + Integer.parseInt(row[3]), row[4]);
                    assertSwitchFails(compiler, caseExpr, metadata, caseExpr.lastIndexOf(" WHEN ") + 6 + Integer.parseInt(row[3]), row[4]);
                }
                for (String[] row : operandAndKeys) {
                    final String caseExpr = "CASE " + row[0] + " WHEN " + row[1] + " THEN true WHEN " + row[2] + " THEN false END";
                    assertQuery("SELECT ts FROM t WHERE " + caseExpr + " AND 1 = 2").noLeakCheck().returns("ts\n");
                    parseFunction(compiler, caseExpr, metadata).close();
                }
                for (String[] row : transposedKeys) {
                    final String caseExpr = "CASE " + row[0] + " WHEN " + row[1] + " THEN true WHEN " + row[2] + " THEN false END";
                    if (!isBatchEngine()) {
                        parseFunction(compiler, caseExpr, metadata).close();
                    } else {
                        assertSwitchFails(compiler, caseExpr, metadata, caseExpr.lastIndexOf(" WHEN ") + 6 + Integer.parseInt(row[3]), "duplicate branch");
                    }
                }
            }
            // an element that does not convert fails the key as it fails the array
            final String inconvertible = "CASE a WHEN ARRAY[1.0] THEN true WHEN ARRAY['abc'] THEN false END";
            assertQuery("SELECT * FROM t WHERE " + inconvertible + " AND 1 = 2").noLeakCheck().failsWith("inconvertible value: `abc` [STRING -> DOUBLE]");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                parseFunction(compiler, inconvertible, metadata).close();
                Assert.fail();
            } catch (ImplicitCastException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: `abc` [STRING -> DOUBLE]");
            }
            // A NULL operand picks the branch of the first key that converts to NULL, and the switch
            // converts no key after it. The branches read x, so the binder does not fold the switch.
            final String nullOperand = "CASE NULL WHEN #spx THEN x WHEN '' THEN x + 1 WHEN 'sp' THEN x + 2 END";
            assertQuery("SELECT " + nullOperand + " k FROM long_sequence(1)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k
                            2
                            """);
            assertQuery("SELECT x FROM long_sequence(1) WHERE " + nullOperand + " = 2 AND 1 = 2")
                    .noLeakCheck()
                    .returns("x\n");
            final String failingCase = "CASE NULL WHEN #spx THEN x WHEN 'sp' THEN x + 2 END";
            final String failing = "SELECT x FROM long_sequence(1) WHERE " + failingCase + " = 2 AND 1 = 2";
            assertQuery(failing).noLeakCheck().fails(failing.indexOf("'sp'"), "string is too short to cast to chosen GEOHASH precision [len=2, precision=15]");
            final GenericRecordMetadata xMetadata = new GenericRecordMetadata();
            xMetadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                parseFunction(compiler, nullOperand, xMetadata).close();
                assertSwitchFails(compiler, failingCase, xMetadata, failingCase.indexOf("'sp'"), "string is too short to cast to chosen GEOHASH precision [len=2, precision=15]");
            }
            // the same keys in a filter that does not fold, and in the projection
            execute("CREATE TABLE t2 (a DOUBLE[], a2 DOUBLE[][], b BINARY)");
            execute("INSERT INTO t2 VALUES (ARRAY[2.0], ARRAY[[1.0, 2.0]], from_base64('AQI=')), (ARRAY[1.0], ARRAY[[1.0], [2.0]], from_base64('AQID'))");
            assertQuery("""
                    SELECT CASE a WHEN '{1.0}'::double[] THEN 1 WHEN ARRAY[1.0] * 2 THEN 2 END k,
                        CASE b WHEN from_base64('AQID') THEN 1 WHEN from_base64('AQI=') THEN 2 END kb,
                        CASE a2 WHEN transpose(ARRAY[[1.0], [2.0]]) THEN 1 WHEN ARRAY['{1.0}'::double[], '{2.0}'::double[]] THEN 2 END k2
                    FROM t2
                    WHERE CASE a WHEN '{1.0}'::double[] THEN false WHEN ARRAY[1.0] * 2 THEN true END
                    """)
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: switch(a, '{1.0}'::DOUBLE[], false, array(1.0) * 2, true)")
                    .withPlanContaining("switch(a,'{1.0}'::DOUBLE[],false,ARRAY[1.0]*2,true,false)")
                    .returns("""
                            k\tkb\tk2
                            2\t2\t1
                            """);
        });
    }

    @Test
    public void testEqualityKeyPlan() throws Exception {
        // the switch lists the keys it matches, converted to the operand's type, and the CASE the
        // branches it picks, without the keys that no value equals and their branches
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (u UUID, l LONG256, g GEOHASH(2c), a DOUBLE[])");
            final String[][] caseAndFunction = {
                    {
                            "CASE u WHEN '11111111-1111-1111-1111-111111111111' THEN 'a' WHEN 'x' THEN 'b' WHEN NULL THEN 'n' ELSE 'e' END",
                            "case(['a','n','e',switch(u,11111111-1111-1111-1111-111111111111,'a',null,'n','e')])",
                            "switch(u, '11111111-1111-1111-1111-111111111111', 'a', 'x', 'b', null, 'n', 'e')"
                    },
                    {
                            "CASE l WHEN '0x01' THEN 'a' ELSE 'e' END",
                            "case(['a','e',switch(l,0x01,'a','e')])",
                            "switch(l, '0x01', 'a', 'e')"
                    },
                    {
                            "CASE g WHEN 'sp' THEN 'a' WHEN #s THEN 'b' ELSE 'e' END",
                            // a geohash lists its bits: s is 11000, p is 10101
                            "case(['a','e',switch(g,\"1100010101\",'a','e')])",
                            "switch(g, 'sp', 'a', GEOHASH(1c) constant, 'b', 'e')"
                    },
                    {
                            "CASE a WHEN ARRAY[1.0] THEN 'a' WHEN ARRAY[[1.0]] THEN 'b' ELSE 'e' END",
                            "case(['a','e',switch(a,ARRAY[1.0],'a','e')])",
                            "switch(a, array(1.0), 'a', array(array(1.0)), 'b', 'e')"
                    }
            };
            for (String[] row : caseAndFunction) {
                assertQuery("SELECT " + row[0] + " FROM t")
                        .noLeakCheck()
                        .withBatchPlan("""
                                ---------------------------------------
                                | Id | Operation    | Table | Workers |
                                ---------------------------------------
                                |  0 | Projection   |       |       1 |
                                |  1 | └─Table Scan | t     |       1 |
                                ---------------------------------------
                                
                                  0 - columns: [#b]
                                """.replace("#b", row[2]))
                        .assertsPlan("""
                                VirtualRecord
                                  functions: [#f]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                                """.replace("#f", row[1]));
            }
        });
    }

    @Test
    public void testEqualityKeyRuntimeConstantOperand() throws Exception {
        // A CASE over a runtime constant operand is a runtime constant: a filter on it runs once per
        // execution, as with an INT operand, and each execution reads the bind variable it binds
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT)");
            execute("INSERT INTO t VALUES (1), (2)");
            final String sql = "SELECT x FROM t WHERE CASE $1::uuid WHEN '11111111-1111-1111-1111-111111111111' THEN true ELSE false END";
            final String plan = """
                    Filter filter: case([true,false,switch($0::string::uuid,11111111-1111-1111-1111-111111111111,true,false)])
                        PageFrame
                            Row forward scan
                            Frame forward scan on: t
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "11111111-1111-1111-1111-111111111111");
            assertQuery(sql)
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |* 0 | Filter       |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - filter: switch($1::UUID, '11111111-1111-1111-1111-111111111111', true, false)
                            """)
                    .withPlan(plan)
                    .returns("""
                            x
                            1
                            2
                            """);
            try (RecordCursorFactory factory = select(sql)) {
                final String[][] bindValueAndRows = {
                        {"22222222-2222-2222-2222-222222222222", "x\n"},
                        {"11111111-1111-1111-1111-111111111111", "x\n1\n2\n"},
                        {"not a uuid", "x\n"}
                };
                for (String[] row : bindValueAndRows) {
                    bindVariableService.setStr(0, row[0]);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursor(row[1], cursor, factory.getMetadata(), true);
                    }
                }
            }
            assertQuery("SELECT x FROM t WHERE CASE now()::long::DECIMAL(18,0) WHEN 1 THEN true ELSE false END")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |* 0 | Filter       |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - filter: switch(now()::LONG::DECIMAL(18,0), 1, true, false)
                            """)
                    .withPlan("""
                            Filter filter: case([true,false,switch(now()::long::DECIMAL(18,0),1,true,false)])
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """)
                    .returns("x\n");
        });
    }

    @Test
    public void testEqualityKeyThreadSafety() throws Exception {
        // A switch is thread safe when both its operand and the way it finds the key are. Up to
        // DECIMAL64 switch() reads the operand as a long, while a DECIMAL128 or DECIMAL256 switch
        // reads it into a decimal of its own, which workers sharing the CASE would race on, as
        // they would on the buffer that from_base64(s), array_cum_sum(a) or a + a fills.
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("d2", ColumnType.getDecimalType(2, 1)));
            metadata.add(new TableColumnMetadata("d18", ColumnType.getDecimalType(18, 1)));
            metadata.add(new TableColumnMetadata("d38", ColumnType.getDecimalType(38, 3)));
            metadata.add(new TableColumnMetadata("d76", ColumnType.getDecimalType(76, 4)));
            metadata.add(new TableColumnMetadata("s", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("a", ColumnType.encodeArrayType(ColumnType.DOUBLE, 1)));
            // the operand, a key, and whether the operand and the CASE are thread safe
            final Object[][] operandKeyAndThreadSafety = {
                    {"d2", "1", true, true},
                    {"d18", "1", true, true},
                    {"d38", "1", true, false},
                    {"d76", "1", true, false},
                    {"d2 + d2", "1", false, false},
                    {"from_base64(s)", "from_base64('AQ==')", false, false},
                    {"a", "ARRAY[1.0]", true, true},
                    {"array_cum_sum(a)", "ARRAY[1.0]", false, false},
                    {"a + a", "ARRAY[2.0]", false, false}
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (Object[] row : operandKeyAndThreadSafety) {
                    final String operandExpr = (String) row[0];
                    try (
                            Function operand = parseFunction(compiler, operandExpr, metadata);
                            Function caseFunction = parseFunction(compiler, "CASE " + operandExpr + " WHEN " + row[1] + " THEN 1 ELSE 0 END", metadata)
                    ) {
                        Assert.assertEquals(operandExpr, row[2], operand.isThreadSafe());
                        Assert.assertEquals(operandExpr, row[3], caseFunction.isThreadSafe());
                    }
                }
            }
        });
    }

    @Test
    public void testEqualityKeyThreadUnsafeOperandParallel() throws Exception {
        // Workers sharing a CASE over from_base64(s), array_cum_sum(a) or a + a would race on the
        // buffer the operand fills, so each compiles its own copy of the CASE. The CASE over the
        // column a is thread safe, and they share it.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(pool, (engine, compiler, context) -> {
                // x % 3 is 0 in 13,333 rows, 1 in 13,334 and 2 in 13,333
                engine.execute("""
                        CREATE TABLE p AS (
                            SELECT (x * 1_000_000)::timestamp ts, CASE x % 3 WHEN 0 THEN 'AA==' WHEN 1 THEN 'AQ==' END s,
                                ARRAY[(x % 3)::double, 1.0] a
                            FROM long_sequence(40_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
                // the operand, and its keys for x % 3 = 0 and x % 3 = 1
                final String[][] operandAndKeys = {
                        {"from_base64(s)", "from_base64('AA==')", "from_base64('AQ==')"},
                        {"a", "ARRAY[0.0, 1.0]", "ARRAY[1.0, 1.0]"},
                        {"array_cum_sum(a)", "ARRAY[0.0, 1.0]", "ARRAY[1.0, 2.0]"},
                        {"a + a", "ARRAY[0.0, 2.0]", "ARRAY[2.0, 2.0]"}
                };
                final StringSink result = new StringSink();
                for (String[] row : operandAndKeys) {
                    final String caseExpr = "CASE " + row[0] + " WHEN " + row[1] + " THEN 'zero' WHEN " + row[2] + " THEN 'one' ELSE 'other' END";
                    final String filter = "SELECT count() FROM p WHERE " + caseExpr + " = 'one'";
                    final String groupBy = "SELECT " + caseExpr + " k, count() c FROM p ORDER BY k";
                    TestUtils.printSql(compiler, context, "EXPLAIN " + filter, result);
                    if (context.getQueryEngine() == QueryEngine.BATCH) {
                        // Batch parallelism requires a FIBER_HOST pool; LEGACY pools run single-threaded without Partial Group By.
                        TestUtils.assertContains(result.toString(), "Table Scan");
                        TestUtils.assertContains(result.toString(), "switch(");
                        if (pool.isFiberHost()) {
                            TestUtils.assertContains(result.toString(), "Partial Group By");
                            TestUtils.assertContains(result.toString(), "|       4 |");
                        } else {
                            Assert.assertFalse(result.toString(), Chars.contains(result, "Partial Group By"));
                            Assert.assertFalse(result.toString(), Chars.contains(result, "Ordered Gather"));
                        }
                    } else {
                        Assert.assertTrue(result.toString(), Chars.contains(result, "Async Filter workers: 4"));
                    }
                    TestUtils.printSql(compiler, context, filter, result);
                    TestUtils.assertEquals(row[0], "count\n13334\n", result);
                    TestUtils.printSql(compiler, context, "EXPLAIN " + groupBy, result);
                    if (context.getQueryEngine() == QueryEngine.BATCH) {
                        TestUtils.assertContains(result.toString(), "Group By");
                        TestUtils.assertContains(result.toString(), "switch(");
                        if (pool.isFiberHost()) {
                            TestUtils.assertContains(result.toString(), "Partial Group By");
                            TestUtils.assertContains(result.toString(), "Ordered Gather");
                            TestUtils.assertContains(result.toString(), "|       4 |");
                        } else {
                            Assert.assertFalse(result.toString(), Chars.contains(result, "Partial Group By"));
                            Assert.assertFalse(result.toString(), Chars.contains(result, "Ordered Gather"));
                        }
                    } else {
                        Assert.assertTrue(result.toString(), Chars.contains(result, "Async Group By workers: 4"));
                    }
                    TestUtils.printSql(compiler, context, groupBy, result);
                    TestUtils.assertEquals(row[0], """
                            k\tc
                            one\t13334
                            other\t13333
                            zero\t13333
                            """, result);
                }
            }, configuration, LOG);
        });
    }

    @Test
    public void testEqualityKeyTypeMismatch() throws Exception {
        // '=' does not compare these keys with the operand as values of the operand's type
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (u UUID, l LONG256, g GEOHASH(3c), a DOUBLE[], m DOUBLE[][], b BINARY)");
            final String[][] operandKeyAndMessage = {
                    {"u", "1", "type mismatch [expected=UUID, actual=INT]"},
                    {"l", "1.5", "type mismatch [expected=LONG256, actual=DOUBLE]"},
                    {"g", "1", "type mismatch [expected=GEOHASH(3c), actual=INT]"},
                    {"a", "1.0", "type mismatch [expected=DOUBLE[], actual=DOUBLE]"},
                    // '=' types only the ARRAY[] literal, and finds no operator for an untyped ARRAY[[]]
                    {"a", "ARRAY[[]]", "type mismatch [expected=DOUBLE[], actual=unknown]"},
                    {"m", "ARRAY[[]]", "type mismatch [expected=DOUBLE[][], actual=unknown]"},
                    {"b", "'x'", "type mismatch [expected=BINARY, actual=CHAR]"},
                    {"to_long128(1, 0)", "1", "type mismatch [expected=LONG128, actual=INT]"},
                    {"interval(1::timestamp, 2::timestamp)", "1", "type mismatch [expected=INTERVAL, actual=INT]"}
            };
            for (String[] row : operandKeyAndMessage) {
                final String sql = "SELECT CASE " + row[0] + " WHEN " + row[1] + " THEN 1 END FROM t";
                // an array key reports the position of its '['
                assertQuery(sql).noLeakCheck().fails(sql.lastIndexOf(" WHEN ") + 6 + Math.max(row[1].indexOf('['), 0), row[2]);
            }
            assertQuery("SELECT m = ARRAY[[]] FROM t").noLeakCheck().fails(9, "there is no matching operator `=` with the argument types: DOUBLE[][] = unknown");
            // nor does it compare an untyped ARRAY[[]] operand with an array
            final String untypedOperand = "SELECT CASE ARRAY[[]] WHEN ARRAY[1.0] THEN 1 END FROM t";
            assertQuery(untypedOperand).noLeakCheck().fails(untypedOperand.lastIndexOf('['), "type mismatch [expected=unknown, actual=DOUBLE[]]");
            // text too short for the operand's precision fails as it does with '='
            final String sql = "SELECT CASE g WHEN 'sp' THEN 1 END FROM t";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf("'sp'"), "string is too short to cast to chosen GEOHASH precision [len=2, precision=15]");
        });
    }

    @Test
    public void testEqualityKeyUnreachableBranch() throws Exception {
        // The CASE leaves out the branch of a key that no value equals: that branch neither keeps it
        // from folding nor a GROUP BY from running in parallel, and its sub-query does not run
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, d DECIMAL(10,2), s STRING, sym SYMBOL)");
            execute("INSERT INTO t VALUES (1, 1.00m, 'a', 'a'), (2, 2.00m, 'b', 'b')");
            assertQuery("SELECT x FROM t WHERE CASE 1.0m WHEN 1.23m THEN x > 0 ELSE false END")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------
                            | Id | Operation  | Table | Workers |
                            -------------------------------------
                            |  0 | Empty Scan | t     |       1 |
                            -------------------------------------
                            """)
                    .withPlan("Empty table\n")
                    .returns("x\n");
            assertQuery("SELECT CASE d WHEN 1.234m THEN concat(s, '')::symbol ELSE sym END k, count() c FROM t ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [k]
                              1 - keys: [switch(d, DECIMAL(4,3) constant, concat(s, '')::SYMBOL, sym) AS k]
                                  values: [count() AS c]
                            """)
                    .withPlan("""
                            Encode sort light
                              keys: [k]
                                Async Group By workers: 1
                                  keys: [k]
                                  keyFunctions: [case([sym,switch(d,sym)])]
                                  values: [count(*)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """)
                    .returns("""
                            k\tc
                            a\t1
                            b\t1
                            """);
            assertQuery("SELECT x, CASE d WHEN 1.234m THEN x = (SELECT x::int FROM long_sequence(2)) ELSE x = 1 END k FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tk
                            1\ttrue
                            2\tfalse
                            """);
        });
    }

    @Test
    public void testExpressionKeyWithEqualityConstant() throws Exception {
        assertQuery("""
                SELECT x,
                    switch(x + 0, 1, 'one', 1.5, 'fraction', 2.0, 'two', 'other') k,
                    CASE x + 0 WHEN 1.00000000001 THEN 'equality' WHEN 1 THEN 'keyed' END ek,
                    CASE x + 0 WHEN 1 THEN 'keyed' WHEN 1.00000000001 THEN 'equality' END ke
                FROM long_sequence(3)""")
                .expectSize()
                .withBatchPlanContaining("switch(cse, 1, 'one', 1.5, 'fraction', 2.0, 'two', 'other') AS k")
                .withPlanContaining("case([switch(x+0,1L,'one',x+0=1.5,'fraction',x+0=2.0,'two','other')])")
                .returns("""
                        x\tk\tek\tke
                        1\tone\tequality\tkeyed
                        2\ttwo\t\t
                        3\tother\t\t
                        """);
    }

    @Test
    public void testExpressionKeyWithFailingEquality() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("SELECT switch(x + 0, 1, 'one', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid, 'uuid', 'other') FROM long_sequence(1)")
                    .noLeakCheck()
                    .fails(69, "type mismatch [expected=LONG, actual=UUID]");
            assertQuery("SELECT switch(x + 0, 1.5, 'fraction', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid, 'uuid', 'other') FROM long_sequence(1)")
                    .noLeakCheck()
                    .fails(76, "type mismatch [expected=LONG, actual=UUID]");
        });
    }

    @Test
    public void testFloat() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when 322.0f then a
                        when -830.0f then c
                        when 685.0f then 350
                        when cast(null as float) then 1
                        when cast(0.0 as float) then 4
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select cast(round(rnd_float() * 2000 - 1000) as float) x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(15)" +
                        "union all " +
                        "select " +
                        "case x when 1 then cast(null as float) " +
                        "       when 2 then cast('Infinity' as float) " +
                        "       when 3 then cast('-Infinity' as float) " +
                        "       when 4 then 0.0f " +
                        "       when 5 then -0.0f end x, " +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(5) )")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        322.0\t315515118\t1548800833\t-727724771\t315515118
                        -830.0\t-948263339\t1326447242\t592859671\t592859671
                        -591.0\t-847531048\t-1191262516\t-2041844972\tnull
                        685.0\t-1575378703\t806715481\t1545253512\t350
                        -551.0\t1573662097\t-409854405\t339631474\tnull
                        251.0\t1904508147\t-1532328444\t-1458132197\tnull
                        49.0\t-1849627000\t-1432278050\t426455968\tnull
                        -926.0\t-1792928964\t-1844391305\t-1520872171\tnull
                        -155.0\t-1153445279\t1404198\t-1715058769\tnull
                        -380.0\t1631244228\t-1975183723\t-1252906348\tnull
                        760.0\t-761275053\t-2119387831\t-212807500\tnull
                        -342.0\t1110979454\t1253890363\t-113506296\tnull
                        954.0\t-938514914\t-547127752\t-1271909747\tnull
                        -684.0\t-342047842\t-2132716300\t2006313928\tnull
                        -195.0\t-27395319\t264240638\t2085282008\tnull
                        null\t-483853667\t2137969456\t1890602616\t1
                        null\t-1272693194\t68265578\t1036510002\t1
                        null\t-2002373666\t44173540\t458818940\t1
                        0.0\t410717394\t-2144581835\t1978144263\t4
                        -0.0\t-1418341054\t-1162267908\t2031014705\t4
                        """);
    }

    @Test
    public void testFloatDuplicateBranch() throws Exception {
        assertQuery("SELECT CASE x WHEN 1.0 THEN a WHEN 2.0 THEN b WHEN 1.0 THEN c END k FROM tanc")
                .ddl("CREATE TABLE tanc AS (" +
                        "SELECT rnd_float() x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " FROM long_sequence(5)" +
                        ")")
                .fails(51, "duplicate branch");
    }

    @Test
    public void testFloatDuplicateBranchUnderEquals() throws Exception {
        assertQuery("SELECT CASE x::FLOAT4 WHEN 0.0 THEN 1 WHEN -0.0 THEN 2 END FROM long_sequence(1)")
                .fails(43, "duplicate branch");
    }

    @Test
    public void testFloatManyKeys() throws Exception {
        // more keys than switch() compares one by one; a FLOAT operand compares at DOUBLE width
        assertQuery("""
                SELECT x, CASE f
                    WHEN 0.5 THEN 'half' WHEN 0.1 THEN 'double 0.1' WHEN 0.1::FLOAT4 THEN 'float 0.1'
                    WHEN 1 THEN 'one' WHEN 2 THEN 'two' WHEN null THEN 'null'
                    ELSE 'other'
                END k
                FROM t
                """)
                .ddl("""
                        CREATE TABLE t AS (
                            SELECT x, CASE x WHEN 1 THEN 0.5::FLOAT4 WHEN 2 THEN 0.1::FLOAT4 WHEN 3 THEN 2.0::FLOAT4 WHEN 4 THEN 3.0::FLOAT4 END f
                            FROM long_sequence(5)
                        )
                        """)
                .expectSize()
                .returns("""
                        x\tk
                        1\thalf
                        2\tfloat 0.1
                        3\ttwo
                        4\tother
                        5\tnull
                        """);
    }

    @Test
    public void testFloatMatchesAsEquals() throws Exception {
        // A FLOAT operand compares at DOUBLE width, as '=' and PostgreSQL compare it, so FLOAT
        // 0.1 is not the DOUBLE key 0.1 but is the FLOAT key 0.1::FLOAT4. -0.0 equals 0.
        assertQuery("""
                SELECT
                    f,
                    f = 0.1 eq_point_one,
                    CASE f WHEN 0 THEN 'zero' WHEN 0.1 THEN 'point one' WHEN null THEN 'null' ELSE 'other' END simple,
                    CASE WHEN f = 0 THEN 'zero' WHEN f = 0.1 THEN 'point one' WHEN f = null THEN 'null' ELSE 'other' END searched,
                    CASE f WHEN 0.1::FLOAT4 THEN 'float point one' ELSE 'other' END float_key
                FROM t
                """)
                .ddl("CREATE TABLE t AS (SELECT CASE x WHEN 1 THEN 0.0::FLOAT4 WHEN 2 THEN (-0.0)::FLOAT4 WHEN 3 THEN 0.1::FLOAT4 END f FROM long_sequence(4))")
                .expectSize()
                .returns("""
                        f\teq_point_one\tsimple\tsearched\tfloat_key
                        0.0\tfalse\tzero\tzero\tother
                        -0.0\tfalse\tzero\tzero\tother
                        0.1\tfalse\tother\tother\tfloat point one
                        null\tfalse\tnull\tnull\tother
                        """);
    }

    @Test
    public void testFloatOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when 322.0f then a
                        when -830.0f then c
                        when 685.0f then 350
                        when cast(null as float) then 1
                        when cast(0.0 as float) then 4
                        else b \
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select cast(round(rnd_float() * 2000 - 1000) as float) x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(15)" +
                        "union all " +
                        "select " +
                        "case x when 1 then cast(null as float) " +
                        "       when 2 then cast('Infinity' as float) " +
                        "       when 3 then cast('-Infinity' as float) " +
                        "       when 4 then 0.0f " +
                        "       when 5 then -0.0f end x, " +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(5) )")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        322.0\t315515118\t1548800833\t-727724771\t315515118
                        -830.0\t-948263339\t1326447242\t592859671\t592859671
                        -591.0\t-847531048\t-1191262516\t-2041844972\t-1191262516
                        685.0\t-1575378703\t806715481\t1545253512\t350
                        -551.0\t1573662097\t-409854405\t339631474\t-409854405
                        251.0\t1904508147\t-1532328444\t-1458132197\t-1532328444
                        49.0\t-1849627000\t-1432278050\t426455968\t-1432278050
                        -926.0\t-1792928964\t-1844391305\t-1520872171\t-1844391305
                        -155.0\t-1153445279\t1404198\t-1715058769\t1404198
                        -380.0\t1631244228\t-1975183723\t-1252906348\t-1975183723
                        760.0\t-761275053\t-2119387831\t-212807500\t-2119387831
                        -342.0\t1110979454\t1253890363\t-113506296\t1253890363
                        954.0\t-938514914\t-547127752\t-1271909747\t-547127752
                        -684.0\t-342047842\t-2132716300\t2006313928\t-2132716300
                        -195.0\t-27395319\t264240638\t2085282008\t264240638
                        null\t-483853667\t2137969456\t1890602616\t1
                        null\t-1272693194\t68265578\t1036510002\t1
                        null\t-2002373666\t44173540\t458818940\t1
                        0.0\t410717394\t-2144581835\t1978144263\t4
                        -0.0\t-1418341054\t-1162267908\t2031014705\t4
                        """);
    }

    @Test
    public void testGeoHashKeyMatchesAsEquals() throws Exception {
        // At every geohash width: a geohash of the operand's precision, or text that '=' casts to
        // one, matches; a geohash of another precision equals no value unless both are NULL, not
        // even one whose bits the value has, as '0sp' has those of #sp.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, g1 GEOHASH(1c), g3 GEOHASH(3c), g6 GEOHASH(6c), g8 GEOHASH(8c))");
            execute("""
                    INSERT INTO t VALUES
                      (1, 's', 'spx', 'spxyz0', 'spxyz012'),
                      (2, 't', 'tpx', 'tpxyz0', 'tpxyz012'),
                      (3, NULL, NULL, NULL, NULL),
                      (4, 'u', '0sp', 'upxyz0', 'upxyz012')""");
            assertQuery("""
                    SELECT x,
                        CASE g1 WHEN #s THEN 'geohash' WHEN 't' THEN 'char' WHEN #sp THEN 'wider' WHEN NULL THEN 'null' ELSE 'other' END k1,
                        CASE g3 WHEN #spx THEN 'geohash' WHEN 'tpxz' THEN 'longer text' WHEN #sp THEN 'narrower' WHEN '' THEN 'empty' ELSE 'other' END k3,
                        CASE g6 WHEN #spxyz0 THEN 'geohash' WHEN 'tpxyz0' THEN 'text' WHEN NULL::GEOHASH(1c) THEN 'null 1c' ELSE 'other' END k6,
                        CASE g8 WHEN #spxyz012 THEN 'geohash' WHEN 'tpxyz012'::varchar THEN 'varchar' WHEN NULL THEN 'null' ELSE 'other' END k8,
                        g3 = #sp eq_narrower, g3 = '' eq_empty
                    FROM t""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tk1\tk3\tk6\tk8\teq_narrower\teq_empty
                            1\tgeohash\tgeohash\tgeohash\tgeohash\tfalse\tfalse
                            2\tchar\tlonger text\ttext\tvarchar\tfalse\tfalse
                            3\tnull\tempty\tnull 1c\tnull\tfalse\ttrue
                            4\tother\tother\tother\tother\tfalse\tfalse
                            """);
        });
    }

    @Test
    public void testIPv4KeyWithTextConstant() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int::ipv4 ip FROM long_sequence(3))");
            assertQuery("SELECT ip, CASE ip WHEN '0.0.0.1' THEN 'one' WHEN '0.0.0.3' THEN 'three' END k FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ip\tk
                            0.0.0.1\tone
                            0.0.0.2\t
                            0.0.0.3\tthree
                            """);
            assertQuery("SELECT CASE ip WHEN 'abc' THEN 1 END FROM t")
                    .noLeakCheck()
                    .fails(20, "invalid IPv4 constant");
        });
    }

    @Test
    public void testInt() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when -920 then a
                        when 701 then c
                        when -714 then 350
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        -920\t315515118\t1548800833\t-727724771\t315515118
                        701\t-948263339\t1326447242\t592859671\t592859671
                        706\t-847531048\t-1191262516\t-2041844972\tnull
                        -714\t-1575378703\t806715481\t1545253512\t350
                        116\t1573662097\t-409854405\t339631474\tnull
                        67\t1904508147\t-1532328444\t-1458132197\tnull
                        207\t-1849627000\t-1432278050\t426455968\tnull
                        -55\t-1792928964\t-1844391305\t-1520872171\tnull
                        -104\t-1153445279\t1404198\t-1715058769\tnull
                        -127\t1631244228\t-1975183723\t-1252906348\tnull
                        790\t-761275053\t-2119387831\t-212807500\tnull
                        881\t1110979454\t1253890363\t-113506296\tnull
                        -535\t-938514914\t-547127752\t-1271909747\tnull
                        -973\t-342047842\t-2132716300\t2006313928\tnull
                        -463\t-27395319\t264240638\t2085282008\tnull
                        -667\t2137969456\t1890602616\t-1272693194\tnull
                        578\t1036510002\t-2002373666\t44173540\tnull
                        940\t410717394\t-2144581835\t1978144263\tnull
                        -54\t-1162267908\t2031014705\t-530317703\tnull
                        -393\t-296610933\t936627841\t326010667\tnull
                        """);
    }

    @Test
    public void testIntDuplicateBranch() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when -920 then a
                        when 701 then c
                        when -714 then 350
                        when 701 then c
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .fails(136, "duplicate branch");
    }

    @Test
    public void testIntOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when -920 then a
                        when 701 then c
                        when -714 then 350
                        else b
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        -920\t315515118\t1548800833\t-727724771\t315515118
                        701\t-948263339\t1326447242\t592859671\t592859671
                        706\t-847531048\t-1191262516\t-2041844972\t-1191262516
                        -714\t-1575378703\t806715481\t1545253512\t350
                        116\t1573662097\t-409854405\t339631474\t-409854405
                        67\t1904508147\t-1532328444\t-1458132197\t-1532328444
                        207\t-1849627000\t-1432278050\t426455968\t-1432278050
                        -55\t-1792928964\t-1844391305\t-1520872171\t-1844391305
                        -104\t-1153445279\t1404198\t-1715058769\t1404198
                        -127\t1631244228\t-1975183723\t-1252906348\t-1975183723
                        790\t-761275053\t-2119387831\t-212807500\t-2119387831
                        881\t1110979454\t1253890363\t-113506296\t1253890363
                        -535\t-938514914\t-547127752\t-1271909747\t-547127752
                        -973\t-342047842\t-2132716300\t2006313928\t-2132716300
                        -463\t-27395319\t264240638\t2085282008\t264240638
                        -667\t2137969456\t1890602616\t-1272693194\t1890602616
                        578\t1036510002\t-2002373666\t44173540\t-2002373666
                        940\t410717394\t-2144581835\t1978144263\t-2144581835
                        -54\t-1162267908\t2031014705\t-530317703\t2031014705
                        -393\t-296610933\t936627841\t326010667\t936627841
                        """);
    }

    @Test
    public void testIntOrElseBinValue() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when -920 then a
                        when 701 then c
                        else b
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_bin() a," +
                        " rnd_bin() b," +
                        " rnd_bin() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        -920\t00000000 ee 41 1d 15 55 8a 17 fa d8 cc 14 ce f1 59 88 c4
                        00000010 91 3b 72 db f3 04 1b c7 88 de a0 79 3c 77 15 68\t00000000 61 26 af 19 c4 95 94 36 53 49 b4 59 7e 3b 08 a1
                        00000010 1e 38 8d 1b 9e f4 c8 39 09 fe d8 9d 30 78 36 6a\t00000000 32 de e4 7c d2 35 07 42 fc 31 79 5f 8b 81 2b 93
                        00000010 4d 1a 8e 78 b5 b9 11 53 d0 fb 64 bb 1a d4 f0 2d\t00000000 ee 41 1d 15 55 8a 17 fa d8 cc 14 ce f1 59 88 c4
                        00000010 91 3b 72 db f3 04 1b c7 88 de a0 79 3c 77 15 68
                        -352\t00000000 e2 4b b1 3e e3 f1 f1 1e ca 9c 1d 06 ac 37 c8 cd
                        00000010 82 89 2b 4d 5f f6 46 90 c3 b3 59 8e e5 61 2f 64\t00000000 0e 2c 7f d7 6f b8 c9 ae 28 c7 84 47 dc d2 85 7f
                        00000010 a5 b8 7b 4a 9d 46 7c 8d dd 93 e6 d0 b3 2b 07 98\t00000000 cc 76 48 a3 bb 64 d2 ad 49 1c f2 3c ed 39 ac a8
                        00000010 3b a6 dc 3b 7d 2b e3 92 fe 69 38 e1 77 9a e7 0c\t00000000 0e 2c 7f d7 6f b8 c9 ae 28 c7 84 47 dc d2 85 7f
                        00000010 a5 b8 7b 4a 9d 46 7c 8d dd 93 e6 d0 b3 2b 07 98
                        -743\t00000000 14 58 63 b7 c2 9f 29 8e 29 5e 69 c6 eb ea c3 c9
                        00000010 73 93 46 fe c2 d3 68 79 8b 43 1d 57 34 04 23 8d\t00000000 d8 57 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb 67
                        00000010 44 a7 6a 71 34 e0 b0 e9 98 f7 67 62 28 60 b0 ec\t00000000 0b 92 58 7d 24 bc 2e 60 6a 1c 0b 20 a2 86 89 37
                        00000010 11 2c 14 0c 2d 20 84 52 d9 6f 04 ab 27 47 8f 23\t00000000 d8 57 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb 67
                        00000010 44 a7 6a 71 34 e0 b0 e9 98 f7 67 62 28 60 b0 ec
                        -601\t00000000 ae 7c 9f 77 04 e9 0c ea 4e ea 8b f5 0f 2d b3 14
                        00000010 33 80 c9 eb a3 67 7a 1a 79 e4 35 e4 3a dc 5c 65\t00000000 ff 27 67 77 12 54 52 d0 29 26 c5 aa da 18 ce 5f
                        00000010 b2 8b 5c 54 90 25 c2 20 ff 70 3a c7 8a b3 14 cd\t00000000 47 0b 0c 39 12 f7 05 10 f4 6d f1 e3 ee 58 35 61
                        00000010 52 8b 0b 93 e5 57 a5 db a1 76 1c 1c 26 fb 2e 42\t00000000 ff 27 67 77 12 54 52 d0 29 26 c5 aa da 18 ce 5f
                        00000010 b2 8b 5c 54 90 25 c2 20 ff 70 3a c7 8a b3 14 cd
                        -398\t00000000 f5 6e 8f 80 e3 54 b8 07 b1 32 57 ff 9a ef 88 cb
                        00000010 4b a1 cf cf 41 7d a6 d1 3e b4 48 d4 41 9d fb 49\t00000000 40 44 49 96 cf 2b b3 71 a7 d5 af 11 96 37 08 dd
                        00000010 98 ef 54 88 2a a2 ad e7 d4 62 e1 4e d6 b2 57 5b\t00000000 e3 71 3d 20 e2 37 f2 64 43 84 55 a0 dd 44 11 e2
                        00000010 a3 24 4e 44 a8 0d fe 27 ec 53 13 5d b2 15 e7 b8\t00000000 40 44 49 96 cf 2b b3 71 a7 d5 af 11 96 37 08 dd
                        00000010 98 ef 54 88 2a a2 ad e7 d4 62 e1 4e d6 b2 57 5b
                        437\t00000000 67 9c 94 b9 8e 28 b6 a9 17 ec 0e 01 c4 eb 9f 13
                        00000010 8f bb 2a 4b af 8f 89 df 35 8f da fe 33 98 80 85\t00000000 20 53 3b 51 9d 5d 28 ac 02 2e fe 05 3b 94 5f ec
                        00000010 d3 dc f8 43 b2 e3 75 62 60 af 6d 8c d8 ac c8 46\t00000000 3b 47 3c e1 72 3b 9d ef c4 4a c9 cf fb 9d 63 ca
                        00000010 94 00 6b dd 18 fe 71 76 bc 45 24 cd 13 00 7c fb\t00000000 20 53 3b 51 9d 5d 28 ac 02 2e fe 05 3b 94 5f ec
                        00000010 d3 dc f8 43 b2 e3 75 62 60 af 6d 8c d8 ac c8 46
                        -231\t00000000 19 ca f2 bf 84 5a 6f 38 35 15 29 83 1f c3 2f ed
                        00000010 b0 ba 08 e0 2c ee 41 de b6 81 df b7 6c 4b fb 2d\t00000000 16 f3 89 a3 83 64 de d6 fd c4 5b c4 e9 19 47 8d
                        00000010 ad 11 bc fe b9 52 dd 4d f3 f9 76 f6 85 ab a3 ab\t00000000 ee 6d 54 75 10 b3 4c 0e 8f f1 0c c5 60 b7 d1 5a
                        00000010 0c e9 db 51 13 4d 59 20 c9 37 a1 00 f8 42 23 37\t00000000 16 f3 89 a3 83 64 de d6 fd c4 5b c4 e9 19 47 8d
                        00000010 ad 11 bc fe b9 52 dd 4d f3 f9 76 f6 85 ab a3 ab
                        19\t00000000 a1 8c 47 64 59 1a d4 ab be 30 fa 8d ac 3d 98 a0
                        00000010 ad 9a 5d df dc 72 d7 97 cb f6 2c 23 45 a3 76 60\t00000000 15 c1 8c d9 11 69 94 3f 7d ef 3b b8 be f8 a1 46
                        00000010 87 28 92 a3 9b e3 cb c2 64 8a b0 35 d8 ab 3f a1\t00000000 f5 4b ea 01 c9 63 b4 fc 92 60 1f df 41 ec 2c 38
                        00000010 88 88 e7 59 40 10 20 81 c6 3d bc b5 05 2b 73 51\t00000000 15 c1 8c d9 11 69 94 3f 7d ef 3b b8 be f8 a1 46
                        00000010 87 28 92 a3 9b e3 cb c2 64 8a b0 35 d8 ab 3f a1
                        215\t00000000 c3 7e c0 1d 6c a9 65 81 ad 79 87 fc 92 83 fc 88
                        00000010 f3 32 27 70 c8 01 b0 dc c9 3a 5b 7e 0e 98 0a 8a\t00000000 0b 1e c4 fd a2 9e b3 77 f8 f6 78 09 1c 5d 88 f5
                        00000010 52 fd 36 02 50 d9 a0 b5 90 6c 9c 23 22 89 99 ad\t00000000 f7 fe 9a 9e 1b fd a9 d7 0e 39 5a 28 ed 97 99 d8
                        00000010 77 33 3f b2 67 da 98 47 47 bf 4f ea 5f 48 ed f6\t00000000 0b 1e c4 fd a2 9e b3 77 f8 f6 78 09 1c 5d 88 f5
                        00000010 52 fd 36 02 50 d9 a0 b5 90 6c 9c 23 22 89 99 ad
                        819\t00000000 28 a2 3c d0 65 5e b7 95 2e 4a af c6 d0 19 6a de
                        00000010 46 04 d3 81 e7 a2 16 22 35 3b 1c 9c 1d 5c c1 5d\t00000000 2d 44 ea 00 81 c4 19 a1 ec 74 f8 10 fc 6e 23 3d
                        00000010 e0 2d 04 86 e7 ca 29 98 07 69 ca 5b d6 cf 09 69\t00000000 01 b1 55 38 ad b2 4a 4e 7d 85 f9 39 25 42 67 78
                        00000010 47 b3 80 69 b9 14 d6 fc ee 03 22 81 b8 06 c4 06\t00000000 2d 44 ea 00 81 c4 19 a1 ec 74 f8 10 fc 6e 23 3d
                        00000010 e0 2d 04 86 e7 ca 29 98 07 69 ca 5b d6 cf 09 69
                        15\t00000000 38 71 1f e1 e4 91 7d e9 5d 4b 6a cd 4e f9 17 9e
                        00000010 cf 6a 34 2c 37 a3 6f 2a 12 61 3a 9a ad 98 2e 75\t00000000 52 ad 62 87 88 45 b9 9d 20 13 51 c0 e0 b7 a4 24
                        00000010 40 4d 50 b1 8c 4d 66 e8 32 6a 9b cd bb 2e 74 cd\t00000000 44 54 13 3f ff b6 7e cd 04 27 66 94 89 db 3c 1a
                        00000010 23 f3 88 83 73 1c 04 63 f9 ac 3d 61 6b 04 33 2b\t00000000 52 ad 62 87 88 45 b9 9d 20 13 51 c0 e0 b7 a4 24
                        00000010 40 4d 50 b1 8c 4d 66 e8 32 6a 9b cd bb 2e 74 cd
                        -307\t00000000 25 07 db 62 44 33 6e 00 8e 93 bd 27 42 f8 25 2a
                        00000010 42 71 a3 7a 58 e5 78 b8 1c d6 fc 7a ac 4c 11 9e\t00000000 60 de 1d 43 8c 7e f3 04 4a 73 f0 31 3e 55 3e 3b
                        00000010 6f 93 3f ab ab ac 21 61 99 be 2d f5 30 78 6d 5a\t00000000 3b 2b 30 3c 8b 88 7b 6e a6 6b 91 c7 5f 78 05 e5
                        00000010 c0 4e cc d6 e3 7b 34 cd 15 35 bb a4 a3 c8 66 0c\t00000000 60 de 1d 43 8c 7e f3 04 4a 73 f0 31 3e 55 3e 3b
                        00000010 6f 93 3f ab ab ac 21 61 99 be 2d f5 30 78 6d 5a
                        -272\t00000000 71 ea 20 7e 43 97 27 1f 5c d9 ee 04 5b 9c 17 f2
                        00000010 8c bf 95 30 57 1d 91 72 30 04 b7 02 cb 03 23 61\t00000000 b4 bf 04 03 5b 11 44 83 06 63 2b 58 3b 4b b7 e2
                        00000010 7f ab 6e 23 03 dd c7 d6 65 29 89 d3 f8 ca 36 84\t00000000 41 fd 48 c5 c5 d7 77 a7 2f 9f 56 79 35 d8 a2 8f
                        00000010 f9 64 ed e3 2c 97 0b f5 ef 3b be 85 7c 11 f7 34\t00000000 b4 bf 04 03 5b 11 44 83 06 63 2b 58 3b 4b b7 e2
                        00000010 7f ab 6e 23 03 dd c7 d6 65 29 89 d3 f8 ca 36 84
                        -559\t00000000 6c 3e 51 d7 eb b1 07 71 32 1f af 40 4e 8c 47 84
                        00000010 e9 c0 55 12 44 dc 4b c0 d9 1c 71 cf 5a 8f 21 06\t00000000 b2 3f 0e 41 93 89 27 ca 10 2f 60 ce 59 1c 79 dd
                        00000010 02 5e 87 d7 fe ac 8a a3 83 d5 7d e1 4f 56 6b 65\t00000000 a4 53 38 e9 cd c1 a7 ee 86 75 ad a5 2d 49 48 68
                        00000010 36 f0 35 dc 45 21 95 01 ef 2d 99 66 3d db c1 cc\t00000000 b2 3f 0e 41 93 89 27 ca 10 2f 60 ce 59 1c 79 dd
                        00000010 02 5e 87 d7 fe ac 8a a3 83 d5 7d e1 4f 56 6b 65
                        560\t00000000 82 3d ec f3 66 5e 70 38 5e bc e0 8f 10 c3 50 ce
                        00000010 4a 20 0f 7f 97 2b 04 b0 97 a4 0f ec 69 cd 73 bb\t00000000 9b c5 95 db 61 91 ce 60 fe 01 a0 ba a5 d1 63 ca
                        00000010 32 e5 0d 68 52 c6 94 c3 18 c9 7c 70 9f dc 01 48\t00000000 15 3e 0c 7f 3f 8f e4 b5 ab 34 21 29 23 e8 17 ca
                        00000010 f4 c0 8e e1 15 9c aa 69 48 c3 a0 d6 14 8b 7f 03\t00000000 9b c5 95 db 61 91 ce 60 fe 01 a0 ba a5 d1 63 ca
                        00000010 32 e5 0d 68 52 c6 94 c3 18 c9 7c 70 9f dc 01 48
                        687\t00000000 1a 54 1d 18 c6 1a 8a eb 14 37 55 fd 05 0e 55 76
                        00000010 37 bb c3 ec 4b 97 27 df cd 7a 14 07 92 01 f5 6a\t00000000 a1 31 cd cb c2 a2 b4 8e 99 a8 2b 8d 35 c5 85 9a
                        00000010 00 4a a1 06 7e 3f 4e 27 42 f2 f8 5e 29 d3 b9 67\t00000000 75 95 fa 1f 92 24 b1 b8 67 65 08 b7 f8 41 00 33
                        00000010 ac 30 77 91 b2 de 58 45 d0 1b 58 be 33 92 cd 5c\t00000000 a1 31 cd cb c2 a2 b4 8e 99 a8 2b 8d 35 c5 85 9a
                        00000010 00 4a a1 06 7e 3f 4e 27 42 f2 f8 5e 29 d3 b9 67
                        629\t00000000 84 36 25 63 2b 63 61 43 1c 47 7d b6 46 ba bb 98
                        00000010 ca 08 be a4 96 01 07 cf 1f e7 da eb 6d 5e 37 e4\t00000000 68 2a 96 06 46 b6 aa 36 92 43 c7 e9 ce 9c 54 02
                        00000010 9f c2 37 98 60 bb 38 d1 36 18 32 90 33 b5 de f9\t00000000 49 10 e7 7c 3f d6 88 3a 93 ef 24 a5 e2 bc 86 f9
                        00000010 92 a3 f1 92 08 f1 96 7f a0 cf 00 74 7c 32 16 38\t00000000 68 2a 96 06 46 b6 aa 36 92 43 c7 e9 ce 9c 54 02
                        00000010 9f c2 37 98 60 bb 38 d1 36 18 32 90 33 b5 de f9
                        -592\t00000000 7d f4 03 ed c9 2a 4e 91 c5 e4 39 b2 dd 0d a7 bb
                        00000010 d5 71 72 ba 9c ac 89 76 dd e7 1f eb 30 58 15 38\t00000000 83 18 dd 1a 16 b2 d8 83 f5 95 7c 95 fd 52 bb 50
                        00000010 c9 02 4d 40 ef 1f b8 17 f7 41 ff c1 a7 5c c3 31\t00000000 17 dd 8d c1 cf 5c 24 32 1e 3d ba 5f e3 91 7b ae
                        00000010 d1 be 82 5f 87 9e 79 1c c4 fa b8 a3 f7 ba 94 d7\t00000000 83 18 dd 1a 16 b2 d8 83 f5 95 7c 95 fd 52 bb 50
                        00000010 c9 02 4d 40 ef 1f b8 17 f7 41 ff c1 a7 5c c3 31
                        -228\t00000000 1c dd fc d2 8e 79 ec 02 b2 31 9c 69 be 74 9a ad
                        00000010 cc cf b8 e4 d1 7a 4f fb 16 fa 19 a2 df 43 81 a2\t00000000 93 38 ef 38 75 01 cb 8b 64 50 48 10 64 65 32 e1
                        00000010 a2 d4 70 b2 53 92 83 24 53 60 4d 04 c2 f0 7a 07\t00000000 d4 a3 d1 5f 0d fe 63 10 0d 8f 53 7d a0 9d a0 50
                        00000010 db b2 18 66 ca 85 56 e2 44 db b8 e9 93 fc d9 cb\t00000000 93 38 ef 38 75 01 cb 8b 64 50 48 10 64 65 32 e1
                        00000010 a2 d4 70 b2 53 92 83 24 53 60 4d 04 c2 f0 7a 07
                        625\t00000000 9c 48 24 83 dc 35 1b b9 0f 97 f5 77 7e a3 2d ce
                        00000010 fe eb cd 47 06 53 61 97 40 33 a8 22 95 14 45 fc\t00000000 5c 27 c7 97 9b 8b f8 04 6f d6 af 3f 2f 84 d5 12
                        00000010 fb 71 99 34 03 82 08 fb e7 94 3a 32 5d 8a 66 0b\t00000000 e4 85 f1 13 06 f2 27 0f 0c ae 8c 49 a1 ce bf 46
                        00000010 36 0d 5b 7f 48 92 ff 37 63 be 5f b7 70 a0 07 8f\t00000000 5c 27 c7 97 9b 8b f8 04 6f d6 af 3f 2f 84 d5 12
                        00000010 fb 71 99 34 03 82 08 fb e7 94 3a 32 5d 8a 66 0b
                        """);
    }

    @Test
    public void testIntegerKeysIncludeSentinelsOfTheKeyMap() throws Exception {
        // The branch index used -1 as its empty key, so WHEN -1 never matched. A simple CASE picks the branch
        // that the searched CASE with = picks, for -1 and the other edge values of each integer key type.
        assertMemoryLeak(() -> {
            final String[][] types = {
                    {"INT", "-1", "0", "-2_147_483_647", "2_147_483_647"},
                    {"LONG", "-1", "0", "-9_223_372_036_854_775_807", "9_223_372_036_854_775_807"},
                    {"SHORT", "-1", "0", "-32_768", "32_767"},
                    {"BYTE", "-1", "0", "-128", "127"},
                    {"CHAR", "'z'", "'a'", "' '", "'~'"},
                    {"TIMESTAMP", "-1", "0", "-9_223_372_036_854_775_807", "9_223_372_036_854_775_807"}
            };
            for (String[] t : types) {
                final String type = t[0];
                execute("DROP TABLE IF EXISTS k");
                execute("CREATE TABLE k (x " + type + ")");
                execute("INSERT INTO k VALUES (" + t[1] + "::" + type + "), (" + t[2] + "::" + type + "), (" + t[3] + "::" + type + "), ("
                        + t[4] + "::" + type + "), (NULL)");
                final String simple = "SELECT x, CASE x WHEN " + t[1] + "::" + type + " THEN 'a' WHEN " + t[2] + "::" + type + " THEN 'b' WHEN "
                        + t[3] + "::" + type + " THEN 'c' ELSE 'd' END r FROM k";
                final String searched = "SELECT x, CASE WHEN x = " + t[1] + "::" + type + " THEN 'a' WHEN x = " + t[2] + "::" + type + " THEN 'b' WHEN x = "
                        + t[3] + "::" + type + " THEN 'c' ELSE 'd' END r FROM k";
                assertSqlCursors(searched, simple);
                final StringSink result = new StringSink();
                printSql(simple, result);
                TestUtils.assertContains(type, result, "\ta\n");
            }
        });
    }

    @Test

    public void testIntervalKeyMatchesAsEquals() throws Exception {
        // The second key shares its start with the first and its end with the third. An interval of
        // another timestamp type equals no value, as with '=', and a NULL interval matches NULL.
        assertMemoryLeak(() -> {
            assertQuery("""
                    SELECT x, CASE interval((x % 2)::timestamp, (x / 2 + 2)::timestamp) WHEN interval(1::timestamp, 2::timestamp) THEN '1-2'
                        WHEN interval(1::timestamp, 3::timestamp) THEN '1-3' WHEN interval(0::timestamp, 3::timestamp) THEN '0-3'
                        WHEN interval(0::timestamp_ns, 4::timestamp_ns) THEN 'nano' ELSE 'other' END k,
                        interval((x % 2)::timestamp, (x / 2 + 2)::timestamp) = interval(0::timestamp_ns, 4::timestamp_ns) eq
                    FROM long_sequence(4)""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tk\teq
                            1\t1-2\tfalse
                            2\t0-3\tfalse
                            3\t1-3\tfalse
                            4\tother\tfalse
                            """);
            assertQuery("""
                    SELECT CASE interval(NULL::timestamp, NULL::timestamp) WHEN interval(1::timestamp, 2::timestamp) THEN '1-2'
                        WHEN NULL THEN 'null' ELSE 'other' END k,
                        interval(NULL::timestamp, NULL::timestamp) = interval(NULL::timestamp, NULL::timestamp) eq""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\teq
                            null\ttrue
                            """);
        });
    }

    @Test
    public void testLong() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when -920 then a
                        when 701 then c
                        when -714 then 350
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_int() % 1000 x," +
                        " rnd_long() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        -920\t4729996258992366\t1548800833\t-727724771\t4729996258992366
                        701\t8920866532787660373\t1326447242\t592859671\t592859671
                        706\t-1675638984090602536\t-1191262516\t-2041844972\tnull
                        -714\t-7489826605295361807\t806715481\t1545253512\t350
                        116\t8173439391403617681\t-409854405\t339631474\tnull
                        67\t-8968886490993754893\t-1532328444\t-1458132197\tnull
                        207\t-8284534269888369016\t-1432278050\t426455968\tnull
                        -55\t5539350449504785212\t-1844391305\t-1520872171\tnull
                        -104\t-4100339045953973663\t1404198\t-1715058769\tnull
                        -127\t2811900023577169860\t-1975183723\t-1252906348\tnull
                        790\t7700030475747712339\t-2119387831\t-212807500\tnull
                        881\t9194293009132827518\t1253890363\t-113506296\tnull
                        -535\t7199909180655756830\t-547127752\t-1271909747\tnull
                        -973\t6404066507400987550\t-2132716300\t2006313928\tnull
                        -463\t8573481508564499209\t264240638\t2085282008\tnull
                        -667\t-8480005421611953360\t1890602616\t-1272693194\tnull
                        578\t8325936937764905778\t-2002373666\t44173540\tnull
                        940\t-7885528361265853230\t-2144581835\t1978144263\tnull
                        -54\t3152466304308949756\t2031014705\t-530317703\tnull
                        -393\t6179044593759294347\t936627841\t326010667\tnull
                        """);
    }

    @Test
    public void testLong128KeyMatchesAsEquals() throws Exception {
        // to_long128() takes the low long first: the keys and values differ in either long
        assertQuery("""
                SELECT x, CASE (CASE WHEN x < 5 THEN to_long128(x % 2, x / 2) END) WHEN to_long128(1, 0) THEN 'one'
                    WHEN to_long128(0, 1) THEN 'two' WHEN to_long128(1, 1) THEN 'three' WHEN NULL THEN 'null' ELSE 'other' END k
                FROM long_sequence(5)""")
                .expectSize()
                .returns("""
                        x\tk
                        1\tone
                        2\ttwo
                        3\tthree
                        4\tother
                        5\tnull
                        """);
    }

    @Test
    public void testLong128Values() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, s SYMBOL, a LONG128, b LONG128, u UUID)");
            execute("""
                    INSERT INTO t VALUES
                        (1, 'x', to_long128(1, 2), to_long128(3, 4), NULL),
                        (2, 'y', to_long128(-1, -2), NULL, NULL),
                        (3, 'x', NULL, to_long128(9_223_372_036_854_775_807, -9_223_372_036_854_775_807), NULL),
                        (4, 'y', to_long128(NULL, 5), to_long128(-9_223_372_036_854_775_807, NULL), NULL),
                        (NULL, 'z', to_long128(0, 0), to_long128(5, 6), NULL)
                    """);
            assertQuery("SELECT k, CASE k WHEN 1 THEN a WHEN 2 THEN b WHEN 3 THEN to_long128(7, 8) END c FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t00000000-0000-0002-0000-000000000001
                            2\t
                            3\t00000000-0000-0008-0000-000000000007
                            4\t
                            null\t
                            """);
            assertQuery("SELECT k, CASE k WHEN 1 THEN b WHEN 4 THEN to_long128(7, 8) ELSE a END c FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t00000000-0000-0004-0000-000000000003
                            2\tffffffff-ffff-fffe-ffff-ffffffffffff
                            3\t
                            4\t00000000-0000-0008-0000-000000000007
                            null\t00000000-0000-0000-0000-000000000000
                            """);
            assertQuery("SELECT k, CASE s WHEN 'x' THEN a WHEN 'y' THEN b END c FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t00000000-0000-0002-0000-000000000001
                            2\t
                            3\t
                            4\t80000000-0000-0000-8000-000000000001
                            null\t
                            """);
            // a value with one NULL half is no NULL
            assertQuery("SELECT k, CASE a WHEN to_long128(1, 2) THEN b WHEN NULL THEN to_long128(7, 8) ELSE a END c FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t00000000-0000-0004-0000-000000000003
                            2\tffffffff-ffff-fffe-ffff-ffffffffffff
                            3\t00000000-0000-0008-0000-000000000007
                            4\t00000000-0000-0005-8000-000000000000
                            null\t00000000-0000-0000-0000-000000000000
                            """);
            assertQuery("SELECT CASE k WHEN 1 THEN a ELSE u END FROM t")
                    .noLeakCheck()
                    .fails(26, "inconvertible types: LONG128 -> UUID [from=LONG128, to=UUID]");
        });
    }

    @Test
    public void testLong256KeyMatchesAsEquals() throws Exception {
        // '=' reads text as the hex digits after a two-character prefix, so 'zz' reads as 0. The
        // keys 'long1' to 'long3' differ from 0x01 in that long only, and so does row 8 from 'long1'.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, l LONG256)");
            execute("""
                    INSERT INTO t VALUES (1, 0x01), (2, 0x02), (3, 0x00), (4, NULL),
                      (5, 0x010000000000000001), (6, 0x0100000000000000000000000000000001),
                      (7, 0x01000000000000000000000000000000000000000000000001), (8, 0x020000000000000001)""");
            assertQuery("""
                    SELECT x, CASE l WHEN 0x01 THEN 'long256' WHEN '0x02' THEN 'text' WHEN 'zz' THEN 'no digits'
                        WHEN 0x010000000000000001 THEN 'long1' WHEN '0x0100000000000000000000000000000001' THEN 'long2'
                        WHEN 0x01000000000000000000000000000000000000000000000001 THEN 'long3'
                        WHEN NULL THEN 'null' ELSE 'other' END k,
                        l = 'zz' eq
                    FROM t""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tk\teq
                            1\tlong256\tfalse
                            2\ttext\tfalse
                            3\tno digits\ttrue
                            4\tnull\tfalse
                            5\tlong1\tfalse
                            6\tlong2\tfalse
                            7\tlong3\tfalse
                            8\tother\tfalse
                            """);
            // a NULL of a text type matches NULL, as with '='
            for (String key : new String[]{"NULL::string", "NULL::varchar", "NULL::char", "NULL::symbol"}) {
                assertQuery("SELECT x, CASE l WHEN 0x01 THEN 'one' WHEN " + key + " THEN 'null' ELSE 'other' END k, l = " + key + " eq FROM t WHERE x < 5")
                        .noLeakCheck()
                        .returns("""
                                x\tk\teq
                                1\tone\tfalse
                                2\tother\tfalse
                                3\tother\tfalse
                                4\tnull\ttrue
                                """);
            }
        });
    }

    @Test
    public void testLong256OrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when cast('0x01' as long256) then a
                        when '0x02' then c
                        when 0x03 then 350
                        else b
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select (x % 4)::long256 x," +
                        " x::int a," +
                        " (x * 10)::int b," +
                        " (x * 100)::int c" +
                        " from long_sequence(8)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        0x01\t1\t10\t100\t1
                        0x02\t2\t20\t200\t200
                        0x03\t3\t30\t300\t350
                        0x00\t4\t40\t400\t40
                        0x01\t5\t50\t500\t5
                        0x02\t6\t60\t600\t600
                        0x03\t7\t70\t700\t350
                        0x00\t8\t80\t800\t80
                        """);
    }

    @Test
    public void testLongDuplicateBranch() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when -920 then a
                        when 701 then c
                        when -714 then 350
                        when 701 then c
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_long() % 1000 x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .fails(136, "duplicate branch");
    }

    @Test
    public void testLongOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when -839 then a
                        when -16 then c
                        when 57 then 350
                        else b
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_long() % 1000 x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        856\t315515118\t1548800833\t-727724771\t1548800833
                        29\t-948263339\t1326447242\t592859671\t1326447242
                        -6\t-847531048\t-1191262516\t-2041844972\t-1191262516
                        934\t-1575378703\t806715481\t1545253512\t806715481
                        -60\t1573662097\t-409854405\t339631474\t-409854405
                        859\t1904508147\t-1532328444\t-1458132197\t-1532328444
                        -57\t-1849627000\t-1432278050\t426455968\t-1432278050
                        -727\t-1792928964\t-1844391305\t-1520872171\t-1844391305
                        -16\t-1153445279\t1404198\t-1715058769\t-1715058769
                        353\t1631244228\t-1975183723\t-1252906348\t-1975183723
                        86\t-761275053\t-2119387831\t-212807500\t-2119387831
                        57\t1110979454\t1253890363\t-113506296\t350
                        -951\t-938514914\t-547127752\t-1271909747\t-547127752
                        -157\t-342047842\t-2132716300\t2006313928\t-2132716300
                        -839\t-27395319\t264240638\t2085282008\t-27395319
                        717\t2137969456\t1890602616\t-1272693194\t1890602616
                        10\t1036510002\t-2002373666\t44173540\t-2002373666
                        -364\t410717394\t-2144581835\t1978144263\t-2144581835
                        106\t-1162267908\t2031014705\t-530317703\t2031014705
                        767\t-296610933\t936627841\t326010667\t936627841
                        """);
    }

    @Test
    public void testLongVariableKeyError() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when -920 then a
                        when 701 then c
                        when c then 350
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_long() % 1000 x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .fails(109, "constant expected");
    }

    @Test
    public void testNarrowingWhenConstantMatchesAsEquals() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT '1'::char c, (-24)::byte b, 1 i, '1970-01-01T00:00:00.000001Z'::timestamp ts
                        FROM long_sequence(1)
                    )""");
            assertQuery("""
                    SELECT
                        CASE b WHEN 1000 THEN 'wrapped' END b,
                        CASE c WHEN 1L THEN 'one' END c,
                        CASE c WHEN '1970-01-01T00:00:00.000001Z'::timestamp THEN 'one' END cts,
                        CASE i WHEN 1.5 THEN 'fraction' WHEN 1.0 THEN 'one' END i,
                        CASE ts WHEN 1.5 THEN 'fraction' WHEN 1.0 THEN 'one' END ts,
                        CASE WHEN c = 1 THEN 'one' END searched
                    FROM t""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            b\tc\tcts\ti\tts\tsearched
                            \tone\tone\tone\tone\tone
                            """);
        });
    }

    @Test
    public void testOperandEndsInBracketOrEnd() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x::INT i, x > 1 b, ('s' || x)::SYMBOL s, CASE WHEN x = 2 THEN NULL ELSE x END::INT n
                        FROM long_sequence(3)
                    )""");
            assertQuery("""
                    SELECT i,
                        CASE (b) WHEN true THEN 'x' ELSE 'y' END bracketed,
                        CASE CASE WHEN b THEN true ELSE false END WHEN true THEN 'x' ELSE 'y' END nested,
                        CASE (i > 1) WHEN false THEN 'big' ELSE 'small' END compared,
                        CASE abs(i) WHEN 1 THEN 'one' ELSE 'other' END called,
                        CASE coalesce(n, 0) WHEN 0 THEN 'null' ELSE 'set' END coalesced,
                        CASE cast(i AS LONG) WHEN 1 THEN 'one' ELSE 'other' END casted,
                        CASE (i) WHEN 1 THEN 'one' ELSE 'other' END int_bracketed,
                        CASE (s) WHEN 's1' THEN 'one' ELSE 'other' END symbol_bracketed
                    FROM t""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            i\tbracketed\tnested\tcompared\tcalled\tcoalesced\tcasted\tint_bracketed\tsymbol_bracketed
                            1\ty\ty\tbig\tone\tset\tone\tone\tone
                            2\tx\tx\tsmall\tother\tnull\tother\tother\tother
                            3\tx\tx\tsmall\tother\tset\tother\tother\tother
                            """);
            assertQuery("SELECT i FROM t WHERE CASE (b) WHEN false THEN true ELSE false END")
                    .noLeakCheck()
                    .returns("i\n1\n");
            assertQuery("SELECT CASE (b) WHEN false THEN 'x' ELSE 'y' END c FROM t")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [switch(b, false, 'x', 'y') AS c]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [case([b,'y','x'])]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """);
        });
    }

    @Test
    public void testMinusOneKey() throws Exception {
        // The int and long hash maps behind switch() mark empty slots with -1 by default. The
        // keys -1 and -2 make the map pick -3, which the first row checks takes the ELSE branch.
        assertQuery("""
                SELECT
                    v,
                    CASE v::byte WHEN -1 THEN 'm1' WHEN -2 THEN 'm2' ELSE 'other' END b,
                    CASE v::short WHEN -1 THEN 'm1' WHEN -2 THEN 'm2' ELSE 'other' END s,
                    CASE v::int WHEN -1 THEN 'm1' WHEN -2 THEN 'm2' ELSE 'other' END i,
                    CASE (v::int)::ipv4 WHEN '255.255.255.255'::ipv4 THEN 'm1' WHEN '255.255.255.254'::ipv4 THEN 'm2' ELSE 'other' END ip,
                    CASE v WHEN -1 THEN 'm1' WHEN -2 THEN 'm2' ELSE 'other' END l,
                    CASE v::date WHEN (-1)::date THEN 'm1' WHEN (-2)::date THEN 'm2' ELSE 'other' END d,
                    CASE v::timestamp WHEN (-1)::timestamp THEN 'm1' WHEN (-2)::timestamp THEN 'm2' ELSE 'other' END ts,
                    CASE v::timestamp_ns WHEN (-1)::timestamp_ns THEN 'm1' WHEN (-2)::timestamp_ns THEN 'm2' ELSE 'other' END ts_ns
                FROM (SELECT x - 4 v FROM long_sequence(4))
                """)
                .expectSize()
                .returns("""
                        v\tb\ts\ti\tip\tl\td\tts\tts_ns
                        -3\tother\tother\tother\tother\tother\tother\tother\tother
                        -2\tm2\tm2\tm2\tm2\tm2\tm2\tm2\tm2
                        -1\tm1\tm1\tm1\tm1\tm1\tm1\tm1\tm1
                        0\tother\tother\tother\tother\tother\tother\tother\tother
                        """);
    }

    @Test
    public void testMinusOneKeyDuplicateBranch() throws Exception {
        assertQuery("select case x::int when -1 then 'a' when -1 then 'b' end from long_sequence(1)")
                .fails(41, "duplicate branch");
        assertQuery("select case x when -1 then 'a' when -1 then 'b' end from long_sequence(1)")
                .fails(36, "duplicate branch");
    }

    @Test
    public void testNullOperand() throws Exception {
        // A NULL operand matches only a NULL key, as 'null = null' does, and otherwise takes the
        // ELSE branch. No key matches it by value: not IPv4 128.0.0.0, whose bits are INT's NULL,
        // nor false or 0, which BOOLEAN, BYTE and SHORT read NULL as.
        assertQuery("""
                SELECT
                    x,
                    CASE null WHEN 1 THEN 'one' ELSE 'other' END a,
                    CASE null WHEN 1 THEN 'one' WHEN null THEN 'null' END b,
                    CASE (CASE WHEN x > 1 THEN null END) WHEN -2 THEN 'minus two' ELSE 'other' END c,
                    CASE null WHEN 'x' THEN 1 ELSE 2 END d,
                    CASE null WHEN '2024-01-01'::TIMESTAMP THEN 1 ELSE 2 END e,
                    CASE (CASE WHEN x > 1 THEN null END) WHEN '128.0.0.0'::IPv4 THEN 'hit' ELSE 'miss' END f,
                    CASE null WHEN '1.1.1.1'::IPv4 THEN 'a' WHEN null THEN 'n' ELSE 'e' END g,
                    CASE null WHEN false THEN 'f' ELSE 'e' END h,
                    CASE null WHEN 0::BYTE THEN 'z' ELSE 'e' END i,
                    CASE null WHEN 0::SHORT THEN 'z' ELSE 'e' END j,
                    CASE null WHEN null THEN 'n' WHEN 1 THEN 'one' END k,
                    CASE null WHEN null THEN 'n' END l
                FROM long_sequence(2)
                """)
                .expectSize()
                .returns("""
                        x\ta\tb\tc\td\te\tf\tg\th\ti\tj\tk\tl
                        1\tother\tnull\tother\t2\t2\tmiss\tn\te\te\te\tn\tn
                        2\tother\tnull\tother\t2\t2\tmiss\tn\te\te\te\tn\tn
                        """);
        // without a key there is no type to read the NULL as; switch() takes an ELSE value with it, since it rejects a lone
        // operand, see testTooFewArguments
        assertQuery("SELECT switch(null, 1) FROM long_sequence(1)")
                .fails(14, "type NULL is not supported in 'switch' type of 'case' statement");
        // nor does it read a key of a type that neither has a key lookup nor an '='
        assertQuery("SELECT CASE current_schemas(true) WHEN NULL THEN 1 END FROM long_sequence(1)")
                .fails(12, "type text[] is not supported in 'switch' type of 'case' statement");
    }

    @Test
    public void testNullOperandArrayKeyIsClosed() throws Exception {
        // A NULL operand picks its branch at compile time and leaves the keys unused. switch()
        // must still free them: an array key holds native memory.
        assertQuery("""
                SELECT
                    CASE null WHEN ARRAY[1.0, 2.0] THEN 1 ELSE 3 END a,
                    CASE (CASE WHEN x > 1 THEN null END) WHEN ARRAY[[1.0], [2.0]] THEN 1 ELSE 3 END b,
                    CASE null WHEN null THEN 2 WHEN ARRAY[1.0] THEN 1 END c
                FROM long_sequence(1)
                """)
                .expectSize()
                .returns("""
                        a\tb\tc
                        3\t3\t2
                        """);
    }

    @Test
    public void testNullOperandEmptyArrayKey() throws Exception {
        // A NULL operand reads its keys as the type of the first non-NULL one, and '=' types an
        // ARRAY[] key as a DOUBLE array of its own dimensionality, whichever key comes first
        assertMemoryLeak(() -> {
            assertQuery("""
                    SELECT
                        CASE NULL WHEN ARRAY[] THEN 'empty' WHEN ARRAY[1.0] THEN 'one' ELSE 'other' END a,
                        CASE NULL WHEN ARRAY[1.0] THEN 'one' WHEN ARRAY[] THEN 'empty' ELSE 'other' END b,
                        CASE NULL WHEN ARRAY[] THEN 'empty' WHEN NULL THEN 'null' WHEN ARRAY[1.0] THEN 'one' END c
                    FROM long_sequence(1)""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tc
                            other\tother\tnull
                            """);
            final String sql = "SELECT CASE NULL WHEN ARRAY[] THEN 'empty' WHEN 1.0 THEN 'one' ELSE 'other' END";
            assertQuery(sql)
                    .noLeakCheck()
                    .fails(sql.indexOf("1.0"), "type mismatch [expected=DOUBLE[], actual=DOUBLE]");
        });
    }

    @Test
    public void testNullOperandKeyConvertsToNull() throws Exception {
        // A NULL operand read as a UUID, LONG256 or GEOHASH matches the first key that '=' finds
        // equal to the NULL of that type, such as NULL::CHAR or ''
        assertMemoryLeak(() -> {
            assertQuery("""
                    SELECT
                        CASE NULL WHEN '11111111-1111-1111-1111-111111111111'::UUID THEN 'a' WHEN 'b' THEN 'b'
                            WHEN NULL::CHAR THEN 'null' ELSE 'other' END u,
                        NULL::UUID = NULL::CHAR eq_u,
                        CASE NULL WHEN 0x01 THEN 'a' WHEN NULL::CHAR THEN 'null' ELSE 'other' END l256,
                        NULL::LONG256 = NULL::CHAR eq_l256,
                        CASE NULL WHEN #sp0 THEN 'a' WHEN NULL::CHAR THEN 'null' ELSE 'other' END g_char,
                        CASE NULL WHEN #sp0 THEN 'a' WHEN '' THEN 'null' WHEN NULL THEN 'second' ELSE 'other' END g_empty,
                        NULL::GEOHASH(3c) = '' eq_g
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            u\teq_u\tl256\teq_l256\tg_char\tg_empty\teq_g
                            null\ttrue\tnull\ttrue\tnull\tnull\ttrue
                            """);
            // the NULL operand rejects a key that a GEOHASH(3c) operand and '=' reject
            final String sql = "SELECT CASE NULL WHEN #sp0 THEN 'a' WHEN 'x' THEN 'b' ELSE 'c' END";
            assertQuery(sql)
                    .noLeakCheck()
                    .fails(sql.indexOf("'x'"), "string is too short to cast to chosen GEOHASH precision [len=1, precision=15]");
        });
    }

    @Test
    public void testShort() throws Exception {
        assertQuery("""
                select\s
                    a,
                    case a
                        when cast(7739 as short) then a
                        when cast(10900 as short) then b
                    end k\s
                from tanc""")
                .ddl("create table tanc as (" +
                        "select " +
                        " rnd_short() a," +
                        " rnd_short() b," +
                        " rnd_short() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        a\tk
                        -27056\t0
                        -13027\t0
                        -1398\t0
                        -19496\t0
                        -4914\t0
                        -19832\t0
                        7739\t7739
                        31987\t0
                        -1593\t0
                        13216\t0
                        -11657\t0
                        -11679\t0
                        18457\t0
                        10900\t21558
                        -19127\t0
                        13182\t0
                        27809\t0
                        12941\t0
                        21748\t0
                        -1271\t0
                        """);
    }

    @Test
    public void testShortOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when cast(26745 as short) then a
                        when cast(4635 as short) then c
                        when cast(1404 as short) then 350
                        else b
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_short() x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        -27056\t315515118\t1548800833\t-727724771\t1548800833
                        -21227\t-948263339\t1326447242\t592859671\t1326447242
                        30202\t-847531048\t-1191262516\t-2041844972\t-1191262516
                        -4914\t-1575378703\t806715481\t1545253512\t806715481
                        -31548\t1573662097\t-409854405\t339631474\t-409854405
                        -24357\t1904508147\t-1532328444\t-1458132197\t-1532328444
                        -1593\t-1849627000\t-1432278050\t426455968\t-1432278050
                        26745\t-1792928964\t-1844391305\t-1520872171\t-1792928964
                        -30872\t-1153445279\t1404198\t-1715058769\t1404198
                        18457\t1631244228\t-1975183723\t-1252906348\t-1975183723
                        21558\t-761275053\t-2119387831\t-212807500\t-2119387831
                        8793\t1110979454\t1253890363\t-113506296\t1253890363
                        27809\t-938514914\t-547127752\t-1271909747\t-547127752
                        4635\t-342047842\t-2132716300\t2006313928\t2006313928
                        24121\t-27395319\t264240638\t2085282008\t264240638
                        -1379\t2137969456\t1890602616\t-1272693194\t1890602616
                        -22934\t1036510002\t-2002373666\t44173540\t-2002373666
                        1404\t410717394\t-2144581835\t1978144263\t350
                        -10942\t-1162267908\t2031014705\t-530317703\t2031014705
                        22367\t-296610933\t936627841\t326010667\t936627841
                        """);
    }

    @Test
    public void testStrAndNullKeyOrElse() throws Exception {
        // string key column with nulls but no WHEN null branch;
        // null key falls through to else (L256 false branch)
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tanc (x STRING, a INT, b INT)");
            execute("INSERT INTO tanc VALUES ('X', 1, 10)," +
                    " (null, 2, 20)," +
                    " ('Y', 3, 30)");
            assertQuery("SELECT x, a, b," +
                    " CASE x" +
                    " WHEN 'X' THEN a" +
                    " ELSE b" +
                    " END k" +
                    " FROM tanc")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ta\tb\tk
                            X\t1\t10\t1
                            \t2\t20\t20
                            Y\t3\t30\t30
                            """);
        });
    }

    @Test
    public void testStrAndNullOrElse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tanc (x STRING, a INT, b INT)");
            execute("INSERT INTO tanc VALUES ('X', 1, 10)," +
                    " ('Y', 2, 20)," +
                    " (null, 3, 30)," +
                    " ('Z', 4, 40)");
            assertQuery("SELECT x, a, b," +
                    " CASE x" +
                    " WHEN 'X' THEN a" +
                    " WHEN null THEN -1" +
                    " ELSE b" +
                    " END k" +
                    " FROM tanc")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ta\tb\tk
                            X\t1\t10\t1
                            Y\t2\t20\t20
                            \t3\t30\t-1
                            Z\t4\t40\t40
                            """);
        });
    }

    @Test
    public void testStrCharOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when 'A' then 'this is A'
                        when 'B' then 'this is B'
                        when 'D' then 'this is D'
                        else 'this is something else'
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_str('A','B','C','D') x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        A\t315515118\t1548800833\t-727724771\tthis is A
                        B\t-948263339\t1326447242\t592859671\tthis is B
                        C\t-847531048\t-1191262516\t-2041844972\tthis is something else
                        C\t-1575378703\t806715481\t1545253512\tthis is something else
                        A\t1573662097\t-409854405\t339631474\tthis is A
                        D\t1904508147\t-1532328444\t-1458132197\tthis is D
                        D\t-1849627000\t-1432278050\t426455968\tthis is D
                        D\t-1792928964\t-1844391305\t-1520872171\tthis is D
                        A\t-1153445279\t1404198\t-1715058769\tthis is A
                        D\t1631244228\t-1975183723\t-1252906348\tthis is D
                        C\t-761275053\t-2119387831\t-212807500\tthis is something else
                        B\t1110979454\t1253890363\t-113506296\tthis is B
                        D\t-938514914\t-547127752\t-1271909747\tthis is D
                        B\t-342047842\t-2132716300\t2006313928\tthis is B
                        D\t-27395319\t264240638\t2085282008\tthis is D
                        D\t2137969456\t1890602616\t-1272693194\tthis is D
                        C\t1036510002\t-2002373666\t44173540\tthis is something else
                        A\t410717394\t-2144581835\t1978144263\tthis is A
                        C\t-1162267908\t2031014705\t-530317703\tthis is something else
                        B\t-296610933\t936627841\t326010667\tthis is B
                        """);
    }

    @Test
    public void testStrOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when 'YSBEOU' then a
                        when 'CXZO' then c
                        when 'OTSEDYYCT' then 350
                        else b
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_str() x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        JWCPSWHYR\t-2041844972\t-1436881714\t-1575378703\t-1436881714
                        RXG\t339631474\t1530831067\t1904508147\t1530831067
                        IBBTGPGW\t-1101822104\t-1153445279\t1404198\t-1153445279
                        EYYQEHBHFO\t-113506296\t-422941535\t-938514914\t-422941535
                        YSBEOU\t264240638\t2085282008\t-483853667\t264240638
                        UED\t-2002373666\t44173540\t458818940\t44173540
                        OFJGET\t-296610933\t936627841\t326010667\t936627841
                        RYRFBV\t-1787109293\t-66297136\t-1515787781\t-66297136
                        OZZVDZ\t-235358133\t-1299391311\t-1212175298\t-1299391311
                        CXZO\t1196016669\t-307026682\t-1566901076\t-1566901076
                        KGH\t-1582495445\t-1424048819\t532665695\t-1424048819
                        OTSEDYYCT\t-1794809330\t-1609750740\t-731466113\t350
                        XWCK\t-880943673\t-2075675260\t1254404167\t-2075675260
                        DSWUGSHOL\t1864113037\t-1966408995\t183633043\t-1966408995
                        BZX\t2124174232\t-2043803188\t544695670\t-2043803188
                        JSMSSU\t-2111250190\t462277692\t614536941\t462277692
                        KVVSJOJ\t1238491107\t-1056463214\t-636975106\t-1056463214
                        PIH\t1362833895\t576104460\t-805434743\t576104460
                        LJU\t454820511\t-246923735\t-514934130\t-246923735
                        MLLEO\t387510473\t1431425139\t-948252781\t1431425139
                        """);
    }

    @Test
    public void testStrToStrOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when 'NTO' then a
                        when 'PRGSXBHYS' then c
                        when 'XYPO' then 'WORKS!'
                        else b
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_str() x," +
                        " rnd_str() a," +
                        " rnd_str() b," +
                        " rnd_str() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        JWCPSWHYR\tEHNRX\tSXUXI\tTGPGW\tSXUXI
                        YUDEYYQEHB\tOWLPDXYSB\tUOJSHRUEDR\tULOFJGE\tUOJSHRUEDR
                        RSZSRYRF\tTMHGOOZZVD\tMYICCXZO\tCWEKG\tMYICCXZO
                        UVSDOTSE\tYCTGQO\tXWCK\tSUWDSWU\tXWCK
                        HOLNV\tQBZXIOVIK\tMSSUQSR\tKVVSJOJ\tMSSUQSR
                        HZEPIHVLT\tLJU\tGLHMLLEOYP\tIPZIMNZZR\tGLHMLLEOYP
                        MBEZGHW\tKFL\tJOXPKR\tIHYH\tJOXPKR
                        QMYS\tPGLUOHN\tZSQLDGLOG\tOUSZMZV\tZSQLDGLOG
                        BNDCQCEHNO\tELLKK\tWNWIFFLR\tOMNXKUIZUL\tWNWIFFLR
                        YVFZF\tZLUOG\tFVWSWSR\tONFCLTJCKF\tFVWSWSR
                        NTO\tXUKLG\tSLUQDY\tHNIMYFF\tXUKLG
                        NPH\tPBNH\tWWC\tGTNLEGPUHH\tWWC
                        GGLN\tZLCBDMIG\tVKHTLQ\tLQVF\tVKHTLQ
                        PRGSXBHYS\tYMIZJS\tNPIWZNFK\tVMCGFN\tVMCGFN
                        RMDGGIJ\tVRVNG\tEQODRZEI\tOQKYH\tEQODRZEI
                        UWQOEE\tEBQQEMXDK\tJCTIZK\tLUHZQSN\tJCTIZK
                        MKJSMKIX\tVTUPDHH\tIWHPZRHH\tZJYYFLSVI\tIWHPZRHH
                        WWLEVM\tCJBEV\tHLIHYBT\tNCLNXFS\tHLIHYBT
                        PNXH\tTZODWKOCPF\tPVKNC\tLNLRH\tPVKNC
                        XYPO\tDBZWNI\tEHR\tPBMB\tWORKS!
                        """);
    }

    @Test
    public void testStrToStrOrElseDuplicateBranch() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when 'NTO' then a
                        when 'PRGSXBHYS' then c
                        when 'NTO' then 'WORKS!'
                        else b
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select rnd_str() x," +
                        " rnd_str() a," +
                        " rnd_str() b," +
                        " rnd_str() c" +
                        " from long_sequence(20)" +
                        ")")
                .fails(118, "duplicate branch");
    }

    @Test
    public void testSymbolAndNullOrElse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tanc AS (" +
                    "SELECT rnd_symbol('a1', 'b2', 'c3', 'd4', null) x," +
                    " rnd_char() a," +
                    " rnd_char() b," +
                    " rnd_char() c" +
                    " FROM long_sequence(20)" +
                    ")");
            String query = "SELECT x, a, b, c," +
                    " CASE x" +
                    " WHEN 'b2' THEN a" +
                    " WHEN 'd4' THEN c" +
                    " WHEN null THEN 'Z'" +
                    " ELSE b" +
                    " END k" +
                    " FROM tanc";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ta\tb\tc\tk
                            a1\tT\tJ\tW\tJ
                            b2\tP\tS\tW\tP
                            b2\tY\tR\tX\tY
                            \tE\tH\tN\tZ
                            b2\tX\tG\tZ\tX
                            c3\tX\tU\tX\tU
                            c3\tB\tB\tT\tB
                            a1\tP\tG\tW\tG
                            \tF\tY\tU\tZ
                            c3\tE\tY\tY\tY
                            a1\tE\tH\tB\tH
                            b2\tF\tO\tW\tF
                            a1\tP\tD\tX\tD
                            d4\tS\tB\tE\tE
                            d4\tU\tO\tJ\tJ
                            c3\tH\tR\tU\tR
                            d4\tD\tR\tQ\tQ
                            a1\tU\tL\tO\tL
                            \tJ\tG\tE\tZ
                            d4\tJ\tR\tS\tS
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |  1 | └─Table Scan | tanc  |       1 |
                            ---------------------------------------
                            
                              0 - columns: [x, a, b, c, switch(x, 'b2', a, 'd4', c, null, 'Z', b) AS k]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [x,a,b,c,case([a,c,'Z',b,x,switch(x,'b2',a,'d4',c,null,'Z',b)])]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: tanc
                            """);
        });
    }

    @Test
    public void testSymbolKeyWithEqualityConstant() throws Exception {
        assertQuery("SELECT sym, CASE sym WHEN 1 THEN 'one' WHEN 'b' THEN 'b' ELSE 'other' END k FROM t")
                .ddl("CREATE TABLE t AS (SELECT CASE x WHEN 1 THEN '1' WHEN 2 THEN 'b' ELSE 'c' END::symbol sym FROM long_sequence(3))")
                .expectSize()
                .returns("""
                        sym\tk
                        1\tone
                        b\tb
                        c\tother
                        """);
    }

    @Test
    public void testSymbolConstIntBasic() throws Exception {
        // single-branch CASE with constant int results triggers inlined
        // SymbolSwitchConstIntFunction: direct int comparison, no picker/CaseFunction
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (side SYMBOL, price DOUBLE)");
            execute("""
                    INSERT INTO t VALUES
                    ('BUY', 100.0),
                    ('SELL', 200.0),
                    ('BUY', 150.0),
                    ('SELL', 50.0)
                    """);
            String query = "SELECT side, CASE side WHEN 'BUY' THEN 1 ELSE -1 END AS dir FROM t";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            side\tdir
                            BUY\t1
                            SELL\t-1
                            BUY\t1
                            SELL\t-1
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - columns: [side, switch(side, 'BUY', 1, -1) AS dir]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [side,switch(side,'BUY',1,-1)]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """);
        });
    }

    @Test
    public void testSymbolConstIntInDoubleContext() throws Exception {
        // inlined CASE used in arithmetic with doubles exercises the inherited
        // IntFunction#getDouble path (Numbers.intToDouble) for a non-null result
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (side SYMBOL, price DOUBLE)");
            execute("""
                    INSERT INTO t VALUES
                    ('BUY', 100.0),
                    ('SELL', 200.0),
                    ('BUY', 150.0),
                    ('SELL', 50.0)
                    """);
            assertQuery("SELECT side, CASE side WHEN 'BUY' THEN 1 ELSE -1 END * price AS signed_price FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            side\tsigned_price
                            BUY\t100.0
                            SELL\t-200.0
                            BUY\t150.0
                            SELL\t-50.0
                            """);
        });
    }

    @Test
    public void testSymbolConstIntMissingKey() throws Exception {
        // WHEN value not in symbol table: resolvedKey becomes VALUE_NOT_FOUND (-2),
        // which never matches any record key, so every row gets the else value
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (side SYMBOL, price DOUBLE)");
            execute("""
                    INSERT INTO t VALUES
                    ('BUY', 100.0),
                    ('SELL', 200.0)
                    """);
            assertQuery("SELECT side, CASE side WHEN 'ZZZ' THEN 1 ELSE -1 END AS dir FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            side\tdir
                            BUY\t-1
                            SELL\t-1
                            """);
        });
    }

    @Test
    public void testSymbolConstIntNoElseWideCastNull() throws Exception {
        // A single-WHEN inlined CASE with no ELSE yields elseValue == INT_NULL on
        // the implicit-null branch. Casting it to a wider type must read NULL, not
        // a widened -2_147_483_648. The wide getters serve the same two constants on
        // every row, so the function widens them once, at construction, through the
        // same Numbers.intTo* mapping IntFunction's getters apply per row - a raw-int
        // ternary would instead corrupt them (e.g. TIMESTAMP -> 1969-12-31T23:24:12.516352Z).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL)");
            execute("INSERT INTO t VALUES ('buy'), ('other')");
            assertQuery("SELECT sym," +
                    " cast(case sym when 'buy' then 1 end as long) l," +
                    " cast(case sym when 'buy' then 1 end as double) d," +
                    " cast(case sym when 'buy' then 1 end as float) f," +
                    " cast(case sym when 'buy' then 1 end as date) dt," +
                    " cast(case sym when 'buy' then 1 end as timestamp) ts," +
                    " (case sym when 'buy' then 1 end) i" +
                    " FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym	l	d	f	dt	ts	i
                            buy	1	1.0	1.0	1970-01-01T00:00:00.001Z	1970-01-01T00:00:00.000001Z	1
                            other	null	null	null			null
                            """);

            // The same at both widths with an explicit ELSE, so the THEN and the ELSE constant each
            // carry a real value, and with an explicit NULL ELSE, which widens to the wide NULL.
            assertQuery("SELECT sym," +
                    " cast(case sym when 'buy' then 1 else 2 end as long) l," +
                    " cast(case sym when 'buy' then 1 else 2 end as double) d," +
                    " cast(case sym when 'buy' then 1 else 2 end as float) f," +
                    " cast(case sym when 'buy' then 1 else 2 end as date) dt," +
                    " cast(case sym when 'buy' then 1 else null end as double) dn" +
                    " FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym	l	d	f	dt	dn
                            buy	1	1.0	1.0	1970-01-01T00:00:00.001Z	1.0
                            other	2	2.0	2.0	1970-01-01T00:00:00.002Z	null
                            """);
        });
    }

    @Test
    public void testSymbolConstIntWithNulls() throws Exception {
        // NULL symbol values: VALUE_IS_NULL (INT_NULL) never equals a valid
        // resolved key, so NULLs naturally map to the else value
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (side SYMBOL, price DOUBLE)");
            execute("""
                    INSERT INTO t VALUES
                    ('BUY', 100.0),
                    (NULL, 200.0),
                    ('SELL', 150.0),
                    (NULL, 50.0)
                    """);
            assertQuery("SELECT side, CASE side WHEN 'BUY' THEN 1 ELSE -1 END AS dir FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            side\tdir
                            BUY\t1
                            \t-1
                            SELL\t-1
                            \t-1
                            """);
        });
    }

    @Test
    public void testSymbolDualBranchMissingKeyOrElse() throws Exception {
        // dual-branch picker where one WHEN value doesn't exist in the symbol table;
        // 'b2' resolves normally, 'zz' becomes VALUE_NOT_FOUND and never matches
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tanc (x SYMBOL, a CHAR, b CHAR)");
            execute("INSERT INTO tanc VALUES ('a1', 'A', 'B')," +
                    " ('b2', 'C', 'D')," +
                    " ('c3', 'E', 'F')");
            assertQuery("SELECT x, a, b," +
                    " CASE x" +
                    " WHEN 'b2' THEN a" +
                    " WHEN 'zz' THEN 'Z'" +
                    " ELSE b" +
                    " END k" +
                    " FROM tanc")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ta\tb\tk
                            a1\tA\tB\tB
                            b2\tC\tD\tC
                            c3\tE\tF\tF
                            """);
        });
    }

    @Test
    public void testSymbolDuplicateBranch() throws Exception {
        assertQuery("SELECT CASE x WHEN 'a1' THEN a WHEN 'b2' THEN b WHEN 'a1' THEN c END k FROM tanc")
                .ddl("CREATE TABLE tanc AS (" +
                        "SELECT rnd_symbol('a1', 'b2', 'c3') x," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " FROM long_sequence(5)" +
                        ")")
                .fails(53, "duplicate branch");
    }

    @Test
    public void testSymbolNonStaticOrElse() throws Exception {
        // cast to symbol produces a non-static symbol table,
        // so the switch falls back to CharSequence-keyed comparison (L170)
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tanc (x VARCHAR, a CHAR, b CHAR, c CHAR)");
            execute("INSERT INTO tanc VALUES ('b2', 'A', 'B', 'C')," +
                    " ('d4', 'D', 'E', 'F')," +
                    " ('a1', 'G', 'H', 'I')," +
                    " ('c3', 'J', 'K', 'L')");
            assertQuery("SELECT x, a, b, c," +
                    " CASE x::symbol" +
                    " WHEN 'b2' THEN a" +
                    " WHEN 'd4' THEN c" +
                    " WHEN 'a1' THEN 'Z'" +
                    " ELSE b" +
                    " END k" +
                    " FROM tanc")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ta\tb\tc\tk
                            b2\tA\tB\tC\tA
                            d4\tD\tE\tF\tF
                            a1\tG\tH\tI\tZ
                            c3\tJ\tK\tL\tK
                            """);
        });
    }

    @Test
    public void testSymbolOrElse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tanc AS (" +
                    "SELECT rnd_symbol('a1', 'b2', 'c3', 'd4', null) x," +
                    " rnd_char() a," +
                    " rnd_char() b," +
                    " rnd_char() c" +
                    " FROM long_sequence(20)" +
                    ")");
            String query = "SELECT x, a, b, c," +
                    " CASE x" +
                    " WHEN 'b2' THEN a" +
                    " WHEN 'd4' THEN c" +
                    " WHEN 'a1' THEN 'Z'" +
                    " ELSE b" +
                    " END k" +
                    " FROM tanc";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ta\tb\tc\tk
                            a1\tT\tJ\tW\tZ
                            b2\tP\tS\tW\tP
                            b2\tY\tR\tX\tY
                            \tE\tH\tN\tH
                            b2\tX\tG\tZ\tX
                            c3\tX\tU\tX\tU
                            c3\tB\tB\tT\tB
                            a1\tP\tG\tW\tZ
                            \tF\tY\tU\tY
                            c3\tE\tY\tY\tY
                            a1\tE\tH\tB\tZ
                            b2\tF\tO\tW\tF
                            a1\tP\tD\tX\tZ
                            d4\tS\tB\tE\tE
                            d4\tU\tO\tJ\tJ
                            c3\tH\tR\tU\tR
                            d4\tD\tR\tQ\tQ
                            a1\tU\tL\tO\tZ
                            \tJ\tG\tE\tG
                            d4\tJ\tR\tS\tS
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |  1 | └─Table Scan | tanc  |       1 |
                            ---------------------------------------
                            
                              0 - columns: [x, a, b, c, switch(x, 'b2', a, 'd4', c, 'a1', 'Z', b) AS k]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [x,a,b,c,case([a,c,'Z',b,x,switch(x,'b2',a,'d4',c,'a1','Z',b)])]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: tanc
                            """);
        });
    }

    @Test
    public void testSymbolOrElseMissingKey() throws Exception {
        // one WHEN value ('zz') is not in the symbol table,
        // so symbolTable.keyOf() returns VALUE_NOT_FOUND (L721 false branch)
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tanc AS (" +
                    "SELECT rnd_symbol('a1', 'b2', 'c3', 'd4', null) x," +
                    " rnd_char() a," +
                    " rnd_char() b," +
                    " rnd_char() c" +
                    " FROM long_sequence(20)" +
                    ")");
            assertQuery("SELECT x, a, b, c," +
                    " CASE x" +
                    " WHEN 'b2' THEN a" +
                    " WHEN 'zz' THEN c" +
                    " WHEN 'yy' THEN 'Z'" +
                    " ELSE b" +
                    " END k" +
                    " FROM tanc")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ta\tb\tc\tk
                            a1\tT\tJ\tW\tJ
                            b2\tP\tS\tW\tP
                            b2\tY\tR\tX\tY
                            \tE\tH\tN\tH
                            b2\tX\tG\tZ\tX
                            c3\tX\tU\tX\tU
                            c3\tB\tB\tT\tB
                            a1\tP\tG\tW\tG
                            \tF\tY\tU\tY
                            c3\tE\tY\tY\tY
                            a1\tE\tH\tB\tH
                            b2\tF\tO\tW\tF
                            a1\tP\tD\tX\tD
                            d4\tS\tB\tE\tB
                            d4\tU\tO\tJ\tO
                            c3\tH\tR\tU\tR
                            d4\tD\tR\tQ\tR
                            a1\tU\tL\tO\tL
                            \tJ\tG\tE\tG
                            d4\tJ\tR\tS\tR
                            """);
        });
    }

    @Test
    public void testSymbolSingleBranchAndNullOrElse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tanc AS (" +
                    "SELECT rnd_symbol('a1', 'b2', 'c3', 'd4', null) x," +
                    " rnd_char() a," +
                    " rnd_char() b," +
                    " rnd_char() c" +
                    " FROM long_sequence(20)" +
                    ")");
            String query = "SELECT x, a, b, c," +
                    " CASE x" +
                    " WHEN 'b2' THEN a" +
                    " WHEN null THEN 'Z'" +
                    " ELSE b" +
                    " END k" +
                    " FROM tanc";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ta\tb\tc\tk
                            a1\tT\tJ\tW\tJ
                            b2\tP\tS\tW\tP
                            b2\tY\tR\tX\tY
                            \tE\tH\tN\tZ
                            b2\tX\tG\tZ\tX
                            c3\tX\tU\tX\tU
                            c3\tB\tB\tT\tB
                            a1\tP\tG\tW\tG
                            \tF\tY\tU\tZ
                            c3\tE\tY\tY\tY
                            a1\tE\tH\tB\tH
                            b2\tF\tO\tW\tF
                            a1\tP\tD\tX\tD
                            d4\tS\tB\tE\tB
                            d4\tU\tO\tJ\tO
                            c3\tH\tR\tU\tR
                            d4\tD\tR\tQ\tR
                            a1\tU\tL\tO\tL
                            \tJ\tG\tE\tZ
                            d4\tJ\tR\tS\tR
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |  1 | └─Table Scan | tanc  |       1 |
                            ---------------------------------------
                            
                              0 - columns: [x, a, b, c, switch(x, 'b2', a, null, 'Z', b) AS k]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [x,a,b,c,case([a,'Z',b,x,switch(x,'b2',a,null,'Z',b)])]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: tanc
                            """);
        });
    }

    @Test
    public void testSymbolSingleBranchMissingKeyOrElse() throws Exception {
        // single-branch picker where the WHEN value doesn't exist in the symbol table;
        // resolvedKey becomes VALUE_NOT_FOUND (-2), which never matches any record key,
        // so every row falls through to else
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tanc (x SYMBOL, a CHAR, b CHAR)");
            execute("INSERT INTO tanc VALUES ('a1', 'A', 'B')," +
                    " ('b2', 'C', 'D')," +
                    " ('c3', 'E', 'F')");
            assertQuery("SELECT x, a, b," +
                    " CASE x" +
                    " WHEN 'zz' THEN a" +
                    " ELSE b" +
                    " END k" +
                    " FROM tanc")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ta\tb\tk
                            a1\tA\tB\tB
                            b2\tC\tD\tD
                            c3\tE\tF\tF
                            """);
        });
    }

    @Test
    public void testSymbolSingleBranchOrElse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tanc AS (" +
                    "SELECT rnd_symbol('a1', 'b2', 'c3', 'd4', null) x," +
                    " rnd_char() a," +
                    " rnd_char() b," +
                    " rnd_char() c" +
                    " FROM long_sequence(20)" +
                    ")");
            String query = "SELECT x, a, b, c," +
                    " CASE x" +
                    " WHEN 'b2' THEN a" +
                    " ELSE b" +
                    " END k" +
                    " FROM tanc";
            assertQuery(query)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ta\tb\tc\tk
                            a1\tT\tJ\tW\tJ
                            b2\tP\tS\tW\tP
                            b2\tY\tR\tX\tY
                            \tE\tH\tN\tH
                            b2\tX\tG\tZ\tX
                            c3\tX\tU\tX\tU
                            c3\tB\tB\tT\tB
                            a1\tP\tG\tW\tG
                            \tF\tY\tU\tY
                            c3\tE\tY\tY\tY
                            a1\tE\tH\tB\tH
                            b2\tF\tO\tW\tF
                            a1\tP\tD\tX\tD
                            d4\tS\tB\tE\tB
                            d4\tU\tO\tJ\tO
                            c3\tH\tR\tU\tR
                            d4\tD\tR\tQ\tR
                            a1\tU\tL\tO\tL
                            \tJ\tG\tE\tG
                            d4\tJ\tR\tS\tR
                            """);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Projection   |       |       1 |
                            |  1 | └─Table Scan | tanc  |       1 |
                            ---------------------------------------
                            
                              0 - columns: [x, a, b, c, switch(x, 'b2', a, b) AS k]
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [x,a,b,c,case([a,b,x,switch(x,'b2',a,b)])]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: tanc
                            """);
        });
    }

    @Test
    public void testTextWhenConstantOnNumericKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int i, x::date dt FROM long_sequence(2))");
            assertQuery("SELECT i, CASE i WHEN 'a' THEN 'a' WHEN '2' THEN 'two' END k FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            i\tk
                            1\t
                            2\ttwo
                            """);
            assertQuery("SELECT CASE dt WHEN 'abc' THEN 1 END FROM t")
                    .noLeakCheck()
                    .fails(20, "inconvertible value: `abc` [STRING -> DATE]");
            assertQuery("SELECT CASE dt WHEN '2020' THEN 1 WHEN 'abc'::varchar THEN 2 END FROM t")
                    .noLeakCheck()
                    .fails(44, "inconvertible value: `abc` [VARCHAR -> DATE]");
        });
    }

    @Test
    public void testTimestampDuplicateBranch() throws Exception {
        assertQuery("SELECT CASE ts WHEN '2020-01-01' THEN a WHEN '2020-01-02' THEN b WHEN '2020-01-01' THEN c END k FROM tanc")
                .ddl("CREATE TABLE tanc AS (" +
                        "SELECT timestamp_sequence('2020-01-01', 100000000) ts," +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " rnd_int() c" +
                        " FROM long_sequence(5)" +
                        ")")
                .fails(70, "duplicate branch");
    }

    @Test
    public void testTimestampKeyFromCharByteShort() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::timestamp ts, x::timestamp_ns tn FROM long_sequence(4))");
            assertQuery("""
                    SELECT ts, CASE ts WHEN '1' THEN 'one' WHEN 2::byte THEN 'two' WHEN 3::short THEN 'three' ELSE 'other' END k,
                        tn, CASE tn WHEN '1' THEN 'one' WHEN 2::byte THEN 'two' WHEN 3::short THEN 'three' ELSE 'other' END kn
                    FROM t""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts\tk\ttn\tkn
                            1970-01-01T00:00:00.000001Z\tone\t1970-01-01T00:00:00.000000001Z\tone
                            1970-01-01T00:00:00.000002Z\ttwo\t1970-01-01T00:00:00.000000002Z\ttwo
                            1970-01-01T00:00:00.000003Z\tthree\t1970-01-01T00:00:00.000000003Z\tthree
                            1970-01-01T00:00:00.000004Z\tother\t1970-01-01T00:00:00.000000004Z\tother
                            """);
            assertQuery("SELECT CASE ts WHEN 'a' THEN 1 ELSE 0 END k FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k
                            0
                            0
                            0
                            0
                            """);
        });
    }

    @Test
    public void testTimestampOrElse() throws Exception {
        assertQuery("""
                select\s
                    x,
                    a,
                    b,
                    c,
                    case x
                        when cast('1970-01-01T00:00:00.500Z' as date) then a
                        when cast('1970-01-01T00:48:12.010Z' as date) then c
                        when cast('1970-01-01T00:00:01.900Z' as date) then 'Z'
                        else b
                    end k
                from tanc""")
                .ddl("create table tanc as (" +
                        "select timestamp_sequence(0, 100000L) x," +
                        " rnd_char() a," +
                        " rnd_char() b," +
                        " rnd_char() c" +
                        " from long_sequence(20)" +
                        ")")
                .expectSize()
                .returns("""
                        x\ta\tb\tc\tk
                        1970-01-01T00:00:00.000000Z\tV\tT\tJ\tT
                        1970-01-01T00:00:00.100000Z\tW\tC\tP\tC
                        1970-01-01T00:00:00.200000Z\tS\tW\tH\tW
                        1970-01-01T00:00:00.300000Z\tY\tR\tX\tR
                        1970-01-01T00:00:00.400000Z\tP\tE\tH\tE
                        1970-01-01T00:00:00.500000Z\tN\tR\tX\tN
                        1970-01-01T00:00:00.600000Z\tG\tZ\tS\tZ
                        1970-01-01T00:00:00.700000Z\tX\tU\tX\tU
                        1970-01-01T00:00:00.800000Z\tI\tB\tB\tB
                        1970-01-01T00:00:00.900000Z\tT\tG\tP\tG
                        1970-01-01T00:00:01.000000Z\tG\tW\tF\tW
                        1970-01-01T00:00:01.100000Z\tF\tY\tU\tY
                        1970-01-01T00:00:01.200000Z\tD\tE\tY\tE
                        1970-01-01T00:00:01.300000Z\tY\tQ\tE\tQ
                        1970-01-01T00:00:01.400000Z\tH\tB\tH\tB
                        1970-01-01T00:00:01.500000Z\tF\tO\tW\tO
                        1970-01-01T00:00:01.600000Z\tL\tP\tD\tP
                        1970-01-01T00:00:01.700000Z\tX\tY\tS\tY
                        1970-01-01T00:00:01.800000Z\tB\tE\tO\tE
                        1970-01-01T00:00:01.900000Z\tU\tO\tJ\tZ
                        """);
    }

    @Test
    public void testTemporalKeyReadsWhenTextAsEquality() throws Exception {
        // a WHEN text matches the rows = matches it with: every key reads an epoch number in its own unit, a zone name,
        // a year, an ISO week and a fraction, and an instant between two key values matches neither
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (d DATE, t TIMESTAMP, tn TIMESTAMP_NS, v INT)");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-10T00:00:00.000Z', '2024-01-10T00:00:00.000000Z', '2024-01-10T00:00:00.000000000Z', 1),
                        ('2024-01-02T00:00:00.000Z', '2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000000Z', 2),
                        ('2024-01-01T00:00:00.000Z', '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000000Z', 3),
                        ('2024-01-02T00:00:00.001Z', '2024-01-02T00:00:00.001000Z', '2024-01-02T00:00:00.001000000Z', 4),
                        (NULL, NULL, NULL, 5)
                    """);
            // {the text over d, t and tn, the row it matches}
            final String[][] implicitTexts = {
                    {"'1704844800000'", "'1704844800000000'", "'1704844800000000000'", "1"},
                    {"'1704844800000'::VARCHAR", "'1704844800000000'::VARCHAR", "'1704844800000000000'::SYMBOL", "1"},
                    {"'2024-01-02 UTC'", "'2024-01-02 UTC'::SYMBOL", "'2024-01-02 UTC'::VARCHAR", "2"},
                    {"'2024-01-02 Europe/Berlin'", "'2024-01-02 Europe/Berlin'", "'2024-01-02 Europe/Berlin'", ""}
            };
            final String[][] texts = {
                    {"'2024-W01-2'", "2"}, {"'2024'", "3"}, {"'2024-01-02T00:00:00.0005Z'", ""}, {"'2024-01-02T00:00:00.001000000Z'", "4"},
                    {"'2024-01-02T00:00:00.001+00:00'::VARCHAR", "4"}, {"'2024-01-02T01:00:00.001+01:00'::SYMBOL", "4"}, {"NULL::STRING", "5"}
            };
            for (String key : new String[]{"d", "t", "tn"}) {
                for (String[] text : texts) {
                    assertWhenTextMatches(key, text[0], text[1]);
                }
            }
            final String[] keys = {"d", "t", "tn"};
            for (String[] text : implicitTexts) {
                for (int i = 0; i < keys.length; i++) {
                    assertWhenTextMatches(keys[i], text[i], text[3]);
                }
            }
            assertQuery("SELECT CASE d WHEN '2024-01-10' THEN 1 WHEN 'abc' THEN 2 END k FROM t")
                    .noLeakCheck()
                    .fails(44, "inconvertible value: `abc` [STRING -> DATE]");
        });
    }

    @Test
    public void testTimestampTextConstants() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tanc AS (SELECT timestamp_sequence('2020-01-01', 100_000_000) ts, x FROM long_sequence(3))");
            assertQuery("SELECT ts, CASE ts WHEN '2020-01-01' THEN 'a' WHEN '2020-01-01T00:01:40' THEN 'b' WHEN '2020-01-01T00:00:00.000000001Z' THEN 'c' END k FROM tanc")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts\tk
                            2020-01-01T00:00:00.000000Z\ta
                            2020-01-01T00:01:40.000000Z\tb
                            2020-01-01T00:03:20.000000Z\t
                            """);
            assertQuery("SELECT CASE ts WHEN 'abc' THEN 1 END k FROM tanc")
                    .noLeakCheck()
                    .fails(20, "inconvertible value: `abc` [STRING -> TIMESTAMP]");
            assertQuery("SELECT CASE ts WHEN 'abc' THEN 1 ELSE 0 END k FROM tanc")
                    .noLeakCheck()
                    .fails(20, "inconvertible value: `abc` [STRING -> TIMESTAMP]");
            assertQuery("SELECT CASE ts WHEN NULL::string THEN 1 ELSE 0 END k FROM tanc")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k
                            0
                            0
                            0
                            """);
            assertQuery("SELECT CASE ts::timestamp_ns WHEN '2020-01-01' THEN 1 WHEN 'abc' THEN 2 END k FROM tanc")
                    .noLeakCheck()
                    .fails(59, "inconvertible value: `abc` [STRING -> TIMESTAMP_NS]");
            assertQuery("SELECT CASE ts WHEN 'abc'::varchar THEN 1 END k FROM tanc")
                    .noLeakCheck()
                    .fails(25, "inconvertible value: `abc` [VARCHAR -> TIMESTAMP]");
        });
    }

    @Test
    public void testTimestampSymbolBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts_ns TIMESTAMP_NS, ts TIMESTAMP)");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00.000000000Z', '2024-01-01T00:00:00.000000Z'),
                        ('1970-01-01T00:00:01.000000000Z', '1970-01-01T00:00:01.000000Z'),
                        ('1970-01-01T00:16:40.000000000Z', '1970-01-01T00:16:40.000000Z')
                    """);

            assertQuery("SELECT CASE ts_ns WHEN '2024-01-01'::symbol THEN 1 END k FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k
                            1
                            null
                            null
                            """);

            assertQuery("SELECT CASE ts_ns WHEN '1970-01-01T00:00:01'::symbol THEN 1 WHEN '1970-01-01T00:16:40'::timestamp_ns THEN 2 ELSE 0 END k FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k
                            0
                            1
                            2
                            """);

            assertQuery("SELECT CASE ts WHEN '2024-01-01'::symbol THEN 1 ELSE 0 END k FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k
                            1
                            0
                            0
                            """);

            assertQuery("SELECT CASE ts_ns WHEN '1970-01-01T00:00:01'::symbol THEN 1 WHEN '1970-01-01T00:00:01'::timestamp_ns THEN 2 END k FROM t")
                    .noLeakCheck()
                    .fails(86, "duplicate branch");
            assertQuery("SELECT CASE ts WHEN '2024-01-01'::symbol THEN 1 WHEN '2024-01-01'::timestamp THEN 2 END k FROM t")
                    .noLeakCheck()
                    .fails(65, "duplicate branch");
            assertQuery("SELECT CASE ts WHEN '2024-01-01'::timestamp THEN 1 WHEN '2024-01-01'::symbol THEN 2 END k FROM t")
                    .noLeakCheck()
                    .fails(68, "duplicate branch");
        });
    }

    @Test
    public void testTooFewArguments() throws Exception {
        // switch() takes the operand and then a key and its value, or the ELSE value. CASE requires
        // a WHEN, but a direct call can leave it out.
        assertMemoryLeak(() -> {
            for (String args : new String[]{"", "1", "x", "null"}) {
                assertQuery("SELECT switch(" + args + ") FROM long_sequence(1)")
                        .noLeakCheck()
                        .fails(7, "switch requires at least 2 arguments");
            }
            assertQuery("SELECT switch(x, 5) FROM long_sequence(1)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            switch
                            5
                            """);
            // the function parser builds switch() without the binder, and reports the same
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String args : new String[]{"", "1"}) {
                    try {
                        parseFunction(compiler, "switch(" + args + ")", new GenericRecordMetadata()).close();
                        Assert.fail("switch(" + args + ")");
                    } catch (SqlException e) {
                        Assert.assertEquals(0, e.getPosition());
                        TestUtils.assertContains(e.getFlyweightMessage(), "switch requires at least 2 arguments");
                    }
                }
            }
        });
    }

    @Test
    public void testUuidKeyMatchesAsEquals() throws Exception {
        // A UUID, or text that '=' parses as one; text that is no UUID equals no value, as with '='.
        // Row 5 differs from the first key in the high long only.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, u UUID)");
            execute("""
                    INSERT INTO t VALUES
                      (1, '11111111-1111-1111-1111-111111111111'),
                      (2, '22222222-2222-2222-2222-222222222222'),
                      (3, '33333333-3333-3333-3333-333333333333'),
                      (4, NULL),
                      (5, '44444444-4444-4444-1111-111111111111')""");
            assertQuery("""
                    SELECT x, CASE u WHEN '11111111-1111-1111-1111-111111111111'::uuid THEN 'uuid'
                        WHEN '22222222-2222-2222-2222-222222222222' THEN 'string'
                        WHEN '33333333-3333-3333-3333-333333333333'::varchar THEN 'varchar'
                        WHEN 'not a uuid' THEN 'invalid' WHEN 'a' THEN 'char' WHEN NULL THEN 'null' ELSE 'other' END k,
                        u = 'not a uuid' eq
                    FROM t""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tk\teq
                            1\tuuid\tfalse
                            2\tstring\tfalse
                            3\tvarchar\tfalse
                            4\tnull\tfalse
                            5\tother\tfalse
                            """);
            // the searched form of CASE turns into switch() too
            assertQuery("""
                    SELECT x, CASE WHEN u = '11111111-1111-1111-1111-111111111111' THEN 'one'
                        WHEN u = 'not a uuid' THEN 'invalid' ELSE 'other' END k
                    FROM t""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tk
                            1\tone
                            2\tother
                            3\tother
                            4\tother
                            5\tother
                            """);
            // a NULL of a text type matches NULL, as with '='
            for (String key : new String[]{"NULL::string", "NULL::varchar", "NULL::char", "NULL::symbol"}) {
                assertQuery("SELECT x, CASE u WHEN '11111111-1111-1111-1111-111111111111' THEN 'one' WHEN " + key + " THEN 'null' ELSE 'other' END k,"
                        + " u = " + key + " eq FROM t WHERE x < 5")
                        .noLeakCheck()
                        .returns("""
                                x\tk\teq
                                1\tone\tfalse
                                2\tother\tfalse
                                3\tother\tfalse
                                4\tnull\ttrue
                                """);
            }
        });
    }

    @Test
    public void testVolatileColumnKeyWithEqualityConstant() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT z, CASE z WHEN 1 THEN 1 WHEN 2 THEN 2 WHEN 1.5 THEN 3 ELSE 999 END k, CASE WHEN z = 1 THEN 1 WHEN z = 1.5 THEN 3 WHEN z = 2 THEN 2 ELSE 999 END s
                        FROM (SELECT rnd_int(1, 2, 0) z FROM long_sequence(1_000))
                    )""");
            assertQuery("SELECT count(*) total, count_distinct(z) keys, sum(CASE WHEN k = z AND s = z THEN 1 ELSE 0 END) matched FROM t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            total\tkeys\tmatched
                            1000\t2\t1000
                            """);
            assertQuery("""
                    SELECT count(*) FROM (
                        SELECT CASE z WHEN 1 THEN 1 WHEN 2 THEN 2 WHEN 1.5 THEN 3 ELSE 999 END k
                        FROM (SELECT rnd_int(1, 2, 0) z FROM long_sequence(1_000))
                    ) WHERE k = 999""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testFoldConstantSwitchWithDiscardedColumnBranchesUnderFilterPushdown() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_fold_switch (
                        lk LONG,
                        vk VARCHAR,
                        c5 BOOLEAN,
                        c6 VARCHAR,
                        c10 INT,
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                    """);
            execute("""
                    INSERT INTO t_fold_switch VALUES
                        (1, 'a', true, '0x02', 10, '2024-01-01T00:00:00.000000Z'),
                        (2, NULL, false, '0x03', 20, '2024-01-01T00:15:00.000000Z'),
                        (3, 'b', true, '0x02', NULL, '2024-01-01T00:30:00.000000Z')
                    """);

            // Exact fuzz regression shape: FilterPushdown substitutes (c5 IS NULL) -> false into a constant
            // DECIMAL(2,2) SWITCH whose unreachable WHEN -2 branch still references table columns c6 and c10.
            assertQuery("""
                    SELECT max(abs((CASE WHEN r1 IS NULL THEN NULL END)::DOUBLE)) AS agg_a, r10 AS ts_a
                    FROM (
                        SELECT lk AS r0, vk AS r1, (c5 IS NULL) AS r5, c6 AS r6, (c10 IS NULL) AS r9, ts AS r10
                        FROM t_fold_switch
                    )
                    WHERE (r9 IS NOT NULL
                        AND CASE cast((608861 % 1) AS DECIMAL(2, 2))
                            WHEN -2 THEN CASE cast(r6 AS LONG256) WHEN 0x02 THEN r9 ELSE r9 END
                            WHEN 0 THEN r5
                        END != false)
                    SAMPLE BY 15m ALIGN TO FIRST OBSERVATION
                    ORDER BY 2
                    """)
                    .noLeakCheck()
                    .timestamp("ts_a")
                    .returns("agg_a\tts_a\n");

            // Matching predicate (evaluates to true after folding the constant SWITCH to false).
            assertQuery("""
                    SELECT r0, r10
                    FROM (
                        SELECT lk AS r0, (c5 IS NULL) AS r5, c6 AS r6, (c10 IS NULL) AS r9, ts AS r10
                        FROM t_fold_switch
                    )
                    WHERE CASE cast((608861 % 1) AS DECIMAL(2, 2))
                            WHEN -2 THEN CASE cast(r6 AS LONG256) WHEN 0x02 THEN r9 ELSE r9 END
                            WHEN 0 THEN r5
                        END = false
                    ORDER BY r0
                    """)
                    .noLeakCheck()
                    .returns("""
                            r0\tr10
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-01T00:15:00.000000Z
                            3\t2024-01-01T00:30:00.000000Z
                            """);

            // BOOLEAN SWITCH with discarded ELSE branch referencing columns and ARRAY SWITCH with discarded
            // mismatched-dimension WHEN branch referencing columns, both folded under FilterPushdown.
            assertQuery("""
                    SELECT r0
                    FROM (
                        SELECT lk AS r0, (c5 IS NULL) AS r5, (c10 IS NULL) AS r9
                        FROM t_fold_switch
                    )
                    WHERE CASE true WHEN true THEN r5 WHEN false THEN true ELSE r9 END = false
                        AND CASE ARRAY[1.0] WHEN ARRAY[[1.0]] THEN r9 WHEN ARRAY[1.0] THEN r5 END = false
                    ORDER BY r0
                    """)
                    .noLeakCheck()
                    .returns("""
                            r0
                            1
                            2
                            3
                            """);
            // Nested constant CASE returning an array with a discarded column branch must still fold as a constant
            // WHEN key both in a correlated scalar subquery and under FilterPushdown empty-schema folding.
            execute("CREATE TABLE t_fold_arr (id INT, arr2d DOUBLE[][])");
            execute("INSERT INTO t_fold_arr VALUES (1, ARRAY[[1.0]]), (2, ARRAY[[2.0]])");
            assertQuery("""
                    SELECT id
                    FROM t_fold_arr t
                    WHERE (
                        SELECT max(
                            CASE ARRAY[1.0]
                                WHEN (CASE true WHEN true THEN ARRAY[[1.0]] WHEN false THEN ARRAY[[2.0]] ELSE t.arr2d END) THEN 1
                                WHEN ARRAY[1.0] THEN 2
                            END
                        )
                        FROM long_sequence(1)
                    ) = 2
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id
                            1
                            2
                            """);
            assertQuery("""
                    SELECT id
                    FROM t_fold_arr t
                    WHERE (
                        CASE ARRAY[1.0]
                            WHEN (CASE true WHEN true THEN ARRAY[[1.0]] WHEN false THEN ARRAY[[2.0]] ELSE t.arr2d END) THEN 1
                            WHEN ARRAY[1.0] THEN 2
                        END
                    ) = 2
                    ORDER BY id
                    """)
                    .noLeakCheck()
                    .returns("""
                            id
                            1
                            2
                            """);
        });
    }

    @Test
    public void testVolatileKeyWithEqualityConstant() throws Exception {
        assertQuery("SELECT count(*) FROM (SELECT switch(rnd_int(1, 2, 0), 1, 1, 2, 2, 1.5, 3, 999) z FROM long_sequence(1_000)) WHERE z = 999")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        count
                        0
                        """);
    }

    private static void assertSwitchFails(SqlCompiler compiler, String expression, RecordMetadata metadata, int position, String message) {
        try {
            parseFunction(compiler, expression, metadata).close();
            Assert.fail(expression);
        } catch (SqlException | CairoException e) {
            Assert.assertEquals(expression, position, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    // an integer key as an INT or LONG literal, a fractional one as a DECIMAL literal
    private static String decimalKeyLiteral(BigDecimal key) {
        return key.scale() == 0 ? key.toPlainString() : key.toPlainString() + "m";
    }

    private static DirectArray doubleArray(double... values) {
        final DirectArray array = new DirectArray();
        array.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
        array.setDimLen(0, values.length);
        array.applyShape();
        final MemoryA mem = array.startMemoryA();
        for (double value : values) {
            mem.putDouble(value);
        }
        return array;
    }

    private static Function parseFunction(SqlCompiler compiler, String expression, RecordMetadata metadata) throws SqlException {
        return new FunctionParser(configuration, engine.getFunctionFactoryCache())
                .parseFunction(compiler.testParseExpression(expression, QueryModel.FACTORY.newInstance()), metadata, sqlExecutionContext);
    }

    private void assertWhenTextMatches(String key, String text, String matchedRows) throws Exception {
        final StringBuilder expected = new StringBuilder("v\tk\te\n");
        for (int v = 1; v <= 5; v++) {
            final String match = matchedRows.contains(String.valueOf(v)) ? "1" : "0";
            expected.append(v).append('\t').append(match).append('\t').append(match).append('\n');
        }
        assertQuery("SELECT v, CASE " + key + " WHEN " + text + " THEN 1 ELSE 0 END k, CASE WHEN " + key + " = " + text + " THEN 1 ELSE 0 END e FROM t")
                .noLeakCheck()
                .expectSize()
                .returns(expected.toString());
    }

}
