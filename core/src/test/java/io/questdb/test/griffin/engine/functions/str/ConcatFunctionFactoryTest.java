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

package io.questdb.test.griffin.engine.functions.str;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.CreateTableTestUtils;
import io.questdb.test.tools.BindVarTuple;
import org.junit.Test;

public class ConcatFunctionFactoryTest extends AbstractCairoTest {
    @Test
    public void testAllTypesWithTimestampMicros() throws Exception {
        testAllTypes(ColumnType.TIMESTAMP_MICRO);
    }

    @Test
    public void testAllTypesWithTimestampNanos() throws Exception {
        testAllTypes(ColumnType.TIMESTAMP_NANO);
    }

    @Test
    public void testBindVarMixed() throws Exception {
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "mixed",
                """
                        concat
                        hihiA10hohohoABC77
                        """,
                bindVariableService -> {
                    bindVariableService.setChar(0, 'A');
                    bindVariableService.setStr(1, "hohoho");
                    bindVariableService.setVarchar(2, new Utf8String("ABC77"));
                }
        ));

        assertQuery("select concat('hihi', null, $1, 10, $2, $3)").expectSize().assertBinds(cases);
    }

    @Test
    public void testBindVarTypeChange() throws Exception {
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "all varchar",
                """
                        concat
                        1hopparea51
                        """,
                bindVariableService -> {
                    bindVariableService.setVarchar(0, new Utf8String("1"));
                    bindVariableService.setVarchar(1, new Utf8String("hopp"));
                    bindVariableService.setVarchar(2, new Utf8String("area51"));
                }
        ));

        cases.add(BindVarTuple.ok(
                "type change",
                """
                        concat
                        AhohohoABC77
                        """,
                bindVariableService -> {
                    bindVariableService.setChar(0, 'A');
                    bindVariableService.setStr(1, "hohoho");
                    bindVariableService.setVarchar(2, new Utf8String("ABC77"));
                }
        ));

        assertQuery("select concat($1, $2, $3)").expectSize().assertBinds(cases);
    }

    @Test
    public void testColumn() throws Exception {
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok(
                "column",
                """
                        concat
                        hihi2A10hohohoABC77
                        hihi3A10hohohoABC77
                        hihi4A10hohohoABC77
                        hihi5A10hohohoABC77
                        hihi6A10hohohoABC77
                        """,
                bindVariableService -> {
                    bindVariableService.setChar(0, 'A');
                    bindVariableService.setStr(1, "hohoho");
                    bindVariableService.setVarchar(2, new Utf8String("ABC77"));
                }
        ));

        assertQuery("select concat('hihi', a::int + 1, $1, 10, $2, $3) from test")
                .ddl("create table test as (select cast(x as varchar) a, timestamp_sequence(0, 1000000) ts from long_sequence(5))")
                .expectSize()
                .assertBinds(cases);
    }

    @Test
    public void testConstantChainAgreesWithLiteralForm() throws Exception {
        // SqlParser.rewriteConcat turns every '||' OPERATION node into a concat() FUNCTION node,
        // and addConcatArgs folds a nested concat into its parent's argument list, so the column
        // spelling and the all-literal one both reach FunctionParser as one flat concat(...) call.
        // reassociateConstants regroups neither: it regroups only a binary OPERATION pair. concat
        // renders each operand through that operand's own type adapter, so the two spellings must
        // emit the same characters. Every constant shape below carries a guard that closes the
        // regroup for the arithmetic operators - a quoted numeric-looking literal, an integer
        // literal that can wrap onto a NULL sentinel, and a floating-point / DECIMAL literal whose
        // fold can round. None of those guards has any say over what a '||' chain compiles to.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a VARCHAR)");
            execute("INSERT INTO t VALUES ('x')");

            assertQuery("SELECT 'x' || '02' || '4' AS v").noLeakCheck().expectSize().returns("v\nx024\n");
            assertQuery("SELECT a || '02' || '4' AS v FROM t").noLeakCheck().expectSize().returns("v\nx024\n");

            assertQuery("SELECT 'x' || 2_147_483_647 || 1 AS v").noLeakCheck().expectSize().returns("v\nx21474836471\n");
            assertQuery("SELECT a || 2_147_483_647 || 1 AS v FROM t").noLeakCheck().expectSize().returns("v\nx21474836471\n");

            assertQuery("SELECT 'x' || 1.5 || 2.5 AS v").noLeakCheck().expectSize().returns("v\nx1.52.5\n");
            assertQuery("SELECT a || 1.5 || 2.5 AS v FROM t").noLeakCheck().expectSize().returns("v\nx1.52.5\n");

            assertQuery("SELECT 'x' || 1.5m || 2.5m AS v").noLeakCheck().expectSize().returns("v\nx1.52.5\n");
            assertQuery("SELECT a || 1.5m || 2.5m AS v FROM t").noLeakCheck().expectSize().returns("v\nx1.52.5\n");

            // The right-nested spelling flattens the same way, into concat('02', '4', a).
            assertQuery("SELECT '02' || ('4' || a) AS v FROM t").noLeakCheck().expectSize().returns("v\n024x\n");
        });
    }

    @Test
    public void testCursor() throws Exception {
        assertQuery("select concat('hehe', select max(a) from test), concat('hoho', 'haha')")
                .ddl("create table test as (select cast(x as varchar) a, timestamp_sequence(0, 1000000) ts from long_sequence(100))")
                .fails(22, "unsupported type: CURSOR");
    }

    @Test
    public void testDecimals() throws Exception {
        CreateTableTestUtils.createDecimalsTable(engine, PartitionBy.NONE, ColumnType.TIMESTAMP_MICRO);

        execute(
                "insert into decimals values" +
                        "(null, null, null, null, null, null, now())," +
                        "(1.2m, 34.56m, 789.012m, 3456.7891m, 23456.78901m, 234567.890123m, now())"
        );

        assertQuery("select concat(dec8, dec16, dec32, dec64, dec128, dec256) from decimals")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        concat
                        nullnullnullnullnullnull
                        1.234.56789.0123456.789123456.78901234567.890123
                        """);
    }

    @Test
    public void testNoArgs() throws Exception {
        assertQuery("select concat();")
                .fails(7, "no arguments provided");
    }

    @Test
    public void testNull() throws Exception {
        assertQuery("select concat('foo', null, 1.2)")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        concat
                        foo1.2
                        """);
    }

    @Test
    public void testNullChar() throws Exception {
        // A null CHAR is the null char (0). Concatenating it used to append a NUL byte, so
        // concat(null::char, 'x') returned a two-char string starting with '\0'. A null CHAR
        // now contributes nothing, like a null string.
        assertMemoryLeak(() -> {
            // constant folding path
            assertQuery("select concat(null::char, 'x') r, length(concat(null::char, 'x')) len, null::char || 'x' r2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            r\tlen\tr2
                            x\t1\tx
                            """);

            // runtime path: a CHAR column holding null
            execute("create table c as (select cast(null as char) ch from long_sequence(1))");
            assertQuery("select concat(ch, 'x') r, length(concat(ch, 'x')) len from c")
                    .expectSize()
                    .returns("""
                            r\tlen
                            x\t1
                            """);
        });
    }

    @Test
    public void testNullStr() throws Exception {
        assertQuery("select concat(sym, str, v) from x")
                .ddl("create table x as (select rnd_symbol(null) sym, rnd_str(null) str, rnd_varchar(null) v from long_sequence(1))")
                .expectSize()
                .returns("""
                        concat
                        
                        """);
    }

    @Test
    public void testOrderedProjectionEvaluatesStatefulArgumentOnce() throws Exception {
        assertQuery("SELECT x, concat(timestamp_sequence(0, 1), '') c FROM long_sequence(3) ORDER BY x DESC")
                .expectSize()
                .returns("""
                        x\tc
                        3\t1970-01-01T00:00:00.000002Z
                        2\t1970-01-01T00:00:00.000001Z
                        1\t1970-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testPipeWithSingleArgConcat() throws Exception {
        // SqlParser.rewriteConcat folds a nested concat() into the parent '||' node's argument
        // list. A concat() call with fewer than three arguments carries them in rhs/lhs rather
        // than in args, and the single-argument form leaves lhs null. Folding that null into the
        // parent's args used to survive parsing and only blow up much later, as a bare NPE during
        // optimisation.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a VARCHAR)");
            execute("INSERT INTO t VALUES ('x')");

            // single-argument concat() on either side of '||'
            assertQuery("SELECT 'x' || concat('y') AS v").noLeakCheck().expectSize().returns("v\nxy\n");
            assertQuery("SELECT concat('y') || 'x' AS v").noLeakCheck().expectSize().returns("v\nyx\n");
            assertQuery("SELECT 'x' || concat('y') || 'z' AS v").noLeakCheck().expectSize().returns("v\nxyz\n");
            assertQuery("SELECT 'w' || concat(concat('y')) || 'z' AS v").noLeakCheck().expectSize().returns("v\nwyz\n");

            // and with a column operand, which takes the non-constant code path
            assertQuery("SELECT a || concat('y') AS v FROM t").noLeakCheck().expectSize().returns("v\nxy\n");
            assertQuery("SELECT concat(a) || 'y' AS v FROM t").noLeakCheck().expectSize().returns("v\nxy\n");

            // the two-argument form the fold already handled stays flattened
            assertQuery("SELECT 'x' || concat('y', 'z') AS v").noLeakCheck().expectSize().returns("v\nxyz\n");
        });
    }

    @Test
    public void testPipeWithZeroArgConcat() throws Exception {
        // A zero-argument concat() has neither rhs nor lhs, so rewriteConcat leaves it alone
        // instead of folding an empty operand list into the parent. FunctionParser then rejects
        // it at its own position, the same way a bare concat() is rejected.
        assertQuery("SELECT 'x' || concat()").fails(14, "no arguments provided");
    }

    private void testAllTypes(int timestampType) throws Exception {
        assertMemoryLeak(() -> {
            CreateTableTestUtils.createAllTableWithNewTypes(engine, PartitionBy.NONE, timestampType);

            execute(
                    "insert into all2 select * from (" +
                            "select" +
                            " rnd_int()," +
                            " rnd_short()," +
                            " rnd_byte()," +
                            " rnd_double()," +
                            " rnd_float()," +
                            " rnd_long()," +
                            " rnd_str(2,3,0)," +
                            " rnd_symbol('A','D')," +
                            " rnd_boolean()," +
                            " rnd_bin()," +
                            " rnd_date()," +
                            " rnd_long256()," +
                            " rnd_char()," +
                            " rnd_uuid4()," +
                            " rnd_ipv4()," +
                            " rnd_varchar(2,3,0)," +
                            " timestamp_sequence(0L, 10L) ts from long_sequence(10)) timestamp(ts)"
            );
            if (ColumnType.isTimestampMicro(timestampType)) {
                assertQuery("select concat(int, '/', short, '/', byte, '/', double, '/', float, '/', long, '/', str, '/', sym, '/', bool, '/', bin, '/', date, '/', long256, '/', chr, '/', uuid, '/', ipv4, '/', varchar, '/', timestamp) from all2 order by 1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                concat
                                -1148479920/24814/27/0.12966659791573354/0.28455776/-7611843578141082998/YR/A/false/[]/2827518/0x63eb3740c80f661e9c8afa23e6ca6ca17c1b058af93c08086bafc47f4abcd93b/D/cec82869-edec-421b-8259-3f82b430328d/235.156.195.158/jF/1970-01-01T00:00:00.000000Z
                                -1309308188/10549/84/0.706473302224657/0.5913874/788901813531436389/LIG/A/false/[]/7841424/0x69e00a3e8d5fdfe360add80ba563dff19c7a8bc4087de26d94ccc98dfff078f4/M/34570a2b-ee44-4735-92c3-95ffb8982d58/128.124.238.97/ŗ\uDB47\uDD9C\uDA96\uDF8F/1970-01-01T00:00:00.000050Z
                                -1383560599/-31176/33/0.3679848625908545/0.82312495/5398991075259361292/VL/D/true/[]/5276379/0x2accfc7ab9ae2e0b5825a545d3d3e2bdd095456a4d3d5993fdb12ef0d2c74218/O/3c84de8f-7bd9-435d-abaf-9eca859915f5/130.88.42.208/ Ԡ阷/1970-01-01T00:00:00.000030Z
                                -1587018368/29923/36/0.30028279396280155/0.6721404/-1905597357123382478/HGZ/D/true/[]/1053841/0x568a2ffdcaf345a26a44a113d18bd82a6784e4a783247d88546c26b247358a54/Z/35974aa0-62e3-44d4-8289-60f4997837e7/77.235.175.98/\uDA50\uDCC4^/1970-01-01T00:00:00.000060Z
                                1124960428/-21502/126/0.933609514582851/0.5475429/5917909491180292756/MX/A/false/[]/2900504/0x5a6e970fb8b80abcc4129ae493cc6076935c8f50476768716ce7a5e0d217d9fe/G/455b1f46-fe7f-40cd-a337-f7e6b82ebc24/178.94.169.19/&{/1970-01-01T00:00:00.000080Z
                                1278547815/17250/108/0.7340656260730631/0.05024612/-8371487291073160693/UO/A/true/[]/6158348/0x84a7624f383eb28be6924ee0e0eb76eac0e2f557a78a4b4e460f10d774f587ea/K/6c3493fc-b2d0-472d-a046-e5d137dd8f0f/226.138.190.179/ˣgX/1970-01-01T00:00:00.000040Z
                                1289699549/-12476/53/0.05133515566281188/0.34257197/-5701911565963471026/ZN/D/false/[]/4978635/0xb23ff8774a5db433b19ddb7ff5abcafec82c35a389f834dababcd0482f05618f/Q/46065f74-1cb0-4a85-9508-d3fad3f12f80/105.159.220.32/]>U/1970-01-01T00:00:00.000070Z
                                1965091786/-3598/47/0.0032519916115479885/0.21458226/1704407071711577912/VIH/D/true/[]/5579405/0x85e70b46349799fe49f783d5343dd7bc3d3fe1302cd3371137fccdabf181b5ad/U/30ec2498-d018-4fdd-a7bf-677cfe82f252/56.8.217.77/-?y/1970-01-01T00:00:00.000090Z
                                2085282008/-1379/44/0.12026122412833129/0.6761935/8325936937764905778/QU/D/true/[]/395663/0x30d46a3a4749c41d7a902c77fa1a889c51686790e59377ca68653a6cd896f81e/I/a5f80be4-b45b-4437-8929-90e1a29afcac/184.92.27.200/kV/1970-01-01T00:00:00.000010Z
                                532665695/-4874/54/0.7588175403454873/0.54067093/-8081265393416742311/YCT/A/false/[]/1179064/0xd25adf928386cdd2d992946a26184664ba453d761efcf9bb7ee6a03f4f930fa3/S/af44c40a-67ef-4e1c-9b3e-f21223ee8849/130.40.224.242/軦۽㒾/1970-01-01T00:00:00.000020Z
                                """);
            } else {
                assertQuery("select concat(int, '/', short, '/', byte, '/', double, '/', float, '/', long, '/', str, '/', sym, '/', bool, '/', bin, '/', date, '/', long256, '/', chr, '/', uuid, '/', ipv4, '/', varchar, '/', timestamp) from all2 order by 1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                concat
                                -1148479920/24814/27/0.12966659791573354/0.28455776/-7611843578141082998/YR/A/false/[]/2827518/0x63eb3740c80f661e9c8afa23e6ca6ca17c1b058af93c08086bafc47f4abcd93b/D/cec82869-edec-421b-8259-3f82b430328d/235.156.195.158/jF/1970-01-01T00:00:00.000000000Z
                                -1309308188/10549/84/0.706473302224657/0.5913874/788901813531436389/LIG/A/false/[]/7841424/0x69e00a3e8d5fdfe360add80ba563dff19c7a8bc4087de26d94ccc98dfff078f4/M/34570a2b-ee44-4735-92c3-95ffb8982d58/128.124.238.97/ŗ\uDB47\uDD9C\uDA96\uDF8F/1970-01-01T00:00:00.000050000Z
                                -1383560599/-31176/33/0.3679848625908545/0.82312495/5398991075259361292/VL/D/true/[]/5276379/0x2accfc7ab9ae2e0b5825a545d3d3e2bdd095456a4d3d5993fdb12ef0d2c74218/O/3c84de8f-7bd9-435d-abaf-9eca859915f5/130.88.42.208/ Ԡ阷/1970-01-01T00:00:00.000030000Z
                                -1587018368/29923/36/0.30028279396280155/0.6721404/-1905597357123382478/HGZ/D/true/[]/1053841/0x568a2ffdcaf345a26a44a113d18bd82a6784e4a783247d88546c26b247358a54/Z/35974aa0-62e3-44d4-8289-60f4997837e7/77.235.175.98/\uDA50\uDCC4^/1970-01-01T00:00:00.000060000Z
                                1124960428/-21502/126/0.933609514582851/0.5475429/5917909491180292756/MX/A/false/[]/2900504/0x5a6e970fb8b80abcc4129ae493cc6076935c8f50476768716ce7a5e0d217d9fe/G/455b1f46-fe7f-40cd-a337-f7e6b82ebc24/178.94.169.19/&{/1970-01-01T00:00:00.000080000Z
                                1278547815/17250/108/0.7340656260730631/0.05024612/-8371487291073160693/UO/A/true/[]/6158348/0x84a7624f383eb28be6924ee0e0eb76eac0e2f557a78a4b4e460f10d774f587ea/K/6c3493fc-b2d0-472d-a046-e5d137dd8f0f/226.138.190.179/ˣgX/1970-01-01T00:00:00.000040000Z
                                1289699549/-12476/53/0.05133515566281188/0.34257197/-5701911565963471026/ZN/D/false/[]/4978635/0xb23ff8774a5db433b19ddb7ff5abcafec82c35a389f834dababcd0482f05618f/Q/46065f74-1cb0-4a85-9508-d3fad3f12f80/105.159.220.32/]>U/1970-01-01T00:00:00.000070000Z
                                1965091786/-3598/47/0.0032519916115479885/0.21458226/1704407071711577912/VIH/D/true/[]/5579405/0x85e70b46349799fe49f783d5343dd7bc3d3fe1302cd3371137fccdabf181b5ad/U/30ec2498-d018-4fdd-a7bf-677cfe82f252/56.8.217.77/-?y/1970-01-01T00:00:00.000090000Z
                                2085282008/-1379/44/0.12026122412833129/0.6761935/8325936937764905778/QU/D/true/[]/395663/0x30d46a3a4749c41d7a902c77fa1a889c51686790e59377ca68653a6cd896f81e/I/a5f80be4-b45b-4437-8929-90e1a29afcac/184.92.27.200/kV/1970-01-01T00:00:00.000010000Z
                                532665695/-4874/54/0.7588175403454873/0.54067093/-8081265393416742311/YCT/A/false/[]/1179064/0xd25adf928386cdd2d992946a26184664ba453d761efcf9bb7ee6a03f4f930fa3/S/af44c40a-67ef-4e1c-9b3e-f21223ee8849/130.40.224.242/軦۽㒾/1970-01-01T00:00:00.000020000Z
                                """);
            }
        });
    }
}
