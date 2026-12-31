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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.LimitRecordCursorFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.groupby.DistinctRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortLimitedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.LimitedSizeSortedLightRecordCursorFactory;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TripAtCheckCircuitBreaker;
import org.junit.Assert;
import org.junit.Test;

public class LimitTest extends AbstractCairoTest {
    private static final String createTableDdl = "create table y as (" +
            "select" +
            " cast(x as int) i," +
            " rnd_symbol('msft','ibm', 'googl') sym2," +
            " round(rnd_double(0), 3) price," +
            " to_timestamp('2018-01', 'yyyy-MM') + x * 120000000 timestamp," +
            " rnd_boolean() b," +
            " rnd_str(1,1,2) c," +
            " rnd_double(2) d," +
            " rnd_float(2) e," +
            " rnd_short(10,1024) f," +
            " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
            " rnd_symbol(4,4,4,2) ik," +
            " rnd_long() j," +
            " timestamp_sequence(0, 1000000000) k," +
            " rnd_byte(2,50) l," +
            " rnd_bin(10, 20, 2) m," +
            " rnd_str(5,16,2) n" +
            " from long_sequence(30)" +
            ") timestamp(timestamp)";

    private static final String createTableDml = "insert into y select * from " +
            "(select" +
            " cast(x + 30 as int) i," +
            " rnd_symbol('msft','ibm', 'googl') sym2," +
            " round(rnd_double(0), 3) price," +
            " to_timestamp('2018-01', 'yyyy-MM') + (x + 30) * 120000000 timestamp," +
            " rnd_boolean() b," +
            " rnd_str('ABC', 'CDE', null, 'KZZ') c," +
            " rnd_double(2) d," +
            " rnd_float(2) e," +
            " rnd_short(10,1024) f," +
            " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
            " rnd_symbol(4,4,4,2) ik," +
            " rnd_long() j," +
            " timestamp_sequence(0, 1000000000) k," +
            " rnd_byte(2,50) l," +
            " rnd_bin(10, 20, 2) m," +
            " rnd_str(5,16,2) n" +
            " from long_sequence(30))";

    @Test
    public void testBottomRange() throws Exception {
        String expected = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                25\tmsft\t0.918\t2018-01-01T00:50:00.000000Z\tfalse\t\t0.32613652012030125\t0.33935094\t176\t2015-02-06T18:42:24.631Z\t\t-8352023907145286323\t1970-01-01T06:40:00.000000Z\t14\t00000000 6a 9b cd bb 2e 74 cd 44 54 13 3f ff\tIGENFEL
                26\tibm\t0.33\t2018-01-01T00:52:00.000000Z\tfalse\tM\t0.19823647700531244\tnull\t557\t2015-01-30T03:27:34.392Z\t\t5324839128380055812\t1970-01-01T06:56:40.000000Z\t25\t00000000 25 07 db 62 44 33 6e 00 8e 93 bd 27 42 f8 25 2a
                00000010 42 71 a3 7a\tDNZNLCNGZTOY
                27\tmsft\t0.673\t2018-01-01T00:54:00.000000Z\tfalse\tP\t0.527776712010911\t0.023669481\t517\t2015-05-20T07:51:29.675Z\tPEHN\t-7667438647671231061\t1970-01-01T07:13:20.000000Z\t22\t00000000 61 99 be 2d f5 30 78 6d 5a 3b\t
                28\tgoogl\t0.17300000000000001\t2018-01-01T00:56:00.000000Z\tfalse\tY\t0.991107083990332\t0.6699251\t324\t2015-03-27T18:25:29.970Z\t\t-4241819446186560308\t1970-01-01T07:30:00.000000Z\t35\t00000000 34 cd 15 35 bb a4 a3 c8 66 0c 40 71 ea 20\tTHMHZNVZHCNX
                """;

        String expected2 = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                55\tibm\t0.213\t2018-01-01T01:50:00.000000Z\tfalse\tKZZ\tnull\t0.037858427\t503\t2015-08-25T16:59:46.151Z\tKKUS\t8510474930626176160\t1970-01-01T06:40:00.000000Z\t13\t\t
                56\tmsft\t0.061\t2018-01-01T01:52:00.000000Z\ttrue\tCDE\t0.7792511437604662\t0.39658612\t341\t2015-03-04T08:18:06.265Z\tLVSY\t5320837171213814710\t1970-01-01T06:56:40.000000Z\t16\t\tJCUBBMQSRHLWSX
                57\tgoogl\t0.756\t2018-01-01T01:54:00.000000Z\tfalse\tKZZ\t0.8925723033175609\t0.9924997\t416\t2015-11-08T09:45:16.753Z\tLVSY\t7173713836788833462\t1970-01-01T07:13:20.000000Z\t29\t00000000 4d 0d d7 44 2d f1 57 ea aa 41 c5 55 ef 19 d9 0f
                00000010 61 2d\tEYDNMIOCCVV
                58\tibm\t0.445\t2018-01-01T01:56:00.000000Z\ttrue\tCDE\t0.7613115945849444\tnull\t118\t\tHGKR\t-5065534156372441821\t1970-01-01T07:30:00.000000Z\t4\t00000000 cd 98 7d ba 9d 68 2a 79 76 fc\tBGCKOSB
                """;

        String query = "select * from y limit -6,-2";
        testLimit(expected, expected2, query);
        assertQuery(query)
                .noLeakCheck()
                .withBatchPlan("""
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Limit        |       |       1 |
                        |  1 | └─Table Scan | y     |       1 |
                        ---------------------------------------
                        
                          0 - limit: -6, -2
                        
                        Note
                          - output ordered by timestamp
                        """)
                .assertsPlan("""
                        Limit left: -6 right: -2 skip-rows: 54 take-rows: 4
                            PageFrame
                                Row forward scan
                                Frame forward scan on: y
                        """);
    }

    @Test
    public void testBottomRangeNotEnoughRows() throws Exception {
        String expected = "i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn\n";

        String expected2 = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                28\tgoogl\t0.17300000000000001\t2018-01-01T00:56:00.000000Z\tfalse\tY\t0.991107083990332\t0.6699251\t324\t2015-03-27T18:25:29.970Z\t\t-4241819446186560308\t1970-01-01T07:30:00.000000Z\t35\t00000000 34 cd 15 35 bb a4 a3 c8 66 0c 40 71 ea 20\tTHMHZNVZHCNX
                29\tibm\t0.24\t2018-01-01T00:58:00.000000Z\tfalse\t\tnull\t0.55051345\t667\t2015-12-17T04:08:24.080Z\tPEHN\t-1549327479854558367\t1970-01-01T07:46:40.000000Z\t10\t00000000 03 5b 11 44 83 06 63 2b 58 3b 4b b7 e2 7f ab 6e
                00000010 23 03 dd\t
                """;

        String query = "select * from y limit -33,-31";
        testLimit(expected, expected2, query);
        assertQuery(query)
                .noLeakCheck()
                .withBatchPlan("""
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Limit        |       |       1 |
                        |  1 | └─Table Scan | y     |       1 |
                        ---------------------------------------
                        
                          0 - limit: -33, -31
                        
                        Note
                          - output ordered by timestamp
                        """)
                .assertsPlan("""
                        Limit left: -33 right: -31 skip-rows: 27 take-rows: 2
                            PageFrame
                                Row forward scan
                                Frame forward scan on: y
                        """);
    }

    @Test
    public void testBottomRangePartialRows() throws Exception {
        String expected = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                1\tmsft\t0.509\t2018-01-01T00:02:00.000000Z\tfalse\tU\t0.5243722859289777\t0.8072372\t365\t2015-05-02T19:30:57.935Z\t\t-4485747798769957016\t1970-01-01T00:00:00.000000Z\t19\t00000000 19 c4 95 94 36 53 49 b4 59 7e 3b 08 a1 1e\tYSBEOUOJSHRUEDRQ
                2\tgoogl\t0.423\t2018-01-01T00:04:00.000000Z\tfalse\tG\t0.5298405941762054\tnull\t493\t2015-04-09T11:42:28.332Z\tHYRX\t-8811278461560712840\t1970-01-01T00:16:40.000000Z\t29\t00000000 53 d0 fb 64 bb 1a d4 f0 2d 40 e2 4b b1 3e e3 f1\t
                """;

        String expected2 = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                26\tibm\t0.33\t2018-01-01T00:52:00.000000Z\tfalse\tM\t0.19823647700531244\tnull\t557\t2015-01-30T03:27:34.392Z\t\t5324839128380055812\t1970-01-01T06:56:40.000000Z\t25\t00000000 25 07 db 62 44 33 6e 00 8e 93 bd 27 42 f8 25 2a
                00000010 42 71 a3 7a\tDNZNLCNGZTOY
                27\tmsft\t0.673\t2018-01-01T00:54:00.000000Z\tfalse\tP\t0.527776712010911\t0.023669481\t517\t2015-05-20T07:51:29.675Z\tPEHN\t-7667438647671231061\t1970-01-01T07:13:20.000000Z\t22\t00000000 61 99 be 2d f5 30 78 6d 5a 3b\t
                28\tgoogl\t0.17300000000000001\t2018-01-01T00:56:00.000000Z\tfalse\tY\t0.991107083990332\t0.6699251\t324\t2015-03-27T18:25:29.970Z\t\t-4241819446186560308\t1970-01-01T07:30:00.000000Z\t35\t00000000 34 cd 15 35 bb a4 a3 c8 66 0c 40 71 ea 20\tTHMHZNVZHCNX
                29\tibm\t0.24\t2018-01-01T00:58:00.000000Z\tfalse\t\tnull\t0.55051345\t667\t2015-12-17T04:08:24.080Z\tPEHN\t-1549327479854558367\t1970-01-01T07:46:40.000000Z\t10\t00000000 03 5b 11 44 83 06 63 2b 58 3b 4b b7 e2 7f ab 6e
                00000010 23 03 dd\t
                30\tibm\t0.607\t2018-01-01T01:00:00.000000Z\ttrue\tF\t0.47808302567081573\t0.010880172\t998\t2015-04-30T21:40:32.732Z\tCPSW\t4654788096008024367\t1970-01-01T08:03:20.000000Z\t32\t\tJLKTRD
                31\tibm\t0.181\t2018-01-01T01:02:00.000000Z\tfalse\tCDE\t0.5455175324785665\t0.82485497\t905\t2015-03-02T13:31:56.918Z\tLVSY\t-4086246124104754347\t1970-01-01T00:00:00.000000Z\t26\t00000000 4b c0 d9 1c 71 cf 5a 8f 21 06 b2 3f\t
                32\tibm\t0.47300000000000003\t2018-01-01T01:04:00.000000Z\tfalse\tABC\t0.0396096812427591\t0.078288496\t42\t2015-05-21T22:28:44.644Z\tKKUS\t2296041148680180183\t1970-01-01T00:16:40.000000Z\t35\t\tSVCLLERSMKRZ
                """;

        String query = "select * from y limit -35,-28";
        testLimit(expected, expected2, query);
    }

    @Test
    public void testDefaultHi() throws Exception {
        String expected = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                1\tmsft\t0.509\t2018-01-01T00:02:00.000000Z\tfalse\tU\t0.5243722859289777\t0.8072372\t365\t2015-05-02T19:30:57.935Z\t\t-4485747798769957016\t1970-01-01T00:00:00.000000Z\t19\t00000000 19 c4 95 94 36 53 49 b4 59 7e 3b 08 a1 1e\tYSBEOUOJSHRUEDRQ
                2\tgoogl\t0.423\t2018-01-01T00:04:00.000000Z\tfalse\tG\t0.5298405941762054\tnull\t493\t2015-04-09T11:42:28.332Z\tHYRX\t-8811278461560712840\t1970-01-01T00:16:40.000000Z\t29\t00000000 53 d0 fb 64 bb 1a d4 f0 2d 40 e2 4b b1 3e e3 f1\t
                3\tgoogl\t0.17400000000000002\t2018-01-01T00:06:00.000000Z\tfalse\tW\t0.8828228366697741\t0.72300154\t845\t2015-08-26T10:57:26.275Z\tVTJW\t9029468389542245059\t1970-01-01T00:33:20.000000Z\t46\t00000000 e5 61 2f 64 0e 2c 7f d7 6f b8 c9 ae 28 c7 84 47\tDSWUGSHOLNV
                4\tibm\t0.148\t2018-01-01T00:08:00.000000Z\ttrue\tI\t0.3456897991538844\t0.24008358\t775\t2015-08-03T15:58:03.335Z\tVTJW\t-8910603140262731534\t1970-01-01T00:50:00.000000Z\t24\t00000000 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69 38 e1 77 9a
                00000010 e7 0c 89\tLJUMLGLHMLLEO
                5\tgoogl\t0.868\t2018-01-01T00:10:00.000000Z\ttrue\tZ\t0.4274704286353759\t0.021189213\t179\t\t\t5746626297238459939\t1970-01-01T01:06:40.000000Z\t35\t00000000 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb\tRGIIH
                """;

        String query = "select * from y limit 5,";
        testLimit(expected, expected, query);
    }

    @Test
    public void testDefaultLo() throws Exception {
        String expected = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                1\tmsft\t0.509\t2018-01-01T00:02:00.000000Z\tfalse\tU\t0.5243722859289777\t0.8072372\t365\t2015-05-02T19:30:57.935Z\t\t-4485747798769957016\t1970-01-01T00:00:00.000000Z\t19\t00000000 19 c4 95 94 36 53 49 b4 59 7e 3b 08 a1 1e\tYSBEOUOJSHRUEDRQ
                2\tgoogl\t0.423\t2018-01-01T00:04:00.000000Z\tfalse\tG\t0.5298405941762054\tnull\t493\t2015-04-09T11:42:28.332Z\tHYRX\t-8811278461560712840\t1970-01-01T00:16:40.000000Z\t29\t00000000 53 d0 fb 64 bb 1a d4 f0 2d 40 e2 4b b1 3e e3 f1\t
                3\tgoogl\t0.17400000000000002\t2018-01-01T00:06:00.000000Z\tfalse\tW\t0.8828228366697741\t0.72300154\t845\t2015-08-26T10:57:26.275Z\tVTJW\t9029468389542245059\t1970-01-01T00:33:20.000000Z\t46\t00000000 e5 61 2f 64 0e 2c 7f d7 6f b8 c9 ae 28 c7 84 47\tDSWUGSHOLNV
                4\tibm\t0.148\t2018-01-01T00:08:00.000000Z\ttrue\tI\t0.3456897991538844\t0.24008358\t775\t2015-08-03T15:58:03.335Z\tVTJW\t-8910603140262731534\t1970-01-01T00:50:00.000000Z\t24\t00000000 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69 38 e1 77 9a
                00000010 e7 0c 89\tLJUMLGLHMLLEO
                5\tgoogl\t0.868\t2018-01-01T00:10:00.000000Z\ttrue\tZ\t0.4274704286353759\t0.021189213\t179\t\t\t5746626297238459939\t1970-01-01T01:06:40.000000Z\t35\t00000000 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb\tRGIIH
                """;

        String query = "select * from y limit ,5";
        testLimit(expected, expected, query);
    }

    @Test
    public void testInvalidBottomRange() throws Exception {
        String expected = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                21\tmsft\t0.597\t2018-01-01T00:42:00.000000Z\ttrue\tP\t0.6690790546123128\t0.65911466\t974\t\tVTJW\t8843532011989881581\t1970-01-01T05:33:20.000000Z\t17\t00000000 a2 3c d0 65 5e b7 95 2e 4a af c6 d0 19 6a de 46
                00000010 04 d3\tZZBBUKOJSOLDYR
                22\tgoogl\t0.7020000000000001\t2018-01-01T00:44:00.000000Z\ttrue\tR\t0.7134568516750471\t0.09213334\t879\t2015-03-07T18:51:10.265Z\tHYRX\t5447530387277886439\t1970-01-01T05:50:00.000000Z\t2\t\tQSQJGDIHHNSS
                23\tibm\t0.5730000000000001\t2018-01-01T00:46:00.000000Z\ttrue\tV\t0.32282028174282695\tnull\t791\t2015-10-07T21:38:49.138Z\tPEHN\t4430387718690044436\t1970-01-01T06:06:40.000000Z\t34\t\tZVQQHSQSPZPB
                24\tmsft\t0.23800000000000002\t2018-01-01T00:48:00.000000Z\ttrue\t\t0.47930730718677406\t0.69366693\t635\t2015-10-11T00:49:46.817Z\tCPSW\t3860877990849202595\t1970-01-01T06:23:20.000000Z\t14\t\tPZNYVLTPKBBQ
                25\tmsft\t0.918\t2018-01-01T00:50:00.000000Z\tfalse\t\t0.32613652012030125\t0.33935094\t176\t2015-02-06T18:42:24.631Z\t\t-8352023907145286323\t1970-01-01T06:40:00.000000Z\t14\t00000000 6a 9b cd bb 2e 74 cd 44 54 13 3f ff\tIGENFEL
                26\tibm\t0.33\t2018-01-01T00:52:00.000000Z\tfalse\tM\t0.19823647700531244\tnull\t557\t2015-01-30T03:27:34.392Z\t\t5324839128380055812\t1970-01-01T06:56:40.000000Z\t25\t00000000 25 07 db 62 44 33 6e 00 8e 93 bd 27 42 f8 25 2a
                00000010 42 71 a3 7a\tDNZNLCNGZTOY
                27\tmsft\t0.673\t2018-01-01T00:54:00.000000Z\tfalse\tP\t0.527776712010911\t0.023669481\t517\t2015-05-20T07:51:29.675Z\tPEHN\t-7667438647671231061\t1970-01-01T07:13:20.000000Z\t22\t00000000 61 99 be 2d f5 30 78 6d 5a 3b\t
                """;

        String expected2 = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                51\tgoogl\t0.761\t2018-01-01T01:42:00.000000Z\ttrue\tABC\t0.25251288918411996\tnull\t719\t2015-05-22T06:14:06.815Z\tHGKR\t7822359916932392178\t1970-01-01T05:33:20.000000Z\t2\t00000000 26 4f e4 51 37 85 e1 e4 6e 75 fc f4 57 0e 7b 09
                00000010 de 09 5e d7\tWCDVPWCYCTDDNJ
                52\tgoogl\t0.512\t2018-01-01T01:44:00.000000Z\tfalse\tABC\t0.4112208369860437\t0.27559507\t740\t2015-02-23T09:03:19.389Z\tHGKR\t1930705357282501293\t1970-01-01T05:50:00.000000Z\t19\t\t
                53\tgoogl\t0.106\t2018-01-01T01:46:00.000000Z\ttrue\tABC\t0.5869842992348637\t0.4214564\t762\t2015-03-07T03:16:06.453Z\tHGKR\t-7872707389967331757\t1970-01-01T06:06:40.000000Z\t3\t00000000 8d ca 1d d0 b2 eb 54 3f 32 82\tQQDOZFIDQTYO
                54\tmsft\t0.266\t2018-01-01T01:48:00.000000Z\tfalse\t\t0.26652004252953776\t0.091148734\t937\t\t\t-7761587678997431446\t1970-01-01T06:23:20.000000Z\t39\t00000000 53 28 c0 93 b2 7b c7 55 0c dd fd c1\t
                55\tibm\t0.213\t2018-01-01T01:50:00.000000Z\tfalse\tKZZ\tnull\t0.037858427\t503\t2015-08-25T16:59:46.151Z\tKKUS\t8510474930626176160\t1970-01-01T06:40:00.000000Z\t13\t\t
                56\tmsft\t0.061\t2018-01-01T01:52:00.000000Z\ttrue\tCDE\t0.7792511437604662\t0.39658612\t341\t2015-03-04T08:18:06.265Z\tLVSY\t5320837171213814710\t1970-01-01T06:56:40.000000Z\t16\t\tJCUBBMQSRHLWSX
                57\tgoogl\t0.756\t2018-01-01T01:54:00.000000Z\tfalse\tKZZ\t0.8925723033175609\t0.9924997\t416\t2015-11-08T09:45:16.753Z\tLVSY\t7173713836788833462\t1970-01-01T07:13:20.000000Z\t29\t00000000 4d 0d d7 44 2d f1 57 ea aa 41 c5 55 ef 19 d9 0f
                00000010 61 2d\tEYDNMIOCCVV
                """;

        testLimit(expected, expected2, "select * from y limit -3,-10");
    }

    @Test
    public void testInvalidHiType() throws Exception {
        assertQuery("select * from y limit 5,'ab'")
                .ddl("create table y as (" +
                        "select" +
                        " cast(x as int) i," +
                        " rnd_symbol('msft','ibm', 'googl') sym2," +
                        " round(rnd_double(0), 3) price," +
                        " to_timestamp('2018-01', 'yyyy-MM') + x * 120000000 timestamp," +
                        " rnd_boolean() b," +
                        " rnd_str(1,1,2) c," +
                        " rnd_double(2) d," +
                        " rnd_float(2) e," +
                        " rnd_short(10,1024) f," +
                        " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
                        " rnd_symbol(4,4,4,2) ik," +
                        " rnd_long() j," +
                        " timestamp_sequence(0, 1000000000) k," +
                        " rnd_byte(2,50) l," +
                        " rnd_bin(10, 20, 2) m," +
                        " rnd_str(5,16,2) n" +
                        " from long_sequence(30)" +
                        ") timestamp(timestamp)")
                .fails(24, "invalid type: STRING");
    }

    @Test
    public void testInvalidLoType() throws Exception {
        assertQuery("select * from y limit 5 + 0.3")
                .ddl("create table y as (" +
                        "select" +
                        " cast(x as int) i," +
                        " rnd_symbol('msft','ibm', 'googl') sym2," +
                        " round(rnd_double(0), 3) price," +
                        " to_timestamp('2018-01', 'yyyy-MM') + x * 120000000 timestamp," +
                        " rnd_boolean() b," +
                        " rnd_str(1,1,2) c," +
                        " rnd_double(2) d," +
                        " rnd_float(2) e," +
                        " rnd_short(10,1024) f," +
                        " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
                        " rnd_symbol(4,4,4,2) ik," +
                        " rnd_long() j," +
                        " timestamp_sequence(0, 1000000000) k," +
                        " rnd_byte(2,50) l," +
                        " rnd_bin(10, 20, 2) m," +
                        " rnd_str(5,16,2) n" +
                        " from long_sequence(30)" +
                        ") timestamp(timestamp)")
                .fails(24, "invalid type: DOUBLE");
    }

    @Test
    public void testLimitAboveJoinFreesItsFunctionsOnClose() throws Exception {
        // A LIMIT over a join stays above it, in LimitRecordCursorFactory, which adopts the LIMIT
        // functions. alloc_ts() holds a tracked native buffer, so a LIMIT function that the factory
        // does not free on close shows as a leak.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE y (i INT)");
            execute("INSERT INTO x VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-02T00:00:00.000000Z')");
            execute("INSERT INTO y VALUES (1), (2)");
            final String allocLimit = "alloc_ts('2024-01-01T00:00:00.000000Z'::timestamp)::long";
            assertQuery("SELECT x.i FROM x JOIN y ON y.i = x.i LIMIT " + allocLimit)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .sizeMayVary()
                    .returns("i\n1\n2\n");
            // the hi function
            assertQuery("SELECT x.i FROM x JOIN y ON y.i = x.i LIMIT 1, " + allocLimit)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .sizeMayVary()
                    .returns("i\n2\n");
        });
    }

    @Test
    public void testInvalidLoTypeFreesParsedFunction() throws Exception {
        // OrderBinder.bindLimit() parses the LIMIT expression before validating it, so a rejected
        // expression that owns native memory leaked it: an ARRAY constant holds a DirectArray, and
        // neither the type coercion nor the explicit type check freed the parsed function. The
        // callers cannot free it either - they never receive it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE y (i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // DOUBLE[] is not convertible to LONG, so the coercion rejects it.
            assertExceptionNoLeakCheck(
                    "SELECT * FROM y LIMIT ARRAY[1.0, 2.0]",
                    27,
                    "LIMIT expressions must be convertible to INT"
            );
            // Same for the LIMIT hi position, which parses through the same helper.
            assertExceptionNoLeakCheck(
                    "SELECT * FROM y LIMIT 1, ARRAY[1.0, 2.0]",
                    30,
                    "LIMIT expressions must be convertible to INT"
            );
            // The two-argument CALLERS have the same hole one level up: they parse the lo, then the
            // hi, and a rejected hi used to drop a lo that had already materialised. A lo of
            // ARRAY[...][$1]::long is a runtime constant that passes validation with the DirectArray
            // of its ARRAY argument still attached, so it is what the caller leaks.
            bindVariableService.setLong(0, 1L);
            assertExceptionNoLeakCheck(
                    "SELECT * FROM y LIMIT ARRAY[1.0, 2.0][$1]::long, ARRAY[1.0, 2.0]",
                    54,
                    "LIMIT expressions must be convertible to INT"
            );
            // And through the DISTINCT caller, which assembles both before its own factory.
            assertExceptionNoLeakCheck(
                    "SELECT DISTINCT i FROM y LIMIT ARRAY[1.0, 2.0][$1]::long, ARRAY[1.0, 2.0]",
                    63,
                    "LIMIT expressions must be convertible to INT"
            );
            // A two-dimensional array takes the same path, and its DirectArray is larger.
            assertExceptionNoLeakCheck(
                    "SELECT * FROM y LIMIT ARRAY[[1.0, 2.0], [3.0, 4.0]]",
                    27,
                    "LIMIT expressions must be convertible to INT"
            );
            // The explicit type check is the second rejection in the same helper, now under the
            // same cleanup.
            assertExceptionNoLeakCheck("SELECT * FROM y LIMIT 5 + 0.3", 24, "invalid type: DOUBLE");
            // And it leaks the same way: indexing a folded ARRAY constant with a bind variable is
            // a runtime constant, so the parser hands it over whole rather than folding it, and its
            // DOUBLE type passes the coercion only to be rejected here - with the DirectArray of
            // the ARRAY argument still attached.
            bindVariableService.setLong(0, 1L);
            assertExceptionNoLeakCheck(
                    "SELECT * FROM y LIMIT ARRAY[1.0, 2.0][$1]",
                    37,
                    "invalid type: DOUBLE"
            );
        });
    }

    @Test
    public void testInvalidNegativeLimitJitDisabled() throws Exception {
        sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        try {
            testInvalidNegativeLimit();
        } finally {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        }
    }

    @Test
    public void testInvalidNegativeLimitJitEnabled() throws Exception {
        testInvalidNegativeLimit();
    }

    @Test
    public void testInvalidNegativePositiveArgs() throws Exception {
        execute("CREATE TABLE tango (name VARCHAR)");
        assertQuery("tango LIMIT -3, 2")
                .fails(12, "LIMIT <negative>, <positive> is not allowed");
    }

    @Test
    public void testInvalidNegativePositiveArgsOnEveryPath() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ti (s SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ti VALUES
                        ('b', 1, '2024-01-01T00:00:00.000000Z'),
                        ('a', 2, '2024-01-01T01:00:00.000000Z'),
                        ('c', 3, '2024-01-01T02:00:00.000000Z'),
                        ('e', 4, '2024-01-01T03:00:00.000000Z'),
                        ('d', 5, '2024-01-01T04:00:00.000000Z'),
                        ('a', 6, '2024-01-02T00:00:00.000000Z')
                    """);
            execute("CREATE TABLE tn (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO tn SELECT * FROM ti");
            final String[] sources = {"SELECT * FROM ti", "SELECT /*+ no_index(ti) */ * FROM ti", "SELECT * FROM tn"};
            final String[] orders = {"", " ORDER BY s", " ORDER BY s DESC"};
            final String[] lastThree = {
                    """
                    s\tv\tts
                    c\t3\t2024-01-01T02:00:00.000000Z
                    e\t4\t2024-01-01T03:00:00.000000Z
                    d\t5\t2024-01-01T04:00:00.000000Z
                    """,
                    """
                    s\tv\tts
                    c\t3\t2024-01-01T02:00:00.000000Z
                    d\t5\t2024-01-01T04:00:00.000000Z
                    e\t4\t2024-01-01T03:00:00.000000Z
                    """,
                    """
                    s\tv\tts
                    c\t3\t2024-01-01T02:00:00.000000Z
                    b\t1\t2024-01-01T00:00:00.000000Z
                    a\t2\t2024-01-01T01:00:00.000000Z
                    """
            };
            final String[] lastThreeButOne = {
                    """
                    s\tv\tts
                    c\t3\t2024-01-01T02:00:00.000000Z
                    e\t4\t2024-01-01T03:00:00.000000Z
                    """,
                    """
                    s\tv\tts
                    c\t3\t2024-01-01T02:00:00.000000Z
                    d\t5\t2024-01-01T04:00:00.000000Z
                    """,
                    """
                    s\tv\tts
                    c\t3\t2024-01-01T02:00:00.000000Z
                    b\t1\t2024-01-01T00:00:00.000000Z
                    """
            };
            for (boolean isEncoded : new boolean[]{true, false}) {
                node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, isEncoded);
                for (String source : sources) {
                    for (int i = 0; i < orders.length; i++) {
                        final String query = source + " WHERE ts IN '2024-01-01'" + orders[i] + " LIMIT ";
                        assertQuery(query + "-1, 4").noLeakCheck().fails(query.length(), "LIMIT <negative>, <positive> is not allowed");
                        assertQuery(query + "-2, 3").noLeakCheck().fails(query.length(), "LIMIT <negative>, <positive> is not allowed");
                        bindVariableService.clear();
                        bindVariableService.setLong(0, -1);
                        bindVariableService.setLong(1, 4);
                        assertQuery(query + "$1, $2").noLeakCheck().fails(query.length(), "LIMIT <negative>, <positive> is not allowed");
                        bindVariableService.clear();
                        final String timestamp = orders[i].isEmpty() ? "ts" : null;
                        final String path = orders[i].isEmpty() ? "PageFrame" : source.equals(sources[0]) ? "SortedSymbolIndex"
                                                                                : isEncoded ? "Encode sort light" : "Sort light";
                        final String batchPath = orders[i].isEmpty() ? "Interval Scan" : source.equals(sources[0]) ? "Index Scan" : "Top K";
                        assertQuery(query + "-3").noLeakCheck().timestamp(timestamp).inferRandomAccess().sizeMayVary().withPlanContaining(path)
                                .withBatchPlanContaining(batchPath)
                                .returns(lastThree[i]);
                        assertQuery(query + "-3, -1").noLeakCheck().timestamp(timestamp).inferRandomAccess().sizeMayVary().returns(lastThreeButOne[i]);
                    }
                }
            }
        });
    }

    @Test
    public void testInvertedTopRange() throws Exception {
        String expected = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                6\tmsft\t0.297\t2018-01-01T00:12:00.000000Z\tfalse\tY\t0.2672120489216767\t0.13264287\t215\t\t\t-8534688874718947140\t1970-01-01T01:23:20.000000Z\t34\t00000000 1c 0b 20 a2 86 89 37 11 2c 14\tUSZMZVQE
                """;
        testLimit(expected, expected, "select * from y limit 6,5");
    }

    @Test
    public void testKnownEmptyJoinLeavesGroupingSetsUnread() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE a AS (SELECT x::INT k FROM long_sequence(10))");
            execute("CREATE TABLE s AS (SELECT x::INT k, x v FROM long_sequence(100))");
            execute("CREATE TABLE s2 AS (SELECT x::INT k, x v FROM long_sequence(10))");
            execute("CREATE TABLE z (x INT)");
            execute("CREATE TABLE e (x INT)");
            // a GROUP BY of grouping sets over a UNION ALL runs serially and computes its rows to tell their count; a
            // join that knows it has no rows, from a master filter that keeps none or from an empty table, reads none of
            // them, and the filter counts the rows of s the GROUP BY reads
            for (String groupingSets : new String[]{"ROLLUP(k)", "CUBE(k)", "GROUPING SETS ((k), ())"}) {
                final String d = "(SELECT k, sum(v) sv FROM (SELECT k, v FROM s WHERE test_latched_counter() UNION ALL SELECT k, v FROM s2) GROUP BY "
                        + groupingSets + ") d";
                final String j = "(SELECT a.k FROM a JOIN " + d + " ON a.k = d.k) j";
                final String[] queries = {
                        "SELECT m.i, d.k FROM m JOIN " + d + " ON m.i = d.k WHERE m.i > 500 LIMIT -3",
                        "SELECT j.k, z.x FROM " + j + " JOIN z ON j.k = z.x",
                        "SELECT * FROM e CROSS JOIN " + j,
                };
                final String[] noRows = {"i\tk\n", "k\tx\n", "x\tk\n"};
                for (boolean isFullFat : new boolean[]{false, true}) {
                    for (int i = 0; i < queries.length; i++) {
                        assertQuery(queries[i]).noLeakCheck().noRandomAccess().fullFatJoins(isFullFat).returns(noRows[i]);
                        assertReadsNoCountedRows(queries[i], isFullFat);
                    }
                }
                // a row of z that joins makes the GROUP BY read s once
                execute("INSERT INTO z VALUES (5)");
                assertSlaveRowReads(queries[1], 100);
                assertQuery(queries[1]).noLeakCheck().noRandomAccess().returns("""
                        k\tx
                        5\t5
                        """);
                execute("TRUNCATE TABLE z");
            }
        });
    }

    @Test
    public void testLastN() throws Exception {
        String expected = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                26\tibm\t0.33\t2018-01-01T00:52:00.000000Z\tfalse\tM\t0.19823647700531244\tnull\t557\t2015-01-30T03:27:34.392Z\t\t5324839128380055812\t1970-01-01T06:56:40.000000Z\t25\t00000000 25 07 db 62 44 33 6e 00 8e 93 bd 27 42 f8 25 2a
                00000010 42 71 a3 7a\tDNZNLCNGZTOY
                27\tmsft\t0.673\t2018-01-01T00:54:00.000000Z\tfalse\tP\t0.527776712010911\t0.023669481\t517\t2015-05-20T07:51:29.675Z\tPEHN\t-7667438647671231061\t1970-01-01T07:13:20.000000Z\t22\t00000000 61 99 be 2d f5 30 78 6d 5a 3b\t
                28\tgoogl\t0.17300000000000001\t2018-01-01T00:56:00.000000Z\tfalse\tY\t0.991107083990332\t0.6699251\t324\t2015-03-27T18:25:29.970Z\t\t-4241819446186560308\t1970-01-01T07:30:00.000000Z\t35\t00000000 34 cd 15 35 bb a4 a3 c8 66 0c 40 71 ea 20\tTHMHZNVZHCNX
                29\tibm\t0.24\t2018-01-01T00:58:00.000000Z\tfalse\t\tnull\t0.55051345\t667\t2015-12-17T04:08:24.080Z\tPEHN\t-1549327479854558367\t1970-01-01T07:46:40.000000Z\t10\t00000000 03 5b 11 44 83 06 63 2b 58 3b 4b b7 e2 7f ab 6e
                00000010 23 03 dd\t
                30\tibm\t0.607\t2018-01-01T01:00:00.000000Z\ttrue\tF\t0.47808302567081573\t0.010880172\t998\t2015-04-30T21:40:32.732Z\tCPSW\t4654788096008024367\t1970-01-01T08:03:20.000000Z\t32\t\tJLKTRD
                """;

        String expected2 = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                56\tmsft\t0.061\t2018-01-01T01:52:00.000000Z\ttrue\tCDE\t0.7792511437604662\t0.39658612\t341\t2015-03-04T08:18:06.265Z\tLVSY\t5320837171213814710\t1970-01-01T06:56:40.000000Z\t16\t\tJCUBBMQSRHLWSX
                57\tgoogl\t0.756\t2018-01-01T01:54:00.000000Z\tfalse\tKZZ\t0.8925723033175609\t0.9924997\t416\t2015-11-08T09:45:16.753Z\tLVSY\t7173713836788833462\t1970-01-01T07:13:20.000000Z\t29\t00000000 4d 0d d7 44 2d f1 57 ea aa 41 c5 55 ef 19 d9 0f
                00000010 61 2d\tEYDNMIOCCVV
                58\tibm\t0.445\t2018-01-01T01:56:00.000000Z\ttrue\tCDE\t0.7613115945849444\tnull\t118\t\tHGKR\t-5065534156372441821\t1970-01-01T07:30:00.000000Z\t4\t00000000 cd 98 7d ba 9d 68 2a 79 76 fc\tBGCKOSB
                59\tgoogl\t0.778\t2018-01-01T01:58:00.000000Z\tfalse\tKZZ\t0.7741801422529707\t0.18701869\t586\t2015-05-27T15:12:16.295Z\t\t-7715437488835448247\t1970-01-01T07:46:40.000000Z\t10\t\tEPLWDUWIWJTLCP
                60\tgoogl\t0.852\t2018-01-01T02:00:00.000000Z\ttrue\tKZZ\tnull\tnull\t834\t2015-07-15T04:34:51.645Z\tLMSR\t-4834150290387342806\t1970-01-01T08:03:20.000000Z\t23\t00000000 dd 02 98 ad a8 82 73 a6 7f db d6 20\tFDRPHNGTNJJPT
                """;

        String query = "select * from y limit -5";
        testLimit(expected, expected2, query);
    }

    @Test
    public void testLimitDefinesBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            execute(createTableDdl);
            execute(createTableDml);
            testLimitDefinesBindVariables0("select * from y limit $1", 1);
            testLimitDefinesBindVariables0("select * from y limit $1, $2", 2);
            testLimitDefinesBindVariables0("select * from y order by timestamp limit $1, $2", 2);
            testLimitDefinesBindVariables0("select * from y order by timestamp desc limit $1, $2", 2);
        });
    }

    @Test
    public void testLimitDoesNotReachInnerJoinMaster() throws Exception {
        // a LIMIT caps the page frames the master's filter dispatches ahead of the join
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
        assertMemoryLeak(() -> {
            createJoinLimitTables();
            // of the first three filtered master rows, the third does not match the slave
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT 3")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .withPlan("""
                            Limit value: 3 skip-rows-max: 0 take-rows-max: 3
                                SelectedRecord
                                    Hash Join Light
                                      condition: b.l=a.l
                                        Async JIT Filter workers: 1
                                          filter: 5<i
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |* 3 |     ├─Table Scan   | t     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | sp    |       1 |
                            ---------------------------------------------
                            
                              0 - limit: 3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - condition: a.l = b.l
                              3 - filter: a.i > 5
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:06.000000Z\t1\t102
                            1970-01-01T00:00:07.000000Z\t2\t103
                            1970-01-01T00:00:10.000000Z\t0\t101
                            """);
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT 4")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:06.000000Z\t1\t102
                            1970-01-01T00:00:07.000000Z\t2\t103
                            1970-01-01T00:00:10.000000Z\t0\t101
                            1970-01-01T00:00:10.000000Z\t0\t100
                            """);
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT 50")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:06.000000Z\t1\t102
                            1970-01-01T00:00:07.000000Z\t2\t103
                            1970-01-01T00:00:10.000000Z\t0\t101
                            1970-01-01T00:00:10.000000Z\t0\t100
                            1970-01-01T00:00:11.000000Z\t1\t102
                            1970-01-01T00:00:12.000000Z\t2\t103
                            1970-01-01T00:00:15.000000Z\t0\t101
                            1970-01-01T00:00:15.000000Z\t0\t100
                            1970-01-01T00:00:16.000000Z\t1\t102
                            1970-01-01T00:00:17.000000Z\t2\t103
                            1970-01-01T00:00:20.000000Z\t0\t101
                            1970-01-01T00:00:20.000000Z\t0\t100
                            """);
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 100 LIMIT 3")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .returns("ts\tl\tv\n");
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT 0")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .expectSize()
                    .returns("ts\tl\tv\n");
        });
    }

    @Test
    public void testLimitDoesNotReachJoinMasterUnderSlaveFilter() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, 1);
        assertMemoryLeak(() -> {
            createJoinLimitTables();
            // the slave filter rejects the master row 6, and keeps the rows the LEFT join NULL-extends
            assertQuery("SELECT a.ts, a.l, b.v FROM t a LEFT JOIN sp b ON a.l = b.l WHERE a.i > 5 AND coalesce(b.v, 104) > 102 LIMIT 2")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlan("""
                            Limit value: 2 skip-rows-max: 0 take-rows-max: 2
                                SelectedRecord
                                    Filter filter: 102<coalesce(b.v,104)
                                        Hash Left Outer Join Light
                                          condition: b.l=a.l
                                            Async JIT Filter workers: 1
                                              filter: 5<i
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Limit                |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |* 2 |   └─Filter           |       |       1 |
                            |* 3 |     └─Hash Left Join |       |       1 |
                            |* 4 |       ├─Table Scan   | t     |       1 |
                            |  5 |       └─Hash Build   |       |       1 |
                            |  6 |         └─Table Scan | sp    |       1 |
                            -----------------------------------------------
                            
                              0 - limit: 2
                              1 - columns: [a.ts, a.l, b.v]
                              2 - filter: coalesce(b.v, 104) > 102
                              3 - condition: a.l = b.l
                              4 - filter: a.i > 5
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:07.000000Z\t2\t103
                            1970-01-01T00:00:08.000000Z\t3\tnull
                            """);
            // a slave filter that rejects the rows the LEFT join NULL-extends makes it an INNER join, which hashes
            // the smaller input and so designates no timestamp
            assertQuery("SELECT a.ts, a.l, b.v FROM t a LEFT JOIN sp b ON a.l = b.l WHERE a.i > 5 AND coalesce(b.v, 0) > 102 LIMIT 2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            Limit value: 2 skip-rows-max: 0 take-rows-max: 2
                                SelectedRecord
                                    Hash Join Light
                                      condition: b.l=a.l
                                        Async JIT Filter workers: 1
                                          filter: 5<i
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                        Hash
                                            Async Filter workers: 1
                                              filter: 102<coalesce(v,0)
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |* 3 |     ├─Table Scan   | t     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |* 5 |       └─Table Scan | sp    |       1 |
                            ---------------------------------------------
                            
                              0 - limit: 2
                              1 - columns: [a.ts, a.l, b.v]
                              2 - condition: a.l = b.l
                              3 - filter: a.i > 5
                              5 - filter: coalesce(b.v, 0) > 102
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:07.000000Z\t2\t103
                            1970-01-01T00:00:12.000000Z\t2\t103
                            """);
            // the slave filter rejects the master row 8
            final String asOfRows = """
                    ts\tl\tv
                    1970-01-01T00:00:06.000000Z\t1\t102
                    1970-01-01T00:00:07.000000Z\t2\t103
                    1970-01-01T00:00:11.000000Z\t1\t102
                    """;
            assertQuery("SELECT a.ts, a.l, b.v FROM t a ASOF JOIN sp b ON (l) WHERE a.i > 5 AND b.v > 101 LIMIT 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlan("""
                            Limit value: 3 skip-rows-max: 0 take-rows-max: 3
                                SelectedRecord
                                    Filter filter: 101<b.v
                                        AsOf Join Fast
                                          condition: b.l=a.l
                                            Async JIT Filter workers: 1
                                              filter: 5<i
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            -------------------------------------------------------
                            | Id | Operation                    | Table | Workers |
                            -------------------------------------------------------
                            |  0 | Limit                        |       |       1 |
                            |  1 | └─Projection                 |       |       1 |
                            |* 2 |   └─Filter                   |       |       1 |
                            |* 3 |     └─Asof Join Frame Lookup |       |       1 |
                            |* 4 |       ├─Table Scan           | t     |       1 |
                            |  5 |       └─Table Scan           | sp    |       1 |
                            -------------------------------------------------------
                            
                              0 - limit: 3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - filter: b.v > 101
                              3 - condition: a.l = b.l
                              4 - filter: a.i > 5
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns(asOfRows);
            assertQuery("SELECT a.ts, a.l, b.v FROM t a LT JOIN sp b ON (l) WHERE a.i > 5 AND b.v > 101 LIMIT 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(asOfRows);
        });
    }

    @Test
    public void testLimitForSubQueryWithAnotherLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table if not exists table1" +
                            " (ts timestamp, k symbol capacity 2048, k2 symbol capacity 512, v long)" +
                            " timestamp(ts) partition by day wal"
            );
            for (int i = 0; i < 9; i++) {
                execute("insert into table1 values (" + (i * 10000000) + ", 'k" + i + "', " + "'k2_" + i + "', " + i + ")");
            }
            drainWalQueue();

            String query = """
                    SELECT ts, v_max FROM (
                        SELECT ts, k, max(v) AS v_max FROM table1 LIMIT -2
                    ) LIMIT 1""";
            assertQuery(query)
                    .noRandomAccess()
                    .noLeakCheck()
                    .withPlan("""
                            Limit value: 1 skip-rows-max: 0 take-rows-max: 1
                                SelectedRecord
                                    Limit value: -2 skip-rows: baseRows-2 take-rows-max: 2
                                        Materialize
                                            Async Stream Group By workers: 1
                                              segmentKey: ts
                                              keys: [ts,k]
                                              values: [max(v)]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: table1
                            """)
                    .withBatchPlan("""
                            -------------------------------------------------
                            | Id | Operation             | Table  | Workers |
                            -------------------------------------------------
                            |  0 | Limit                 |        |       1 |
                            |  1 | └─Projection          |        |       1 |
                            |  2 |   └─Limit             |        |       1 |
                            |  3 |     └─Stream Group By |        |       1 |
                            |  4 |       └─Table Scan    | table1 |       1 |
                            -------------------------------------------------
                            
                              0 - limit: 1
                              1 - columns: [ts, v_max]
                              2 - limit: -2
                              3 - keys: [ts, k]
                                  values: [max(v) AS v_max]
                            """)
                    .returns("""
                            ts\tv_max
                            1970-01-01T00:01:10.000000Z\t7
                            """);
        });
    }

    @Test
    public void testLimitForSubQueryWithFilterAndLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE eq_equities_market_data (" +
                    "timestamp TIMESTAMP, " +
                    "symbol SYMBOL, " +
                    "venue SYMBOL, " +
                    "asks DOUBLE[][], bids DOUBLE[][]" +
                    ") TIMESTAMP(timestamp) PARTITION BY DAY");
            execute("INSERT INTO eq_equities_market_data VALUES " +
                    "(0, 'AAPL', 'NYSE', ARRAY[ [11.4, 12], [10.3, 15] ], ARRAY[ [21.1, 31], [20.1, 21] ]), " +
                    "(1, 'AAPL', 'NYSE', ARRAY[ [11.5, 13], [10.4, 14] ], ARRAY[ [21.2, 32], [20.2, 22] ]), " +
                    "(2, 'AAPL', 'NYSE', ARRAY[ [11.6, 17], [10.5, 15] ], ARRAY[ [21.3, 33], [20.3, 23] ]), " +
                    "(3, 'AAPL', 'NYSE', ARRAY[ [11.2, 30], [10.2, 16] ], ARRAY[ [21.4, 34], [20.4, 24] ]), " +
                    "(4, 'AAPL', 'NYSE', ARRAY[ [11.4, 20], [10.4,  7] ], ARRAY[ [21.5, 35], [20.5, 25] ]), " +
                    "(5, 'AAPL', 'NYSE', ARRAY[ [16.0,  3], [15.0,  2] ], ARRAY[ [15.6, 36], [14.6, 26] ])"
            );
            drainWalQueue();

            assertQuery("""
                    select * from (
                        select timestamp, symbol, venue,
                            bids[1][1] as bid_price,
                            bids[2][1] as bid_size,
                            asks[1][1] as ask_price,
                            asks[2][1] as ask_size
                        from eq_equities_market_data
                        where symbol='AAPL' and timestamp in '1970'
                        limit -4
                    ) limit 2""")
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .returns("""
                            timestamp\tsymbol\tvenue\tbid_price\tbid_size\task_price\task_size
                            1970-01-01T00:00:00.000002Z\tAAPL\tNYSE\t21.3\t20.3\t11.6\t10.5
                            1970-01-01T00:00:00.000003Z\tAAPL\tNYSE\t21.4\t20.4\t11.2\t10.2
                            """);
        });
    }

    @Test
    public void testLimitSkipsInsideHashJoinGroups() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i FROM long_sequence(6))");
            execute("CREATE TABLE s (k INT, v INT)");
            execute("INSERT INTO s VALUES (2, 1), (2, 2), (2, 3), (4, 4), (5, 5), (5, 6)");
            // the skip lands before, inside and past the slave rows each master row joins
            final String join = "SELECT m.i, s.v FROM m JOIN s ON m.i = s.k";
            printSql(join);
            final String all = sink.toString();
            for (int lo = 0; lo < 7; lo++) {
                for (int hi = lo; hi < 8; hi++) {
                    final String query = join + " LIMIT " + lo + ", " + hi;
                    assertQuery(query).noLeakCheck().noRandomAccess().returns(rowRange(all, lo, hi));
                }
                if (lo > 0) {
                    assertQuery(join + " LIMIT -" + lo).noLeakCheck().noRandomAccess().expectSize().returns(lastRows(all, lo));
                }
            }
        });
    }

    @Test
    public void testLimitMinusOneAndPredicateAndColumnAlias() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t1 (ts timestamp, id symbol)");
            execute("insert into t1 values (0, 'abc'), (2, 'a1'), (3, 'abc'), (4, 'abc'), (5, 'a2')");
            assertQuery("select ts, id as id from t1 where id = 'abc' limit -1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts\tid
                            1970-01-01T00:00:00.000004Z\tabc
                            """);
        });
    }

    @Test
    public void testLimitMinusOneJitDisabled() throws Exception {
        sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        try {
            testLimitMinusOne();
        } finally {
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        }
    }

    @Test
    public void testLimitMinusOneJitEnabled() throws Exception {
        testLimitMinusOne();
    }

    // DISTINCT collapses duplicates, so an outer LIMIT N pushed into the
    // inner Async Filter would yield fewer than N post-DISTINCT rows.
    // The (t0.k + t0.k) key and disabled parallel GROUP BY keep the
    // filter and GROUP BY in separate factories -- the shape that
    // exposes the bug.
    @Test
    public void testLimitNotPushedBelowDistinct() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // 40 distinct keys, > LIMIT 30
            execute("""
                    INSERT INTO tab
                    SELECT (x % 40 + 1)::INT, timestamp_sequence(0, 1_000_000)
                    FROM long_sequence(100)
                    """);
            String query = "SELECT DISTINCT (t0.k + t0.k) AS kk FROM tab t0 WHERE t0.k > 0 LIMIT 30";
            sqlExecutionContext.setParallelGroupByEnabled(false);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Limit          |       |       1 |
                            |  1 | └─Group By     |       |       1 |
                            |* 2 |   └─Table Scan | tab   |       1 |
                            -----------------------------------------
                            
                              0 - limit: 30
                              1 - keys: [k + k AS kk]
                                  values: []
                                  limit: 30
                              2 - filter: k > 0
                            """)
                    .assertsPlan("""
                            Limit value: 30 skip-rows-max: 0 take-rows-max: 30
                                GroupBy vectorized: false
                                  keys: [kk]
                                    Async JIT Filter workers: 1
                                      filter: 0<k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tab
                            """);
            try (
                    RecordCursorFactory factory = engine.select(query, sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                int rows = 0;
                while (cursor.hasNext()) {
                    rows++;
                }
                Assert.assertEquals(30, rows);
            }
        });
    }

    // Locks in the original query-fuzzer divergence: an outer LIMIT N
    // pushed into the inner Async Filter under a GROUP BY collapses
    // those N rows into fewer than N groups, breaking LIMIT semantics.
    // The query mirrors the shape of the failing fuzz query (computed
    // key and constant projection); disabled parallel GROUP BY keeps
    // the filter and GROUP BY in separate factories.
    @Test
    public void testLimitNotPushedBelowGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // 40 distinct keys, > LIMIT 30
            execute("""
                    INSERT INTO tab
                    SELECT (x % 40 + 1)::INT, timestamp_sequence(0, 1_000_000)
                    FROM long_sequence(100)
                    """);
            String query = "SELECT (t0.k + t0.k) AS kk, -1.0::DECIMAL(38, 5) AS lit, first(true) AS a0 FROM tab t0 WHERE t0.k > 0 LIMIT 30";
            sqlExecutionContext.setParallelGroupByEnabled(false);
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Limit            |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Group By     |       |       1 |
                            |* 3 |     └─Table Scan | tab   |       1 |
                            -------------------------------------------
                            
                              0 - limit: 30
                              1 - columns: [kk, DECIMAL(38,5) constant AS lit, a0]
                              2 - keys: [k + k AS kk]
                                  values: [first(true) AS a0]
                              3 - filter: k > 0
                            """)
                    .assertsPlan("""
                            Limit value: 30 skip-rows-max: 0 take-rows-max: 30
                                VirtualRecord
                                  functions: [kk,-1.00000,a0]
                                    GroupBy vectorized: false
                                      keys: [kk]
                                      values: [first(true)]
                                        Async JIT Filter workers: 1
                                          filter: 0<k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tab
                            """);
            try (
                    RecordCursorFactory factory = engine.select(query, sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                int rows = 0;
                while (cursor.hasNext()) {
                    rows++;
                }
                Assert.assertEquals(30, rows);
            }
        });
    }

    // This HORIZON JOIN aggregates per t.sym, so it runs as a keyed GROUP BY
    // (see HorizonJoinRecordCursorFactory) and drops rows. A HORIZON JOIN
    // without aggregates emits one row per left-hand row and offset instead;
    // the optimizer blocks the limit push-down for both forms. The query has
    // no WHERE clause, so no base filter would take a pushed limit today, and
    // the row-count check is a forward guard for future rewrites that might
    // introduce one.
    @Test
    public void testLimitNotPushedBelowHorizonJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, qty DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            // 100 trades with 40 distinct sym values; > 30 surviving keys
            // so the LIMIT 30 only matches if applied above the HORIZON
            // aggregation.
            execute("""
                    INSERT INTO trades
                    SELECT timestamp_sequence(0, 1_000_000) ts,
                           ('s' || (x % 40))::SYMBOL,
                           x::DOUBLE
                    FROM long_sequence(100)
                    """);
            execute("""
                    INSERT INTO prices
                    SELECT timestamp_sequence(0, 1_000_000) ts,
                           ('s' || (x % 40))::SYMBOL,
                           x::DOUBLE
                    FROM long_sequence(100)
                    """);
            String query = "SELECT t.sym, avg(p.price) "
                    + "FROM trades AS t "
                    + "HORIZON JOIN prices AS p ON (t.sym = p.sym) "
                    + "RANGE FROM 0s TO 0s STEP 1s AS h "
                    + "LIMIT 30";
            try (
                    RecordCursorFactory factory = engine.select(query, sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                int rows = 0;
                while (cursor.hasNext()) {
                    rows++;
                }
                Assert.assertEquals(30, rows);
            }
        });
    }

    // SAMPLE BY is encoded as GROUP BY (USE_GROUP_BY_MODEL), so the same
    // push-down rule applies. The Top-K-driving ORDER BY ts absorbs the
    // Limit at the top, so the row-count check is a forward guard
    // rather than a direct catch of the original bug shape.
    @Test
    public void testLimitNotPushedBelowSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // 100 rows over 100 minutes -> 100 distinct minute buckets
            execute("""
                    INSERT INTO tab
                    SELECT x::INT, timestamp_sequence(0, 60_000_000)
                    FROM long_sequence(100)
                    """);
            String query = "SELECT ts, count() AS c FROM tab WHERE k > 0 SAMPLE BY 1m LIMIT 30";
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try (
                    RecordCursorFactory factory = engine.select(query, sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                int rows = 0;
                while (cursor.hasNext()) {
                    rows++;
                }
                Assert.assertEquals(30, rows);
            }
        });
    }

    // Window functions are 1:1 in row count, but their values depend on
    // the entire input frame (row_number assigns 1..N over all rows), so
    // pushing the LIMIT into the inner filter changes the window output.
    @Test
    public void testLimitNotPushedBelowWindow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO tab
                    SELECT (x % 40 + 1)::INT, timestamp_sequence(0, 1_000_000)
                    FROM long_sequence(100)
                    """);
            String query = "SELECT k, row_number() OVER (ORDER BY ts) AS rn FROM tab WHERE k > 0 LIMIT 30";
            assertQuery(query)
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Limit            |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Window       |       |       1 |
                            |* 3 |     └─Table Scan | tab   |       1 |
                            -------------------------------------------
                            
                              0 - limit: 30
                              1 - columns: [k, rn]
                              2 - functions: [row_number() AS rn]
                                  order by: [ts]
                                  frame: range between unbounded preceding and current row
                              3 - filter: k > 0
                            """)
                    .assertsPlan("""
                            Limit value: 30 skip-rows-max: 0 take-rows-max: 30
                                Window
                                  functions: [row_number()]
                                    Async JIT Filter workers: 1
                                      filter: 0<k
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tab
                            """);
            try (
                    RecordCursorFactory factory = engine.select(query, sqlExecutionContext);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                int rows = 0;
                while (cursor.hasNext()) {
                    rows++;
                }
                Assert.assertEquals(30, rows);
            }
        });
    }

    @Test
    public void testLimitPlanChangesWhenLimitSignChanges() throws Exception {
        assertMemoryLeak(() -> {
            execute(createTableDdl);
            execute(createTableDml);

            String query = "select * from y limit $1, $2;";

            bindVariableService.setLong(0, 0L);
            bindVariableService.setLong(1, 2L);

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .withPlan("""
                            Limit left: $0::long[0] right: $1::long[2] skip-rows: 0 take-rows: 2
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Limit        |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - limit: $1, $2
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .returns("""
                            i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                            1\tmsft\t0.509\t2018-01-01T00:02:00.000000Z\tfalse\tU\t0.5243722859289777\t0.8072372\t365\t2015-05-02T19:30:57.935Z\t\t-4485747798769957016\t1970-01-01T00:00:00.000000Z\t19\t00000000 19 c4 95 94 36 53 49 b4 59 7e 3b 08 a1 1e\tYSBEOUOJSHRUEDRQ
                            2\tgoogl\t0.423\t2018-01-01T00:04:00.000000Z\tfalse\tG\t0.5298405941762054\tnull\t493\t2015-04-09T11:42:28.332Z\tHYRX\t-8811278461560712840\t1970-01-01T00:16:40.000000Z\t29\t00000000 53 d0 fb 64 bb 1a d4 f0 2d 40 e2 4b b1 3e e3 f1\t
                            """);

            assertQuery("select * from y limit -2")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Limit        |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - limit: -2
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .assertsPlan("""
                            Limit value: -2 skip-rows: 58 take-rows: 2
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """);

            bindVariableService.setLong(0, -2L);
            bindVariableService.setLong(1, 0L);

            assertQuery(query)
                    .timestamp("timestamp")
                    .expectSize()
                    .withPlan("""
                            Limit left: $0::long[-2] right: $1::long[0] skip-rows: 58 take-rows: 2
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Limit        |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - limit: $1, $2
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .returns("""
                            i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                            59\tgoogl\t0.778\t2018-01-01T01:58:00.000000Z\tfalse\tKZZ\t0.7741801422529707\t0.18701869\t586\t2015-05-27T15:12:16.295Z\t\t-7715437488835448247\t1970-01-01T07:46:40.000000Z\t10\t\tEPLWDUWIWJTLCP
                            60\tgoogl\t0.852\t2018-01-01T02:00:00.000000Z\ttrue\tKZZ\tnull\tnull\t834\t2015-07-15T04:34:51.645Z\tLMSR\t-4834150290387342806\t1970-01-01T08:03:20.000000Z\t23\t00000000 dd 02 98 ad a8 82 73 a6 7f db d6 20\tFDRPHNGTNJJPT
                            """);
        });
    }

    @Test
    public void testLimitReachesAsOfJoinMaster() throws Exception {
        assertMemoryLeak(() -> {
            createJoinLimitTables();
            assertQuery("SELECT a.ts, a.l, b.v FROM t a ASOF JOIN sp b ON (l) WHERE a.i > 5 LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                SelectedRecord
                                    AsOf Join Fast
                                      condition: b.l=a.l
                                        Async JIT Filter workers: 1
                                          limit: 3
                                          filter: 5<i
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: t
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------------
                            | Id | Operation                  | Table | Workers |
                            -----------------------------------------------------
                            |  0 | Limit                      |       |       1 |
                            |  1 | └─Projection               |       |       1 |
                            |* 2 |   └─Asof Join Frame Lookup |       |       1 |
                            |* 3 |     ├─Table Scan           | t     |       1 |
                            |  4 |     └─Table Scan           | sp    |       1 |
                            -----------------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - condition: a.l = b.l
                              3 - filter: a.i > 5
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:18.000000Z\t3\tnull
                            1970-01-01T00:00:19.000000Z\t4\tnull
                            1970-01-01T00:00:20.000000Z\t0\t101
                            """);
            assertQuery("SELECT a.ts, a.l, b.v FROM t a ASOF JOIN sp b ON (l) WHERE a.i > 5 LIMIT 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlan("""
                            Limit value: 3 skip-rows-max: 0 take-rows-max: 3
                                SelectedRecord
                                    AsOf Join Fast
                                      condition: b.l=a.l
                                        Async JIT Filter workers: 1
                                          limit: 3
                                          filter: 5<i
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------------
                            | Id | Operation                  | Table | Workers |
                            -----------------------------------------------------
                            |  0 | Limit                      |       |       1 |
                            |  1 | └─Projection               |       |       1 |
                            |* 2 |   └─Asof Join Frame Lookup |       |       1 |
                            |* 3 |     ├─Table Scan           | t     |       1 |
                            |  4 |     └─Table Scan           | sp    |       1 |
                            -----------------------------------------------------
                            
                              0 - limit: 3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - condition: a.l = b.l
                              3 - filter: a.i > 5
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:06.000000Z\t1\t102
                            1970-01-01T00:00:07.000000Z\t2\t103
                            1970-01-01T00:00:08.000000Z\t3\tnull
                            """);
            assertQuery("SELECT a.ts, a.l, b.v FROM t a ASOF JOIN sp b ON (l) LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -3 skip-rows: 17 take-rows: 3
                                SelectedRecord
                                    AsOf Join Fast
                                      condition: b.l=a.l
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------------
                            | Id | Operation                  | Table | Workers |
                            -----------------------------------------------------
                            |  0 | Limit                      |       |       1 |
                            |  1 | └─Projection               |       |       1 |
                            |* 2 |   └─Asof Join Frame Lookup |       |       1 |
                            |  3 |     ├─Table Scan           | t     |       1 |
                            |  4 |     └─Table Scan           | sp    |       1 |
                            -----------------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - condition: a.l = b.l
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:18.000000Z\t3\tnull
                            1970-01-01T00:00:19.000000Z\t4\tnull
                            1970-01-01T00:00:20.000000Z\t0\t101
                            """);
        });
    }

    @Test
    public void testLimitReachesLeftJoinMaster() throws Exception {
        assertMemoryLeak(() -> {
            createJoinLimitTables();
            // the last master row matches two slave rows
            assertQuery("SELECT a.ts, a.l, b.v FROM t a LEFT JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                SelectedRecord
                                    Hash Left Outer Join Light
                                      condition: b.l=a.l
                                        Async JIT Filter workers: 1
                                          limit: 3
                                          filter: 5<i
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: t
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Left Join |       |       1 |
                            |* 3 |     ├─Table Scan   | t     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | sp    |       1 |
                            ---------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - condition: a.l = b.l
                              3 - filter: a.i > 5
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:19.000000Z\t4\tnull
                            1970-01-01T00:00:20.000000Z\t0\t101
                            1970-01-01T00:00:20.000000Z\t0\t100
                            """);
            assertQuery("SELECT a.ts, a.l, b.v FROM t a LEFT JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlan("""
                            Limit value: 3 skip-rows-max: 0 take-rows-max: 3
                                SelectedRecord
                                    Hash Left Outer Join Light
                                      condition: b.l=a.l
                                        Async JIT Filter workers: 1
                                          limit: 3
                                          filter: 5<i
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Left Join |       |       1 |
                            |* 3 |     ├─Table Scan   | t     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | sp    |       1 |
                            ---------------------------------------------
                            
                              0 - limit: 3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - condition: a.l = b.l
                              3 - filter: a.i > 5
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:06.000000Z\t1\t102
                            1970-01-01T00:00:07.000000Z\t2\t103
                            1970-01-01T00:00:08.000000Z\t3\tnull
                            """);
            assertQuery("SELECT a.ts, a.l, b.v FROM t a LEFT JOIN sp b ON a.l = b.l LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                SelectedRecord
                                    Hash Left Outer Join Light
                                      condition: b.l=a.l
                                        Last Rows
                                          limit: 3
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: t
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Left Join |       |       1 |
                            |  3 |     ├─Table Scan   | t     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | sp    |       1 |
                            ---------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - condition: a.l = b.l
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:19.000000Z\t4\tnull
                            1970-01-01T00:00:20.000000Z\t0\t101
                            1970-01-01T00:00:20.000000Z\t0\t100
                            """);
        });
    }

    @Test
    public void testLimitReachesLtJoinMaster() throws Exception {
        assertMemoryLeak(() -> {
            createJoinLimitTables();
            assertQuery("SELECT a.ts, a.l, b.v FROM t a LT JOIN sp b ON (l) WHERE a.i > 5 LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                SelectedRecord
                                    Lt Join Light
                                      condition: b.l=a.l
                                        Async JIT Filter workers: 1
                                          limit: 3
                                          filter: 5<i
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: t
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation                | Table | Workers |
                            ---------------------------------------------------
                            |  0 | Limit                    |       |       1 |
                            |  1 | └─Projection             |       |       1 |
                            |* 2 |   └─Lt Join Frame Lookup |       |       1 |
                            |* 3 |     ├─Table Scan         | t     |       1 |
                            |  4 |     └─Table Scan         | sp    |       1 |
                            ---------------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - condition: a.l = b.l
                              3 - filter: a.i > 5
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:18.000000Z\t3\tnull
                            1970-01-01T00:00:19.000000Z\t4\tnull
                            1970-01-01T00:00:20.000000Z\t0\t101
                            """);
            assertQuery("SELECT a.ts, a.l, b.v FROM t a LT JOIN sp b ON (l) WHERE a.i > 5 LIMIT 3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlan("""
                            Limit value: 3 skip-rows-max: 0 take-rows-max: 3
                                SelectedRecord
                                    Lt Join Light
                                      condition: b.l=a.l
                                        Async JIT Filter workers: 1
                                          limit: 3
                                          filter: 5<i
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation                | Table | Workers |
                            ---------------------------------------------------
                            |  0 | Limit                    |       |       1 |
                            |  1 | └─Projection             |       |       1 |
                            |* 2 |   └─Lt Join Frame Lookup |       |       1 |
                            |* 3 |     ├─Table Scan         | t     |       1 |
                            |  4 |     └─Table Scan         | sp    |       1 |
                            ---------------------------------------------------
                            
                              0 - limit: 3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - condition: a.l = b.l
                              3 - filter: a.i > 5
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:06.000000Z\t1\t102
                            1970-01-01T00:00:07.000000Z\t2\t103
                            1970-01-01T00:00:08.000000Z\t3\tnull
                            """);
        });
    }

    @Test
    public void testLimitReachesTrailingCrossJoinInput() throws Exception {
        assertLimitReachesTrailingCrossJoinInput();
    }

    @Test
    public void testLimitReachesTrailingCrossJoinInputPastJoinBudget() throws Exception {
        // a join budget below one row of a makes each copy of a stream a again, so every rewind of the CROSS JOIN reads
        // the filtered a, and its pushed LIMIT, again
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 4);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 1);
        assertLimitReachesTrailingCrossJoinInput();
    }

    @Test
    public void testNegativeLimitBindVariableMultipleOrderTerms() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00.000000Z', 5),
                        ('2024-01-01T00:00:00.000000Z', NULL),
                        ('2024-01-01T00:00:01.000000Z', 3),
                        ('2024-01-01T00:00:02.000000Z', 7),
                        ('2024-01-01T00:00:02.000000Z', NULL),
                        ('2024-01-01T00:00:02.000000Z', 1),
                        ('2024-01-01T00:00:03.000000Z', 4),
                        ('2024-01-01T00:00:03.000000Z', NULL)
                    """);
            final String query = "SELECT ts, v FROM t ORDER BY ts, v LIMIT -$1";
            final String lastThree = """
                    ts\tv
                    2024-01-01T00:00:02.000000Z\t7
                    2024-01-01T00:00:03.000000Z\tnull
                    2024-01-01T00:00:03.000000Z\t4
                    """;
            final String firstThree = """
                    ts\tv
                    2024-01-01T00:00:00.000000Z\tnull
                    2024-01-01T00:00:00.000000Z\t5
                    2024-01-01T00:00:01.000000Z\t3
                    """;
            final String none = "ts\tv\n";
            final String all = """
                    ts\tv
                    2024-01-01T00:00:00.000000Z\tnull
                    2024-01-01T00:00:00.000000Z\t5
                    2024-01-01T00:00:01.000000Z\t3
                    2024-01-01T00:00:02.000000Z\tnull
                    2024-01-01T00:00:02.000000Z\t1
                    2024-01-01T00:00:02.000000Z\t7
                    2024-01-01T00:00:03.000000Z\tnull
                    2024-01-01T00:00:03.000000Z\t4
                    """;

            assertQuery("SELECT ts, v FROM t ORDER BY ts, v LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort light
                              keys: [ts, v]
                                Encode sort light lo: 3 partiallySorted: true
                                  keys: [ts desc, v desc]
                                    PageFrame
                                        Row backward scan
                                        Frame backward scan on: t
                            """)
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Sort           |       |       1 |
                            |  1 | └─Top K        |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - keys: [ts, v]
                              1 - keys: [ts desc, v desc]
                                  limit: 3
                              2 - order: ts desc
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns(lastThree);
            assertQuery("SELECT ts, v FROM t ORDER BY ts, v LIMIT 3").noLeakCheck().timestamp("ts").expectSize().returns(firstThree);
            assertQuery("SELECT ts, v FROM t ORDER BY ts, v LIMIT 0").noLeakCheck().timestamp("ts").expectSize().returns(none);
            assertQuery("SELECT ts, v FROM t ORDER BY ts, v LIMIT NULL::LONG")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: nullL partiallySorted: true
                              keys: [ts, v]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [ts, v]
                                  limit: null
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns(all);
            assertQuery("SELECT ts, v FROM t ORDER BY ts, v LIMIT NULL::INT")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: null partiallySorted: true
                              keys: [ts, v]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [ts, v]
                                  limit: null
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns(all);

            final int[] types = {ColumnType.LONG, ColumnType.INT, ColumnType.SHORT, ColumnType.BYTE};
            final long[] minValues = {Numbers.LONG_NULL, Numbers.INT_NULL, Short.MIN_VALUE, Byte.MIN_VALUE};
            for (int i = 0; i < types.length; i++) {
                bindVariableService.clear();
                setLimitBindVariable(types[i], 3);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .withPlan("""
                                Encode sort light
                                  keys: [ts, v]
                                    Encode sort light lo: $0::%s partiallySorted: true
                                      keys: [ts desc, v desc]
                                        PageFrame
                                            Row backward scan
                                            Frame backward scan on: t
                                """.formatted(ColumnType.nameOf(types[i]).toLowerCase()))
                        .withBatchPlan("""
                                -----------------------------------------
                                | Id | Operation      | Table | Workers |
                                -----------------------------------------
                                |  0 | Sort           |       |       1 |
                                |  1 | └─Top K        |       |       1 |
                                |  2 |   └─Table Scan | t     |       1 |
                                -----------------------------------------
                                
                                  0 - keys: [ts, v]
                                  1 - keys: [ts desc, v desc]
                                      limit: $1
                                  2 - order: ts desc
                                
                                Note
                                  - output ordered by ts
                                """)
                        .returns(lastThree);
                try (RecordCursorFactory factory = select(query)) {
                    assertFactory(factory).withContext(sqlExecutionContext).timestamp("ts").expectSize().returns(lastThree);
                    setLimitBindVariable(types[i], -3);
                    assertFactory(factory).withContext(sqlExecutionContext).timestamp("ts").expectSize().returns(firstThree);
                    setLimitBindVariable(types[i], 0);
                    assertFactory(factory).withContext(sqlExecutionContext).timestamp("ts").expectSize().returns(none);
                    setLimitBindVariable(types[i], minValues[i]);
                    assertFactory(factory).withContext(sqlExecutionContext).timestamp("ts").expectSize().returns(all);
                }
            }
        });
    }

    @Test
    public void testNegativeLimitBindVariablePastMaxNegativeLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 4);
        assertMemoryLeak(() -> {
            createJoinLimitTables();
            // a filter learns a bind variable's value only once it runs, and past the most rows it holds it reads all
            // of them forward and keeps the last ones
            bindVariableService.clear();
            bindVariableService.setLong(0, -5);
            assertQuery("SELECT i FROM t WHERE i > 5 LIMIT $1")
                    .noLeakCheck()
                    .withBatchPlanContaining("Limit", "limit: $1", "filter: i > 5")
                    .assertsPlanContaining("limit: -5", "Row forward scan");
            final String[] filters = {
                    "SELECT i FROM t WHERE i > 5",
                    "SELECT * FROM (SELECT i FROM t WHERE i > 5)",
                    "WITH a AS (SELECT i FROM t WHERE i > 5) SELECT * FROM a",
            };
            for (String query : filters) {
                printSql(query);
                final String all = sink.toString();
                try (RecordCursorFactory factory = select(query + " LIMIT $1")) {
                    for (long n : new long[]{-5, -3, -7}) {
                        bindVariableService.setLong(0, n);
                        assertFactory(factory).withContext(sqlExecutionContext).expectSize().returns(lastRows(all, (int) -n));
                    }
                }
            }
            final String[] joins = {
                    "SELECT a.ts, a.i, b.v FROM t a LEFT JOIN sp b ON a.l = b.l WHERE a.i > 5",
                    "SELECT a.ts, a.i, b.v FROM (SELECT * FROM t WHERE i > 5) a LEFT JOIN sp b ON a.l = b.l",
                    "SELECT a.ts, a.i, b.v FROM t a ASOF JOIN sp b ON (l) WHERE a.i > 5",
                    "SELECT a.ts, a.i, b.v FROM (SELECT * FROM t WHERE i > 5) a ASOF JOIN sp b ON (l)",
                    "SELECT a.ts, a.i, b.v FROM (SELECT * FROM t WHERE i > 5) a LT JOIN sp b ON (l)",
            };
            for (String query : joins) {
                printSql(query);
                final String all = sink.toString();
                bindVariableService.setLong(0, -5);
                try (RecordCursorFactory factory = select(query + " LIMIT $1")) {
                    for (long n : new long[]{-5, -3, -7}) {
                        bindVariableService.setLong(0, n);
                        assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().noRandomAccess().expectSize()
                                .returns(lastRows(all, (int) -n));
                    }
                }
            }
        });
    }

    @Test
    public void testNegativeLimitEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table y (sym symbol, ts timestamp) timestamp(ts) partition by day");

            assertQuery("y where sym = 'googl' limit -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("sym\tts\n");
        });
    }

    @Test
    public void testNegativeLimitMultipleOrderTermsHiddenKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v LONG) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00.000000Z', 5),
                        ('2024-01-01T00:00:00.000000Z', NULL),
                        ('2024-01-01T00:00:01.000000Z', 3),
                        ('2024-01-01T00:00:02.000000Z', 7),
                        ('2024-01-01T00:00:02.000000Z', NULL),
                        ('2024-01-01T00:00:02.000000Z', 1),
                        ('2024-01-01T00:00:03.000000Z', 4),
                        ('2024-01-01T00:00:03.000000Z', NULL)
                    """);
            assertQuery("SELECT v FROM t ORDER BY ts, v LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                Encode sort light
                                  keys: [ts, v]
                                    Encode sort light lo: 3 partiallySorted: true
                                      keys: [ts desc, v desc]
                                        PageFrame
                                            Row backward scan
                                            Frame backward scan on: t
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |  1 | └─Sort           |       |       1 |
                            |  2 |   └─Top K        |       |       1 |
                            |  3 |     └─Table Scan | t     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [v]
                              1 - keys: [ts, v]
                              2 - keys: [ts desc, v desc]
                                  limit: 3
                              3 - order: ts desc
                            """)
                    .returns("""
                            v
                            7
                            null
                            4
                            """);
            assertQuery("SELECT ts FROM t ORDER BY ts, v LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                Encode sort light
                                  keys: [ts, v]
                                    Encode sort light lo: 3 partiallySorted: true
                                      keys: [ts desc, v desc]
                                        PageFrame
                                            Row backward scan
                                            Frame backward scan on: t
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |  1 | └─Sort           |       |       1 |
                            |  2 |   └─Top K        |       |       1 |
                            |  3 |     └─Table Scan | t     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [ts]
                              1 - keys: [ts, v]
                              2 - keys: [ts desc, v desc]
                                  limit: 3
                              3 - order: ts desc
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts
                            2024-01-01T00:00:02.000000Z
                            2024-01-01T00:00:03.000000Z
                            2024-01-01T00:00:03.000000Z
                            """);
            assertQuery("SELECT v + 1 x, ts FROM t ORDER BY ts, v LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts
                            8\t2024-01-01T00:00:02.000000Z
                            null\t2024-01-01T00:00:03.000000Z
                            5\t2024-01-01T00:00:03.000000Z
                            """);
        });
    }

    @Test
    public void testNegativeLimitMultiplePageFramesNonPartitioned() throws Exception {
        // Here we verify that the implicit timestamp descending order is preserved
        // by negative limit clause even if it spans multiple page frames.

        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        final int N = 64 * 5;

        assertMemoryLeak(() -> {
            execute("create table y as (" +
                    "select" +
                    " cast(x as int) i," +
                    " to_timestamp('2018-01', 'yyyy-MM') + x * 120000000 timestamp" +
                    " from long_sequence(" + N + ")" +
                    ") timestamp(timestamp)");

            String query = "select * from y where i % 64 = 1 limit -1";
            String expected = """
                    i\ttimestamp
                    257\t2018-01-01T08:34:00.000000Z
                    """;
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);

            query = "select * from y where i % 64 = 1 limit -2";
            expected = """
                    i\ttimestamp
                    193\t2018-01-01T06:26:00.000000Z
                    257\t2018-01-01T08:34:00.000000Z
                    """;
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);

            query = "select * from y where i % 64 < 3 limit -5";
            expected = """
                    i\ttimestamp
                    194\t2018-01-01T06:28:00.000000Z
                    256\t2018-01-01T08:32:00.000000Z
                    257\t2018-01-01T08:34:00.000000Z
                    258\t2018-01-01T08:36:00.000000Z
                    320\t2018-01-01T10:40:00.000000Z
                    """;
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testNegativeLimitMultiplePageFramesPartitioned() throws Exception {
        // Here we verify that the implicit timestamp descending order is preserved
        // by negative limit clause even if it spans multiple page frames.

        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        final int N = 64 * 5;

        assertMemoryLeak(() -> {
            execute("create table y as (" +
                    "select" +
                    " cast(x as int) i," +
                    " to_timestamp('2018-01', 'yyyy-MM') + x * 120000000 timestamp" +
                    " from long_sequence(" + N + ")" +
                    ") timestamp(timestamp) partition by hour");

            String query = "select * from y where i % 64 = 1 limit -1";
            String expected = """
                    i\ttimestamp
                    257\t2018-01-01T08:34:00.000000Z
                    """;
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);

            query = "select * from y where i % 64 = 1 limit -2";
            expected = """
                    i\ttimestamp
                    193\t2018-01-01T06:26:00.000000Z
                    257\t2018-01-01T08:34:00.000000Z
                    """;
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);

            query = "select * from y where i % 64 < 3 limit -5";
            expected = """
                    i\ttimestamp
                    194\t2018-01-01T06:28:00.000000Z
                    256\t2018-01-01T08:32:00.000000Z
                    257\t2018-01-01T08:34:00.000000Z
                    258\t2018-01-01T08:36:00.000000Z
                    320\t2018-01-01T10:40:00.000000Z
                    """;
            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testNegativeLimitMultipleTOrderTermsRewriteInJoins() throws Exception {
        assertMemoryLeak(
                () -> {
                    execute("create table x as (select rnd_int() a, timestamp_sequence(0, 100) ts from long_sequence(100)) timestamp(ts)");
                    execute("create table y as (select rnd_int() a, timestamp_sequence(10, 100) ts from long_sequence(100)) timestamp(ts)");

                    assertQuery("y order by ts, a limit -10")
                            .timestamp("ts")
                            .expectSize()
                            .returns("""
                                    a\tts
                                    1100812407\t1970-01-01T00:00:00.009010Z
                                    -889224806\t1970-01-01T00:00:00.009110Z
                                    1362833895\t1970-01-01T00:00:00.009210Z
                                    576104460\t1970-01-01T00:00:00.009310Z
                                    -805434743\t1970-01-01T00:00:00.009410Z
                                    1503763988\t1970-01-01T00:00:00.009510Z
                                    -640305320\t1970-01-01T00:00:00.009610Z
                                    372462435\t1970-01-01T00:00:00.009710Z
                                    1751526583\t1970-01-01T00:00:00.009810Z
                                    -101516094\t1970-01-01T00:00:00.009910Z
                                    """);

                    // here the last order by (after join) confused the optimiser into removing ordering of
                    // the left part of as-of join
                    assertQuery("with cte as (select * from x order by ts, a desc limit -4) select * from (y order by ts, a limit -10) y asof join cte order by y.ts, y.a")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    ---------------------------------------------
                                    | Id | Operation          | Table | Workers |
                                    ---------------------------------------------
                                    |  0 | Projection         |       |       1 |
                                    |  1 | └─Asof Join Sweep  |       |       1 |
                                    |  2 |   ├─Sort           |       |       1 |
                                    |  3 |   │ └─Top K        |       |       1 |
                                    |  4 |   │   └─Table Scan | y     |       1 |
                                    |  5 |   └─Sort           |       |       1 |
                                    |  6 |     └─Top K        |       |       1 |
                                    |  7 |       └─Table Scan | x     |       1 |
                                    ---------------------------------------------
                                    
                                      0 - columns: [y.a, y.ts, cte.a AS a1, cte.ts AS ts1]
                                      2 - keys: [ts, a]
                                      3 - keys: [ts desc, a desc]
                                          limit: 10
                                      4 - order: ts desc
                                      5 - keys: [ts, a desc]
                                      6 - keys: [ts desc, a]
                                          limit: 4
                                      7 - order: ts desc
                                    
                                    Note
                                      - output ordered by ts
                                    """)
                            .assertsPlan("""
                                    Encode sort
                                      keys: [ts, a]
                                        SelectedRecord
                                            AsOf Join
                                                Encode sort light
                                                  keys: [ts, a]
                                                    Encode sort light lo: 10 partiallySorted: true
                                                      keys: [ts desc, a desc]
                                                        PageFrame
                                                            Row backward scan
                                                            Frame backward scan on: y
                                                Encode sort light
                                                  keys: [ts, a desc]
                                                    Encode sort light lo: 4 partiallySorted: true
                                                      keys: [ts desc, a]
                                                        PageFrame
                                                            Row backward scan
                                                            Frame backward scan on: x
                                    """);

                    // here the last order by (after join) confused the optimiser into removing ordering of
                    // the left part of lt-join. There could be an optimisation opportunity here to remove
                    assertQuery("with cte as (select * from x order by ts, a desc limit -4) select * from (y order by ts, a limit -10) y lt join cte order by y.ts, y.a")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    ---------------------------------------------
                                    | Id | Operation          | Table | Workers |
                                    ---------------------------------------------
                                    |  0 | Projection         |       |       1 |
                                    |  1 | └─Lt Join Sweep    |       |       1 |
                                    |  2 |   ├─Sort           |       |       1 |
                                    |  3 |   │ └─Top K        |       |       1 |
                                    |  4 |   │   └─Table Scan | y     |       1 |
                                    |  5 |   └─Sort           |       |       1 |
                                    |  6 |     └─Top K        |       |       1 |
                                    |  7 |       └─Table Scan | x     |       1 |
                                    ---------------------------------------------
                                    
                                      0 - columns: [y.a, y.ts, cte.a AS a1, cte.ts AS ts1]
                                      2 - keys: [ts, a]
                                      3 - keys: [ts desc, a desc]
                                          limit: 10
                                      4 - order: ts desc
                                      5 - keys: [ts, a desc]
                                      6 - keys: [ts desc, a]
                                          limit: 4
                                      7 - order: ts desc
                                    
                                    Note
                                      - output ordered by ts
                                    """)
                            .assertsPlan("""
                                    Encode sort
                                      keys: [ts, a]
                                        SelectedRecord
                                            Lt Join
                                                Encode sort light
                                                  keys: [ts, a]
                                                    Encode sort light lo: 10 partiallySorted: true
                                                      keys: [ts desc, a desc]
                                                        PageFrame
                                                            Row backward scan
                                                            Frame backward scan on: y
                                                Encode sort light
                                                  keys: [ts, a desc]
                                                    Encode sort light lo: 4 partiallySorted: true
                                                      keys: [ts desc, a]
                                                        PageFrame
                                                            Row backward scan
                                                            Frame backward scan on: x
                                    """);

                    // here the result of as-of join is not specifically ordered, but
                    // the plan for as-of join incorrect. The left side of the join is
                    // required to be presented in ascending timestamp order.
                    assertQuery("with cte as (select * from x order by ts, a desc limit -4) select * from (y order by ts, a limit -10) y asof join cte")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    ---------------------------------------------
                                    | Id | Operation          | Table | Workers |
                                    ---------------------------------------------
                                    |  0 | Projection         |       |       1 |
                                    |  1 | └─Asof Join Sweep  |       |       1 |
                                    |  2 |   ├─Sort           |       |       1 |
                                    |  3 |   │ └─Top K        |       |       1 |
                                    |  4 |   │   └─Table Scan | y     |       1 |
                                    |  5 |   └─Sort           |       |       1 |
                                    |  6 |     └─Top K        |       |       1 |
                                    |  7 |       └─Table Scan | x     |       1 |
                                    ---------------------------------------------
                                    
                                      0 - columns: [y.a, y.ts, cte.a AS a1, cte.ts AS ts1]
                                      2 - keys: [ts, a]
                                      3 - keys: [ts desc, a desc]
                                          limit: 10
                                      4 - order: ts desc
                                      5 - keys: [ts, a desc]
                                      6 - keys: [ts desc, a]
                                          limit: 4
                                      7 - order: ts desc
                                    
                                    Note
                                      - output ordered by ts
                                    """)
                            .assertsPlan("""
                                    SelectedRecord
                                        AsOf Join
                                            Encode sort light
                                              keys: [ts, a]
                                                Encode sort light lo: 10 partiallySorted: true
                                                  keys: [ts desc, a desc]
                                                    PageFrame
                                                        Row backward scan
                                                        Frame backward scan on: y
                                            Encode sort light
                                              keys: [ts, a desc]
                                                Encode sort light lo: 4 partiallySorted: true
                                                  keys: [ts desc, a]
                                                    PageFrame
                                                        Row backward scan
                                                        Frame backward scan on: x
                                    """);

                    // as-of data, timestamp order is asc
                    assertQuery("with cte as (select * from x order by ts, a desc limit -4) select * from (y order by ts, a limit -10) y lt join cte order by y.ts, y.a ")
                            .timestamp("ts")
                            .expectSize()
                            .returns("""
                                    a\tts\ta1\tts1
                                    1100812407\t1970-01-01T00:00:00.009010Z\tnull\t
                                    -889224806\t1970-01-01T00:00:00.009110Z\tnull\t
                                    1362833895\t1970-01-01T00:00:00.009210Z\tnull\t
                                    576104460\t1970-01-01T00:00:00.009310Z\tnull\t
                                    -805434743\t1970-01-01T00:00:00.009410Z\tnull\t
                                    1503763988\t1970-01-01T00:00:00.009510Z\tnull\t
                                    -640305320\t1970-01-01T00:00:00.009610Z\t-1538602195\t1970-01-01T00:00:00.009600Z
                                    372462435\t1970-01-01T00:00:00.009710Z\t-360860352\t1970-01-01T00:00:00.009700Z
                                    1751526583\t1970-01-01T00:00:00.009810Z\t-372268574\t1970-01-01T00:00:00.009800Z
                                    -101516094\t1970-01-01T00:00:00.009910Z\t-235358133\t1970-01-01T00:00:00.009900Z
                                    """);

                    assertQuery("with cte as (select * from x order by ts, a desc limit -4) select * from (y order by ts, a limit -10) y lt join cte order by y.ts desc, y.a ")
                            .timestampDesc("ts")
                            .expectSize()
                            .returns("""
                                    a\tts\ta1\tts1
                                    -101516094\t1970-01-01T00:00:00.009910Z\t-235358133\t1970-01-01T00:00:00.009900Z
                                    1751526583\t1970-01-01T00:00:00.009810Z\t-372268574\t1970-01-01T00:00:00.009800Z
                                    372462435\t1970-01-01T00:00:00.009710Z\t-360860352\t1970-01-01T00:00:00.009700Z
                                    -640305320\t1970-01-01T00:00:00.009610Z\t-1538602195\t1970-01-01T00:00:00.009600Z
                                    1503763988\t1970-01-01T00:00:00.009510Z\tnull\t
                                    -805434743\t1970-01-01T00:00:00.009410Z\tnull\t
                                    576104460\t1970-01-01T00:00:00.009310Z\tnull\t
                                    1362833895\t1970-01-01T00:00:00.009210Z\tnull\t
                                    -889224806\t1970-01-01T00:00:00.009110Z\tnull\t
                                    1100812407\t1970-01-01T00:00:00.009010Z\tnull\t
                                    """);

                    assertQuery("(select * from x order by ts, a desc limit -4)" +
                            " union all " +
                            "(select * from y order by ts, a limit -10)")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    -------------------------------------------
                                    | Id | Operation        | Table | Workers |
                                    -------------------------------------------
                                    |  0 | Union All        |       |       1 |
                                    |  1 | ├─Sort           |       |       1 |
                                    |  2 | │ └─Top K        |       |       1 |
                                    |  3 | │   └─Table Scan | x     |       1 |
                                    |  4 | └─Sort           |       |       1 |
                                    |  5 |   └─Top K        |       |       1 |
                                    |  6 |     └─Table Scan | y     |       1 |
                                    -------------------------------------------
                                    
                                      1 - keys: [ts, a desc]
                                      2 - keys: [ts desc, a]
                                          limit: 4
                                      3 - order: ts desc
                                      4 - keys: [ts, a]
                                      5 - keys: [ts desc, a desc]
                                          limit: 10
                                      6 - order: ts desc
                                    """)
                            .assertsPlan("""
                                    Union All
                                        Encode sort light
                                          keys: [ts, a desc]
                                            Encode sort light lo: 4 partiallySorted: true
                                              keys: [ts desc, a]
                                                PageFrame
                                                    Row backward scan
                                                    Frame backward scan on: x
                                        Encode sort light
                                          keys: [ts, a]
                                            Encode sort light lo: 10 partiallySorted: true
                                              keys: [ts desc, a desc]
                                                PageFrame
                                                    Row backward scan
                                                    Frame backward scan on: y
                                    """);

                    // last 4 + last 10 rows
                    assertQuery("(select * from x order by ts, a desc limit -4)" +
                            " union all " +
                            "(select * from y order by ts, a limit -10)")
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    a\tts
                                    -1538602195\t1970-01-01T00:00:00.009600Z
                                    -360860352\t1970-01-01T00:00:00.009700Z
                                    -372268574\t1970-01-01T00:00:00.009800Z
                                    -235358133\t1970-01-01T00:00:00.009900Z
                                    1100812407\t1970-01-01T00:00:00.009010Z
                                    -889224806\t1970-01-01T00:00:00.009110Z
                                    1362833895\t1970-01-01T00:00:00.009210Z
                                    576104460\t1970-01-01T00:00:00.009310Z
                                    -805434743\t1970-01-01T00:00:00.009410Z
                                    1503763988\t1970-01-01T00:00:00.009510Z
                                    -640305320\t1970-01-01T00:00:00.009610Z
                                    372462435\t1970-01-01T00:00:00.009710Z
                                    1751526583\t1970-01-01T00:00:00.009810Z
                                    -101516094\t1970-01-01T00:00:00.009910Z
                                    """);
                }
        );
    }

    @Test
    public void testNegativeLimitOnIndexedSymbolFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    "create table y as (" +
                            "select" +
                            " cast(x as int) i," +
                            " rnd_symbol('msft','ibm', 'googl') sym," +
                            " round(rnd_double(0), 3) price," +
                            " cast(x * 120000000 as timestamp) timestamp" +
                            " from long_sequence(30)" +
                            "), index(sym) timestamp(timestamp) partition by month"
            );

            execute("insert into y values (-3, 'googl', 1, to_timestamp('2001-01-01', 'yyyy-MM-dd'))");
            execute("insert into y values (-2, 'googl', 2, to_timestamp('2002-01-01', 'yyyy-MM-dd'))");
            execute("insert into y values (-1, 'googl', 3, to_timestamp('2003-01-01', 'yyyy-MM-dd'))");

            assertQuery("y where sym = 'googl' limit -3")
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns("""
                            i\tsym\tprice\ttimestamp
                            -3\tgoogl\t1.0\t2001-01-01T00:00:00.000000Z
                            -2\tgoogl\t2.0\t2002-01-01T00:00:00.000000Z
                            -1\tgoogl\t3.0\t2003-01-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testNegativeLimitOverIntervalJoinKeepsMasterRowCount() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::INT k FROM long_sequence(100))");
            final String query = "SELECT m.i, s.k FROM m JOIN s ON m.i = s.k WHERE m.ts IN '1970-01-02' LIMIT -2";
            final String lastRows = """
                    i\tk
                    46\t46
                    47\t47
                    """;
            try (RecordCursorFactory factory = select(query)) {
                // the join hashes s while m holds at least 250 rows, half its 500: dropping the days past 1970-01-11
                // leaves m 263 rows, and dropping 1970-01-11 too leaves it 239
                execute("ALTER TABLE m DROP PARTITION WHERE ts >= '1970-01-12'");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor(lastRows, cursor, factory.getMetadata(), true);
                }
                execute("ALTER TABLE m DROP PARTITION WHERE ts >= '1970-01-11'");
                try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected the row count of m to outdate the plan");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "table row count has changed [table=m]");
                }
            }
            assertQuery(query).noLeakCheck().noRandomAccess().expectSize().returns(lastRows);
        });
    }

    @Test
    public void testNegativeLimitOverIntervalJoinKeepsSlaveHashedWhileSmaller() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::INT k FROM long_sequence(100))");
            final String query = "SELECT m.i, s.k FROM m JOIN s ON m.i = s.k WHERE m.ts IN '1970-01-02' LIMIT -2";
            final String lastRows = """
                    i\tk
                    46\t46
                    47\t47
                    """;
            // the scan of the interval tells the join no row count, so the join hashes s, which holds fewer rows than the
            // table of m, and the LIMIT reads the last rows of the interval first
            assertQuery(query).noLeakCheck().noRandomAccess().expectSize().withPlan("""
                            Limit value: -2 skip-rows: baseRows-2 take-rows-max: 2
                                SelectedRecord
                                    Hash Join Light
                                      condition: s.k=m.i
                                        Last Rows
                                          limit: 2
                                            PageFrame
                                                Row backward scan
                                                Interval backward scan on: m
                                                  intervals: [("1970-01-02T00:00:00.000000Z","1970-01-02T23:59:59.999999Z")]
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: s
                            """)
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Limit               |       |       1 |
                            |  1 | └─Projection        |       |       1 |
                            |* 2 |   └─Hash Join       |       |       1 |
                            |* 3 |     ├─Interval Scan | m     |       1 |
                            |  4 |     └─Hash Build    |       |       1 |
                            |  5 |       └─Table Scan  | s     |       1 |
                            ----------------------------------------------
                            
                              0 - limit: -2
                              1 - columns: [m.i, s.k]
                              2 - condition: m.i = s.k
                              3 - intervals: ts in [1970-01-02, 1970-01-03)
                            """)
                    .returns(lastRows);
            try (RecordCursorFactory factory = select(query)) {
                // the choice holds while s holds at most 500 rows, twice the 250 rows m keeps at least
                execute("INSERT INTO s SELECT (x + 100)::INT FROM long_sequence(400)");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor(lastRows, cursor, factory.getMetadata(), true);
                }
                execute("INSERT INTO s VALUES (1_000)");
                try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected the row count of s to outdate the plan");
                } catch (TableReferenceOutOfDateException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "table row count has changed [table=s]");
                }
            }
            // compiled again, the join hashes the interval of m, as the table of m holds fewer rows than s
            assertQuery(query).noLeakCheck().noRandomAccess().expectSize().withPlan("""
                            Limit value: -2 skip-rows: baseRows-2 take-rows-max: 2
                                SelectedRecord
                                    Hash Join Light
                                      condition: s.k=m.i
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: s
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: m
                                                  intervals: [("1970-01-02T00:00:00.000000Z","1970-01-02T23:59:59.999999Z")]
                            """)
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation             | Table | Workers |
                            ------------------------------------------------
                            |  0 | Limit                 |       |       1 |
                            |  1 | └─Projection          |       |       1 |
                            |* 2 |   └─Hash Join         |       |       1 |
                            |  3 |     ├─Table Scan      | s     |       1 |
                            |  4 |     └─Hash Build      |       |       1 |
                            |* 5 |       └─Interval Scan | m     |       1 |
                            ------------------------------------------------
                            
                              0 - limit: -2
                              1 - columns: [m.i, s.k]
                              2 - condition: m.i = s.k
                              5 - intervals: ts in [1970-01-02, 1970-01-03)
                            """)
                    .returns(lastRows);
        });
    }

    @Test
    public void testNegativeLimitOverIntervalJoinOfRuntimeLimitedSlave() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, ((x - 1) * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE e (i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::INT k FROM long_sequence(201))");
            // The LIMIT of s, whose count only execution reads, bounds no row of m, so the join never hashes m, whatever
            // the row counts of the tables: it hashes s, which holds more than twice the rows of m, and keeps no row
            // count, and so it does over e, which holds none.
            bindVariableService.clear();
            bindVariableService.setLong(0, 50);
            bindVariableService.setLong(1, 3);
            final String join = "SELECT m.i, s.k FROM m JOIN (SELECT k FROM s LIMIT $1) s ON m.i = s.k WHERE m.ts IN '1970-01-01'";
            final String lastRows = """
                    i\tk
                    23\t23
                    24\t24
                    """;
            assertQuery(join + " LIMIT -2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval backward scan on: m")
                    .withBatchPlanContaining("Limit", "limit: -2", "Hash Join", "Interval Scan")
                    .returns(lastRows);
            assertQuery(join + " LIMIT $2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            i\tk
                            1\t1
                            2\t2
                            3\t3
                            """);
            assertQuery("SELECT e.i, s.k FROM e JOIN (SELECT k FROM s LIMIT $1) s ON e.i = s.k WHERE e.ts IN '1970-01-01' LIMIT -2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval backward scan on: e")
                    .withBatchPlanContaining("Limit", "limit: -2", "Hash Join", "Interval Scan")
                    .returns("i\tk\n");
            try (RecordCursorFactory factory = select(join + " LIMIT -2")) {
                execute("INSERT INTO s SELECT (x + 201)::INT FROM long_sequence(800)");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    assertCursor(lastRows, cursor, factory.getMetadata(), true);
                }
            }
        });
    }

    @Test
    public void testNegativeLimitOverJoinAfterFoldedFalseStep() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s1 AS (SELECT x::INT k FROM long_sequence(10))");
            execute("CREATE TABLE s2 AS (SELECT x::INT k FROM long_sequence(10))");
            // The WHERE clause rejects the rows the LEFT JOIN of s1 extends with NULL, so the join keeps none, as its ON
            // clause folds to false, and the join of s2 reads a master that holds no rows, over a scan of the whole of m
            // and over a scan of an interval of it.
            for (String key : new String[]{"m.i", "s1.k"}) {
                for (String filter : new String[]{"", " WHERE m.ts IN '1970-01-01'"}) {
                    assertQuery("SELECT * FROM (SELECT m.ts, s1.k k1, s2.k k2 FROM m LEFT JOIN s1 ON m.i = s1.k AND false JOIN s2 ON "
                            + key + " = s2.k" + filter + ") WHERE k1 IS NOT NULL LIMIT -2")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("ts\tk1\tk2\n");
                }
            }
        });
    }

    @Test
    public void testNegativeLimitOverJoinBuildsSlaveOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT (100 + x)::INT k FROM long_sequence(3))");
            execute("CREATE TABLE sn AS (SELECT (2_000 + x)::INT k FROM long_sequence(3))");
            // the slave filter counts the slave rows each build of the hash table reads; the master filter returns
            // older rows under the open join until the join emits two rows
            final String query = "SELECT m.i, s.k FROM m JOIN (SELECT k FROM s WHERE test_latched_counter()) s ON m.i = s.k WHERE m.i > 0 LIMIT -2";
            assertSlaveRowReads(query, 3);
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -2 skip-rows: baseRows-2 take-rows-max: 2
                                SelectedRecord
                                    Hash Join Light
                                      condition: s.k=m.i
                                        Async JIT Filter workers: 1
                                          limit: 2
                                          filter: 0<i
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: m
                                        Hash
                                            Async Filter workers: 1
                                              filter: test_latched_counter()
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: s
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Limit                |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |* 2 |   └─Hash Join        |       |       1 |
                            |* 3 |     ├─Table Scan     | m     |       1 |
                            |  4 |     └─Hash Build     |       |       1 |
                            |* 5 |       └─Filter       |       |       1 |
                            |  6 |         └─Table Scan | s     |       1 |
                            -----------------------------------------------
                            
                              0 - limit: -2
                              1 - columns: [m.i, s.k]
                              2 - condition: m.i = s.k
                              3 - filter: m.i > 0
                              5 - filter: test_latched_counter() AND k > 0
                            """)
                    .returns("""
                            i\tk
                            102\t102
                            103\t103
                            """);
            final String noMatch = "SELECT m.i, s.k FROM m JOIN (SELECT k FROM sn WHERE test_latched_counter()) s ON m.i = s.k WHERE m.i > 0 LIMIT -1";
            assertSlaveRowReads(noMatch, 3);
            assertQuery(noMatch)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("i\tk\n");
        });
    }

    @Test
    public void testNegativeLimitOverJoinFilterFailsOnOlderFrames() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 4);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT (2_000 + x)::INT k FROM long_sequence(3))");
            // no master row joins, so the master filter reads every master row: the last ones, the longer suffix it
            // reads again, and the older page frames; it fails on whichever of them holds the faulting row
            final int[] failingCall = new int[1];
            final boolean[] isDisconnecting = new boolean[1];
            final TestLatchedCounterFunctionFactory.Callback callback = new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    if (count == failingCall[0]) {
                        throw isDisconnecting[0] ? CairoException.queryDisconnected(-1) : CairoException.nonCritical().put("injected filter failure");
                    }
                    return true;
                }
            };
            TestLatchedCounterFunctionFactory.reset(callback);
            final String query = "SELECT m.i, s.k FROM (SELECT * FROM m WHERE i > 0 AND test_latched_counter()) m JOIN s ON m.i = s.k LIMIT -1";
            assertQuery(query).noLeakCheck().withBatchPlanContaining("Limit", "limit: -1", "Hash Join").assertsPlanContaining("limit: 1");
            try (RecordCursorFactory factory = select(query)) {
                for (int call : new int[]{1, 11, 41, 301, 500}) {
                    for (boolean isDisconnect : new boolean[]{false, true}) {
                        failingCall[0] = call;
                        isDisconnecting[0] = isDisconnect;
                        TestLatchedCounterFunctionFactory.reset(callback);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            cursor.hasNext();
                            Assert.fail();
                        } catch (CairoException e) {
                            if (isDisconnect) {
                                Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION, e.getInterruptionReason());
                                TestUtils.assertContains(e.getFlyweightMessage(), "remote disconnected, query aborted");
                            } else {
                                TestUtils.assertContains(e.getFlyweightMessage(), "injected filter failure");
                            }
                        }
                    }
                }
                failingCall[0] = 0;
                assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("i\tk\n");
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testNegativeLimitOverJoinOfEmptyIntervalReadsNoSlaveRows() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x::INT k FROM long_sequence(100))");
            // the slave filters count the slave rows the joins read: an interval that holds no master row, after the
            // last one, before the first one or between two of them, leaves the slaves unread, as a master filter that
            // keeps no row does
            final String s = "(SELECT k FROM s WHERE test_latched_counter()) s";
            final String[] joins = {
                    "SELECT m.i, s.k FROM m JOIN " + s + " ON m.i = s.k",
                    "SELECT m.i, s2.k FROM m JOIN " + s + " ON m.i = s.k JOIN (SELECT k FROM s WHERE test_latched_counter()) s2 ON m.i = s2.k",
            };
            final String[] intervals = {
                    "m.ts IN '2100'",
                    "m.ts > '2100-01-01'",
                    "m.ts < '1969-01-01'",
                    "m.ts BETWEEN '1970-01-02T00:10' AND '1970-01-02T00:50'",
            };
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (String join : joins) {
                    for (String interval : intervals) {
                        for (String limit : new String[]{" LIMIT -3", " LIMIT -5, -2"}) {
                            final String query = join + " WHERE " + interval + limit;
                            assertQuery(query).noLeakCheck().noRandomAccess().expectSize().fullFatJoins(isFullFat).returns("i\tk\n");
                            assertReadsNoCountedRows(query, isFullFat);
                        }
                    }
                }
                // an interval that holds master rows hashes each slave once and returns the last rows it joins
                for (String join : joins) {
                    final String query = join + " WHERE m.ts BETWEEN '1970-01-01' AND '1970-01-04T23:00' LIMIT -3";
                    assertQuery(query).noLeakCheck().noRandomAccess().expectSize().fullFatJoins(isFullFat).returns("""
                            i\tk
                            93\t93
                            94\t94
                            95\t95
                            """);
                }
            }
            for (int i = 0; i < joins.length; i++) {
                assertSlaveRowReads(joins[i] + " WHERE m.ts BETWEEN '1970-01-01' AND '1970-01-04T23:00' LIMIT -3", 100 * (i + 1));
            }
        });
    }

    @Test
    public void testNegativeLimitOverJoinOfEmptyMasterReadsNoSlaveRows() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT (500 + x)::INT k FROM long_sequence(100))");
            // the slave filter counts the slave rows the join reads: no master row passes the master filter, so
            // nothing reads one; once the oldest partition holds a master row, the same queries read the slave once
            final String s = "(SELECT k FROM s WHERE test_latched_counter()) s";
            final String[] joins = {
                    "SELECT m.i, s.k FROM m JOIN " + s + " ON m.i = s.k WHERE m.i > 500 LIMIT -3",
                    "SELECT m.i, s.k FROM m JOIN " + s + " ON m.i = s.k WHERE m.i > 500 LIMIT -3, -1",
            };
            final String[] joinedRows = {
                    """
                    i\tk
                    550\t550
                    """,
                    "i\tk\n",
            };
            for (boolean isFullFat : new boolean[]{false, true}) {
                execute("CREATE TABLE m AS (SELECT x::INT i, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
                final RecordCursorFactory[] factories = new RecordCursorFactory[joins.length];
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    for (int i = 0; i < joins.length; i++) {
                        assertQuery(joins[i]).noLeakCheck().noRandomAccess().expectSize().fullFatJoins(isFullFat).returns("i\tk\n");
                        assertReadsNoCountedRows(joins[i], isFullFat);
                        factories[i] = compileWithFullFatJoins(compiler, joins[i], isFullFat);
                        assertSlaveRowReads(factories[i], 0, "i\tk\n");
                    }
                    execute("INSERT INTO m VALUES (550, '1970-01-01T00:30')");
                    for (int i = 0; i < joins.length; i++) {
                        assertSlaveRowReads(factories[i], 100, joinedRows[i]);
                        assertQuery(joins[i]).noLeakCheck().noRandomAccess().expectSize().fullFatJoins(isFullFat).returns(joinedRows[i]);
                    }
                } finally {
                    Misc.free(factories);
                }
                execute("DROP TABLE m");
            }
        });
    }

    @Test
    public void testNegativeLimitOverJoinOfEmptyTableReadsNoMasterRows() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (k INT)");
            execute("CREATE TABLE c AS (SELECT x::INT c FROM long_sequence(500))");
            // the master filter counts the master rows it reads: no master row joins an empty table, so nothing reads
            // one; once the table holds a row, the same queries read back to the master row that joins it
            final String m = "(SELECT * FROM m WHERE i > 0 AND test_latched_counter()) m";
            final String[] joins = {
                    "SELECT m.i, s.k FROM " + m + " JOIN s ON m.i = s.k",
                    "SELECT m.i, s.k FROM " + m + " JOIN s ON m.i = s.k JOIN c ON m.i = c.c",
                    "SELECT m.i, s.k FROM " + m + " JOIN c ON m.i = c.c JOIN s ON m.i = s.k",
            };
            final String crossJoin = "SELECT m.i, s.k FROM " + m + " CROSS JOIN s LIMIT -1";
            final String noRows = "i\tk\n";
            final String joinedRow = """
                    i\tk
                    10\t10
                    """;
            for (boolean isFullFat : new boolean[]{false, true}) {
                for (String join : joins) {
                    final String lastRow = join + " LIMIT -1";
                    assertQuery(lastRow).noLeakCheck().noRandomAccess().expectSize().fullFatJoins(isFullFat).returns(noRows);
                    assertReadsNoCountedRows(lastRow, isFullFat);
                    assertReadsNoCountedRows(join, isFullFat);
                    assertReadsNoCountedRows(join + " LIMIT 1, 3", isFullFat);
                }
                assertQuery(crossJoin).noLeakCheck().noRandomAccess().expectSize().returns(noRows);
                assertReadsNoCountedRows(crossJoin, isFullFat);

                try (
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory factory = compileWithFullFatJoins(compiler, joins[0] + " LIMIT -1", isFullFat)
                ) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse(cursor.hasNext());
                    }
                    execute("INSERT INTO s VALUES (10)");
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(10, cursor.getRecord().getInt(0));
                        Assert.assertEquals(10, cursor.getRecord().getInt(1));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
                for (String join : joins) {
                    assertQuery(join + " LIMIT -1").noLeakCheck().noRandomAccess().expectSize().fullFatJoins(isFullFat).returns(joinedRow);
                }
                assertQuery(crossJoin).noLeakCheck().noRandomAccess().expectSize().returns("""
                        i\tk
                        500\t10
                        """);
                execute("TRUNCATE TABLE s");
            }
        });
    }

    @Test
    public void testNegativeLimitOverJoinPastMaxNegativeLimitBuildsSlaveOnce() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 100);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT (100 + x)::INT k FROM long_sequence(3))");
            // the last 100 filtered master rows, the most the master filter holds, join no slave row, so the master
            // filter goes on to older page frames under the same hash table
            final String query = "SELECT m.i, s.k FROM m JOIN (SELECT k FROM s WHERE test_latched_counter()) s ON m.i = s.k WHERE m.i > 0 LIMIT -2";
            assertSlaveRowReads(query, 3);
            assertQuery(query)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            i\tk
                            102\t102
                            103\t103
                            """);
        });
    }

    @Test
    public void testNegativeLimitOverJoinReadsOlderFrames() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 4);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, x % 7 l, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT (x * 37)::INT k, x % 7 l, x v, (x * 133_200_000_000 + 500_000)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE c AS (SELECT x::INT c FROM long_sequence(2))");
            // past the last four filtered master rows, the most the master filter holds, the LIMIT reads ranges of
            // older page frames under the open join, the first of them cut at the oldest master row read before; the
            // keyed LT join, which scans its slave from the first row on each rewind, runs once over every master row
            final String[] joins = {
                    "SELECT m.i, s.v FROM m JOIN s ON m.i = s.k WHERE m.l > 0",
                    "SELECT m.i, s.v FROM m JOIN s ON m.i = s.k AND m.l = s.l WHERE m.l > 0 AND s.v > 2",
                    "SELECT m.i, s.v FROM m LEFT JOIN s ON m.i = s.k WHERE m.l > 0 AND s.v > 2",
                    "SELECT m.i, s.v FROM m ASOF JOIN s ON (l) WHERE m.l > 0 AND s.v > 8",
                    "SELECT m.i, s.v FROM m LT JOIN s ON (l) WHERE m.l > 0 AND s.v > 8",
                    "SELECT m.i, s.v FROM m CROSS JOIN s WHERE m.l > 0 AND m.i = s.k + 1",
                    "SELECT m.i, s.v FROM m JOIN s ON m.i > s.k AND m.i < s.k + 3 WHERE m.l > 0",
                    "SELECT m.i, s.v, c.c FROM m JOIN s ON m.i = s.k CROSS JOIN c WHERE m.l > 0",
            };
            for (String join : joins) {
                printSql(join);
                final String all = sink.toString();
                for (int n = 1; n < 5; n++) {
                    final String query = join + " LIMIT -" + n;
                    if (join.contains(" LT JOIN ")) {
                        assertQuery(query).noLeakCheck().withBatchPlanContaining("Limit", "limit: -" + n).assertsPlanNotContaining("limit: ");
                    } else {
                        assertQuery(query).noLeakCheck().withBatchPlanContaining("Limit", "limit: -" + n).assertsPlanContaining("limit: " + n);
                    }
                    assertQuery(query).noLeakCheck().noRandomAccess().expectSize().returns(lastRows(all, n));
                    assertQuery(query).noLeakCheck().noRandomAccess().expectSize().fullFatJoins().returns(lastRows(all, n));
                }
            }
        });
    }

    @Test
    public void testNegativeLimitOverJoinReadsOlderFramesBuildsSlaveOnce() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 4);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE sn AS (SELECT (2_000 + x)::INT k FROM long_sequence(3))");
            execute("CREATE TABLE sf AS (SELECT CASE WHEN x = 2 THEN 5 ELSE 2_000 + x END::INT k FROM long_sequence(3))");
            execute("CREATE TABLE st AS (SELECT CASE WHEN x = 2 THEN 498 ELSE 2_000 + x END::INT k FROM long_sequence(3))");
            // the slave filter counts the slave rows each build of the hash table reads: one build serves the last
            // master rows, the longer suffix and every range of older page frames
            final String[] slaves = {"sn", "sf", "st"};
            final String[] expected = {"i\tk\n", "i\tk\n5\t5\n", "i\tk\n498\t498\n"};
            for (int i = 0; i < slaves.length; i++) {
                final String query = "SELECT m.i, s.k FROM m JOIN (SELECT k FROM " + slaves[i] + " WHERE test_latched_counter()) s ON m.i = s.k WHERE m.i > 0 LIMIT -1";
                assertSlaveRowReads(query, 3);
                assertQuery(query).noLeakCheck().noRandomAccess().expectSize().returns(expected[i]);
            }
        });
    }

    @Test
    public void testNegativeLimitOverJoinReturnsLastRowsOfOldMasterRows() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 4);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (k INT, v INT)");
            execute("INSERT INTO s VALUES (5, 1), (5, 2), (5, 3), (7, 4), (7, 5), (300, 6), (499, 7)");
            // one of the last four master rows joins, then master rows 300, 7 and 5, which join several slave rows
            // each, so the last rows start inside the rows of the oldest master row the LIMIT keeps
            final String join = "SELECT m.i, s.v FROM m JOIN s ON m.i = s.k WHERE m.i > 0";
            assertQuery(join)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            i\tv
                            5\t3
                            5\t2
                            5\t1
                            7\t5
                            7\t4
                            300\t6
                            499\t7
                            """);
            assertQuery(join + " LIMIT -4")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            i\tv
                            7\t5
                            7\t4
                            300\t6
                            499\t7
                            """);
            printSql(join, false);
            final String all = sink.toString();
            printSql(join, true);
            final String allFullFat = sink.toString();
            for (int n = 1; n < 5; n++) {
                assertQuery(join + " LIMIT -" + n).noLeakCheck().noRandomAccess().expectSize().returns(lastRows(all, n));
                assertQuery(join + " LIMIT -" + n).noLeakCheck().noRandomAccess().expectSize().fullFatJoins().returns(lastRows(allFullFat, n));
            }
        });
    }

    @Test
    public void testNegativeLimitOverJoinKeepsSmallerMasterDriving() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 4);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT 5 k, x::INT v FROM long_sequence(1_000))");
            // the master holds fewer rows than the slave, but its filter returns the last master rows, which the LIMIT
            // reads in master order, so the master drives the join
            assertQuery("SELECT m.i, s.v FROM m JOIN s ON m.i = s.k WHERE m.i > 0 LIMIT -2")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -2 skip-rows: baseRows-2 take-rows-max: 2
                                SelectedRecord
                                    Hash Join Light
                                      condition: s.k=m.i
                                        Async JIT Filter workers: 1
                                          limit: 2
                                          filter: 0<i
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: m
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: s
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |* 3 |     ├─Table Scan   | m     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |* 5 |       └─Table Scan | s     |       1 |
                            ---------------------------------------------
                            
                              0 - limit: -2
                              1 - columns: [m.i, s.v]
                              2 - condition: m.i = s.k
                              3 - filter: m.i > 0
                              5 - filter: s.k > 0
                            """)
                    .returns("""
                            i\tv
                            5\t2
                            5\t1
                            """);
        });
    }

    @Test
    public void testNegativeLimitOverJoinSkipsRowsOfOldMasterRow() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 4);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT 5 k, x::INT v FROM long_sequence(1_000))");
            execute("CREATE TABLE c AS (SELECT x::INT c FROM long_sequence(3))");
            // only master row 5 joins, to 1_000 slave rows; the LIMIT reads the first of them and skips the others by
            // their count, through a hash join and through a cross join over it. The master holds more rows than the
            // slave, so the join without the LIMIT hashes the slave too and returns the rows in the same order.
            final String[] joins = {
                    "SELECT m.i, s.v FROM m JOIN s ON m.i = s.k WHERE m.i > 0",
                    "SELECT m.i, s.v, c.c FROM m JOIN s ON m.i = s.k CROSS JOIN c WHERE m.i > 0",
            };
            for (String join : joins) {
                printSql(join);
                final String all = sink.toString();
                for (int n = 1; n < 5; n++) {
                    final String query = join + " LIMIT -" + n;
                    try (RecordCursorFactory factory = select(query)) {
                        assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(lastRows(all, n));
                        if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                            // LimitRecordCursorFactory.getWalkedRowCount() is specific to the legacy physical limit factory.
                            RecordCursorFactory limit = factory;
                            while (!(limit instanceof LimitRecordCursorFactory)) {
                                limit = limit.getBaseFactory();
                            }
                            Assert.assertEquals(1, ((LimitRecordCursorFactory) limit).getWalkedRowCount());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testNegativeLimitOverJoinsReturnsLastJoinedRows() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 100);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, x % 7 l, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT (x * 37)::INT k, x % 7 l, x v, (x * 37_000_000 + 500_000)::TIMESTAMP ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
            // each join emits rows for some master rows only, so a LIMIT reads a growing suffix of the master rows under
            // the open join, and past the 100 rows the master filter holds, all of them; the keyed LT join, which scans
            // its slave from the first row on each rewind, runs once over every master row
            final String[] joins = {
                    "SELECT m.i, s.v FROM m JOIN s ON m.i = s.k WHERE m.l > 0",
                    "SELECT m.i, s.v FROM m JOIN s ON m.i = s.k AND m.l = s.l WHERE m.l > 0 AND s.v > 2",
                    "SELECT m.i, s.v FROM m LEFT JOIN s ON m.i = s.k WHERE m.l > 0 AND s.v > 2",
                    "SELECT m.i, s.v FROM m ASOF JOIN s ON (l) WHERE m.l > 0 AND s.v > 18",
                    "SELECT m.i, s.v FROM m LT JOIN s ON (l) WHERE m.l > 0 AND s.v > 18",
                    "SELECT m.i, s.v FROM m CROSS JOIN s WHERE m.l > 0 AND m.i = s.k + 1",
                    "SELECT m.i, s.v FROM m JOIN s ON m.i > s.k AND m.i < s.k + 3 WHERE m.l > 0",
            };
            for (String join : joins) {
                printSql(join);
                final String all = sink.toString();
                for (int n : new int[]{1, 3, 64, 100}) {
                    final String query = join + " LIMIT -" + n;
                    if (join.contains(" LT JOIN ")) {
                        assertQuery(query).noLeakCheck().withBatchPlanContaining("Limit", "limit: -" + n).assertsPlanNotContaining("limit: ");
                    } else {
                        assertQuery(query).noLeakCheck().withBatchPlanContaining("Limit", "limit: -" + n).assertsPlanContaining("limit: " + n);
                    }
                    assertQuery(query).noLeakCheck().noRandomAccess().expectSize().returns(lastRows(all, n));
                    assertQuery(query).noLeakCheck().noRandomAccess().expectSize().fullFatJoins().returns(lastRows(all, n));
                }
            }
        });
    }

    @Test
    public void testNegativeLimitPastMaxNegativeLimitOverFilteredInputs() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 4);
        assertMemoryLeak(() -> {
            createJoinLimitTables();
            execute("CREATE TABLE c AS (SELECT x::INT c FROM long_sequence(2))");
            // no filter can hold the last five rows, so each LIMIT reads all rows of its input
            final String lastFive = """
                    i
                    16
                    17
                    18
                    19
                    20
                    """;
            assertQuery("SELECT * FROM (SELECT i FROM t WHERE i > 5) LIMIT -5")
                    .noLeakCheck()
                    .expectSize()
                    .returns(lastFive);
            assertQuery("SELECT i FROM t WHERE i > 5 LIMIT -5")
                    .noLeakCheck()
                    .expectSize()
                    .returns(lastFive);
            final String innerLastFive = """
                    ts\tl\tv
                    1970-01-01T00:00:15.000000Z\t0\t100
                    1970-01-01T00:00:16.000000Z\t1\t102
                    1970-01-01T00:00:17.000000Z\t2\t103
                    1970-01-01T00:00:20.000000Z\t0\t101
                    1970-01-01T00:00:20.000000Z\t0\t100
                    """;
            assertQuery("SELECT a.ts, a.l, b.v FROM (SELECT * FROM t WHERE i > 5) a JOIN sp b ON a.l = b.l LIMIT -5")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .expectSize()
                    .returns(innerLastFive);
            assertQuery("WITH a AS (SELECT * FROM t WHERE i > 5) SELECT a.ts, a.l, b.v FROM a JOIN sp b ON a.l = b.l LIMIT -5")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .expectSize()
                    .returns(innerLastFive);
            assertQuery("SELECT a.i, b.v FROM (SELECT * FROM t WHERE i > 5) a LEFT JOIN sp b ON a.l = b.l LIMIT -5")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            i\tv
                            17\t103
                            18\tnull
                            19\tnull
                            20\t101
                            20\t100
                            """);
            assertQuery("SELECT a.i, c.c FROM (SELECT * FROM t WHERE i > 5) a CROSS JOIN c LIMIT -5")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            i\tc
                            18\t2
                            19\t1
                            19\t2
                            20\t1
                            20\t2
                            """);
            assertQuery("SELECT a.i, b.v, c.c FROM (SELECT * FROM t WHERE i > 5) a JOIN sp b ON a.l = b.l CROSS JOIN c LIMIT -5")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            i\tv\tc
                            17\t103\t2
                            20\t101\t1
                            20\t101\t2
                            20\t100\t1
                            20\t100\t2
                            """);

            // a filter learns a bind variable's value only once it runs, and reads all rows past the most it holds
            bindVariableService.clear();
            bindVariableService.setLong(0, -5);
            assertQuery("SELECT a.ts, a.l, b.v FROM (SELECT * FROM t WHERE i > 5) a JOIN sp b ON a.l = b.l LIMIT $1")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .expectSize()
                    .returns(innerLastFive);
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT $1")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .expectSize()
                    .returns(innerLastFive);
            assertQuery("SELECT a.i, c.c FROM (SELECT * FROM t WHERE i > 5) a CROSS JOIN c LIMIT $1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            i\tc
                            18\t2
                            19\t1
                            19\t2
                            20\t1
                            20\t2
                            """);
        });
    }

    @Test
    public void testNegativeLimitReachesAsOfJoinMasterUnderSlaveFilter() throws Exception {
        assertMemoryLeak(() -> {
            createJoinLimitTables();
            // the slave filter rejects the master rows 18 and 19
            assertQuery("SELECT a.ts, a.l, b.v FROM t a ASOF JOIN sp b ON (l) WHERE a.i > 5 AND b.v > 100 LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                SelectedRecord
                                    Filter filter: 100<b.v
                                        AsOf Join Fast
                                          condition: b.l=a.l
                                            Async JIT Filter workers: 1
                                              limit: 3
                                              filter: 5<i
                                                PageFrame
                                                    Row backward scan
                                                    Frame backward scan on: t
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            -------------------------------------------------------
                            | Id | Operation                    | Table | Workers |
                            -------------------------------------------------------
                            |  0 | Limit                        |       |       1 |
                            |  1 | └─Projection                 |       |       1 |
                            |* 2 |   └─Filter                   |       |       1 |
                            |* 3 |     └─Asof Join Frame Lookup |       |       1 |
                            |* 4 |       ├─Table Scan           | t     |       1 |
                            |  5 |       └─Table Scan           | sp    |       1 |
                            -------------------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - filter: b.v > 100
                              3 - condition: a.l = b.l
                              4 - filter: a.i > 5
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:16.000000Z\t1\t102
                            1970-01-01T00:00:17.000000Z\t2\t103
                            1970-01-01T00:00:20.000000Z\t0\t101
                            """);
            // the keyed LT join scans its slave from the first row, which a rewind over older master rows would read
            // again, so the LIMIT runs the join once over every master row
            assertQuery("SELECT a.ts, a.l, b.v FROM t a LT JOIN sp b ON (l) WHERE a.i > 5 AND b.v > 100 LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                SelectedRecord
                                    Filter filter: 100<b.v
                                        Lt Join Light
                                          condition: b.l=a.l
                                            Async JIT Filter workers: 1
                                              filter: 5<i
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------------
                            | Id | Operation                  | Table | Workers |
                            -----------------------------------------------------
                            |  0 | Limit                      |       |       1 |
                            |  1 | └─Projection               |       |       1 |
                            |* 2 |   └─Filter                 |       |       1 |
                            |* 3 |     └─Lt Join Frame Lookup |       |       1 |
                            |* 4 |       ├─Table Scan         | t     |       1 |
                            |  5 |       └─Table Scan         | sp    |       1 |
                            -----------------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - filter: b.v > 100
                              3 - condition: a.l = b.l
                              4 - filter: a.i > 5
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:16.000000Z\t1\t102
                            1970-01-01T00:00:17.000000Z\t2\t103
                            1970-01-01T00:00:20.000000Z\t0\t101
                            """);
        });
    }

    @Test
    public void testNegativeLimitReachesInnerJoinMaster() throws Exception {
        assertMemoryLeak(() -> {
            createJoinLimitTables();
            // of the last three filtered master rows, only the last one matches the slave, twice
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT -3")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                SelectedRecord
                                    Hash Join Light
                                      condition: b.l=a.l
                                        Async JIT Filter workers: 1
                                          limit: 3
                                          filter: 5<i
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: t
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |* 3 |     ├─Table Scan   | t     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | sp    |       1 |
                            ---------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - condition: a.l = b.l
                              3 - filter: a.i > 5
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:17.000000Z\t2\t103
                            1970-01-01T00:00:20.000000Z\t0\t101
                            1970-01-01T00:00:20.000000Z\t0\t100
                            """);
            // the first of the last five rows is the last row the master row 15 joins
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT -5")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:15.000000Z\t0\t100
                            1970-01-01T00:00:16.000000Z\t1\t102
                            1970-01-01T00:00:17.000000Z\t2\t103
                            1970-01-01T00:00:20.000000Z\t0\t101
                            1970-01-01T00:00:20.000000Z\t0\t100
                            """);
            // the join emits 12 rows from all 15 filtered master rows
            final String all = """
                    ts\tl\tv
                    1970-01-01T00:00:06.000000Z\t1\t102
                    1970-01-01T00:00:07.000000Z\t2\t103
                    1970-01-01T00:00:10.000000Z\t0\t101
                    1970-01-01T00:00:10.000000Z\t0\t100
                    1970-01-01T00:00:11.000000Z\t1\t102
                    1970-01-01T00:00:12.000000Z\t2\t103
                    1970-01-01T00:00:15.000000Z\t0\t101
                    1970-01-01T00:00:15.000000Z\t0\t100
                    1970-01-01T00:00:16.000000Z\t1\t102
                    1970-01-01T00:00:17.000000Z\t2\t103
                    1970-01-01T00:00:20.000000Z\t0\t101
                    1970-01-01T00:00:20.000000Z\t0\t100
                    """;
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT -12")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .expectSize()
                    .returns(all);
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT -50")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .expectSize()
                    .returns(all);
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 100 LIMIT -3")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .expectSize()
                    .returns("ts\tl\tv\n");
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT -10, -5")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:10.000000Z\t0\t101
                            1970-01-01T00:00:10.000000Z\t0\t100
                            1970-01-01T00:00:11.000000Z\t1\t102
                            1970-01-01T00:00:12.000000Z\t2\t103
                            1970-01-01T00:00:15.000000Z\t0\t101
                            """);
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT 3")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:06.000000Z\t1\t102
                            1970-01-01T00:00:07.000000Z\t2\t103
                            1970-01-01T00:00:10.000000Z\t0\t101
                            """);

            bindVariableService.clear();
            bindVariableService.setLong(0, -3);
            final String query = "SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT $1";
            // Without ORDER BY b.v, equal-key join matches have unconstrained tie order:
            // LEGACY hash-join chains emit LIFO (101, 100); BATCH hash-join emits build order (100, 101).
            final boolean isBatch = isBatchEngine();
            try (RecordCursorFactory factory = select(query)) {
                assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().noRandomAccess().expectSize().returns(isBatch
                        ? """
                        ts\tl\tv
                        1970-01-01T00:00:17.000000Z\t2\t103
                        1970-01-01T00:00:20.000000Z\t0\t100
                        1970-01-01T00:00:20.000000Z\t0\t101
                        """
                        : """
                        ts\tl\tv
                        1970-01-01T00:00:17.000000Z\t2\t103
                        1970-01-01T00:00:20.000000Z\t0\t101
                        1970-01-01T00:00:20.000000Z\t0\t100
                        """);
                bindVariableService.setLong(0, 3);
                assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().noRandomAccess().returns(isBatch
                        ? """
                        ts\tl\tv
                        1970-01-01T00:00:06.000000Z\t1\t102
                        1970-01-01T00:00:07.000000Z\t2\t103
                        1970-01-01T00:00:10.000000Z\t0\t100
                        """
                        : """
                        ts\tl\tv
                        1970-01-01T00:00:06.000000Z\t1\t102
                        1970-01-01T00:00:07.000000Z\t2\t103
                        1970-01-01T00:00:10.000000Z\t0\t101
                        """);
                bindVariableService.setLong(0, -5);
                assertFactory(factory).withContext(sqlExecutionContext).inferTimestamp().noRandomAccess().expectSize().returns(isBatch
                        ? """
                        ts\tl\tv
                        1970-01-01T00:00:15.000000Z\t0\t101
                        1970-01-01T00:00:16.000000Z\t1\t102
                        1970-01-01T00:00:17.000000Z\t2\t103
                        1970-01-01T00:00:20.000000Z\t0\t100
                        1970-01-01T00:00:20.000000Z\t0\t101
                        """
                        : """
                        ts\tl\tv
                        1970-01-01T00:00:15.000000Z\t0\t100
                        1970-01-01T00:00:16.000000Z\t1\t102
                        1970-01-01T00:00:17.000000Z\t2\t103
                        1970-01-01T00:00:20.000000Z\t0\t101
                        1970-01-01T00:00:20.000000Z\t0\t100
                        """);
            }
        });
    }

    @Test
    public void testNegativeLimitReachesInnerJoinMasterOverManyRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT i, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE k AS (SELECT (2_000 + x)::INT ki, x v FROM long_sequence(3))");
            // only the master rows 2001 to 2003 join, far from the last rows of the master
            assertQuery("SELECT m.i, k.v FROM m JOIN k ON m.i = k.ki WHERE m.i > 0 LIMIT -2")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -2 skip-rows: baseRows-2 take-rows-max: 2
                                SelectedRecord
                                    Hash Join Light
                                      condition: k.ki=m.i
                                        Async JIT Filter workers: 1
                                          limit: 2
                                          filter: 0<i
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: m
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: k
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |* 3 |     ├─Table Scan   | m     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |* 5 |       └─Table Scan | k     |       1 |
                            ---------------------------------------------
                            
                              0 - limit: -2
                              1 - columns: [m.i, k.v]
                              2 - condition: m.i = k.ki
                              3 - filter: m.i > 0
                              5 - filter: k.ki > 0
                            """)
                    .returns("""
                            i\tv
                            2002\t2
                            2003\t3
                            """);
        });
    }

    @Test
    public void testNegativeLimitReachesInnerJoinMasterPastMaxNegativeLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_MAX_NEGATIVE_LIMIT, 4);
        assertMemoryLeak(() -> {
            createJoinLimitTables();
            // the master scan cannot return the last six rows, so the join reads all of them
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT -3")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:17.000000Z\t2\t103
                            1970-01-01T00:00:20.000000Z\t0\t101
                            1970-01-01T00:00:20.000000Z\t0\t100
                            """);
            // the master filter cannot hold the last five rows, so the LIMIT reads all rows of the join
            assertQuery("SELECT a.ts, a.l, b.v FROM t a JOIN sp b ON a.l = b.l WHERE a.i > 5 LIMIT -5")
                    .noLeakCheck()
                    .inferTimestamp()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -5 skip-rows: baseRows-5 take-rows-max: 5
                                SelectedRecord
                                    Hash Join Light
                                      condition: b.l=a.l
                                        Async JIT Filter workers: 1
                                          filter: 5<i
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |* 3 |     ├─Table Scan   | t     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |  5 |       └─Table Scan | sp    |       1 |
                            ---------------------------------------------
                            
                              0 - limit: -5
                              1 - columns: [a.ts, a.l, b.v]
                              2 - condition: a.l = b.l
                              3 - filter: a.i > 5
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:15.000000Z\t0\t100
                            1970-01-01T00:00:16.000000Z\t1\t102
                            1970-01-01T00:00:17.000000Z\t2\t103
                            1970-01-01T00:00:20.000000Z\t0\t101
                            1970-01-01T00:00:20.000000Z\t0\t100
                            """);
        });
    }

    @Test
    public void testNegativeLimitReachesLeftJoinMasterUnderSlaveFilter() throws Exception {
        assertMemoryLeak(() -> {
            createJoinLimitTables();
            // coalesce(b.v, 101) > 100 keeps the rows the LEFT join NULL-extends, so the join stays
            assertQuery("SELECT a.ts, a.l, b.v FROM t a LEFT JOIN sp b ON a.l = b.l WHERE a.i > 5 AND coalesce(b.v, 101) > 100 LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                SelectedRecord
                                    Filter filter: 100<coalesce(b.v,101)
                                        Hash Left Outer Join Light
                                          condition: b.l=a.l
                                            Async JIT Filter workers: 1
                                              limit: 3
                                              filter: 5<i
                                                PageFrame
                                                    Row backward scan
                                                    Frame backward scan on: t
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Limit                |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |* 2 |   └─Filter           |       |       1 |
                            |* 3 |     └─Hash Left Join |       |       1 |
                            |* 4 |       ├─Table Scan   | t     |       1 |
                            |  5 |       └─Hash Build   |       |       1 |
                            |  6 |         └─Table Scan | sp    |       1 |
                            -----------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - filter: coalesce(b.v, 101) > 100
                              3 - condition: a.l = b.l
                              4 - filter: a.i > 5
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:18.000000Z\t3\tnull
                            1970-01-01T00:00:19.000000Z\t4\tnull
                            1970-01-01T00:00:20.000000Z\t0\t101
                            """);
            // a filter that a NULL fails makes the join an INNER join, coalesce(b.v, 0) > 100 as b.v > 100 does
            assertSqlCursors(
                    "SELECT a.ts, a.l, b.v FROM t a LEFT JOIN sp b ON a.l = b.l WHERE a.i > 5 AND b.v > 100 LIMIT -3",
                    "SELECT a.ts, a.l, b.v FROM t a LEFT JOIN sp b ON a.l = b.l WHERE a.i > 5 AND coalesce(b.v, 0) > 100 LIMIT -3"
            );
            assertQuery("SELECT a.ts, a.l, b.v FROM t a LEFT JOIN sp b ON a.l = b.l WHERE a.i > 5 AND coalesce(b.v, 0) > 100 LIMIT -3")
                    .noLeakCheck()
                    .withBatchPlanContaining("Limit", "limit: -3", "Hash Join", "filter: coalesce(b.v, 0) > 100")
                    .assertsPlanContaining("Hash Join Light", "filter: 100<coalesce(v,0)");
            assertQuery("SELECT a.ts, a.l, b.v FROM t a LEFT JOIN sp b ON a.l = b.l WHERE a.i > 5 AND b.v > 100 LIMIT -3")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -3 skip-rows: baseRows-3 take-rows-max: 3
                                SelectedRecord
                                    Hash Join Light
                                      condition: b.l=a.l
                                        Async JIT Filter workers: 1
                                          limit: 3
                                          filter: 5<i
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: t
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: 100<v
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: sp
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |* 2 |   └─Hash Join      |       |       1 |
                            |* 3 |     ├─Table Scan   | t     |       1 |
                            |  4 |     └─Hash Build   |       |       1 |
                            |* 5 |       └─Table Scan | sp    |       1 |
                            ---------------------------------------------
                            
                              0 - limit: -3
                              1 - columns: [a.ts, a.l, b.v]
                              2 - condition: a.l = b.l
                              3 - filter: a.i > 5
                              5 - filter: b.v > 100
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tl\tv
                            1970-01-01T00:00:16.000000Z\t1\t102
                            1970-01-01T00:00:17.000000Z\t2\t103
                            1970-01-01T00:00:20.000000Z\t0\t101
                            """);
        });
    }

    @Test
    public void testNullFirstBoundReadsZero() throws Exception {
        assertMemoryLeak(() -> {
            createNullFirstBoundTable();
            assertNullFirstBoundReadsZero("SELECT id FROM t", "5\n3\n1\n", "Limit left: nullL right: 3");
            assertNullFirstBoundReadsZero("SELECT id FROM t ORDER BY id", "1\n2\n3\n", "Encode sort light lo: nullL hi: 3");
        });
    }

    @Test
    public void testNullFirstBoundReadsZeroUnencodedSort() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, "false");
        assertMemoryLeak(() -> {
            createNullFirstBoundTable();
            assertNullFirstBoundReadsZero("SELECT id FROM t ORDER BY id", "1\n2\n3\n", "Sort light lo: nullL hi: 3");
        });
    }

    public void testNegativeLoPositiveHiFailsOnEveryLimitPath() throws Exception {
        assertMemoryLeak(() -> assertEveryLimitPath((queryPrefix, planFragment, firstThreeRows) -> {
            final String error = "LIMIT <negative>, <positive> is not allowed";
            assertQuery(queryPrefix + "0, 3")
                    .noLeakCheck()
                    .withBatchPlanContaining(queryPrefix.contains("ORDER BY") ? "Top K" : "Limit", "limit: 0, 3")
                    .assertsPlanContaining(planFragment);
            assertQuery(queryPrefix + "-3, 2").noLeakCheck().fails(queryPrefix.length(), error);

            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.fails("negative lo, positive hi", queryPrefix.length(), error, binds -> {
                binds.setLong("lo", -3);
                binds.setLong("hi", 2);
            }));
            cases.add(BindVarTuple.ok("first three rows", firstThreeRows, binds -> {
                binds.setLong("lo", 0);
                binds.setLong("hi", 3);
            }));
            cases.add(BindVarTuple.fails("negative lo, positive hi again", queryPrefix.length(), error, binds -> {
                binds.setLong("lo", -1);
                binds.setLong("hi", 1);
            }));
            assertQuery(queryPrefix + ":lo, :hi").noLeakCheck().expectSize().assertBinds(cases);
        }));
    }

    @Test
    public void testNullLoReadsFromStartOnEveryLimitPath() throws Exception {
        assertMemoryLeak(() -> assertEveryLimitPath((queryPrefix, planFragment, firstThreeRows) -> {
            assertQuery(queryPrefix + "null::long, 3")
                    .noLeakCheck()
                    .withBatchPlanContaining(queryPrefix.contains("ORDER BY") ? "Top K" : "Limit", "limit: null, 3")
                    .assertsPlanContaining(planFragment);
            assertQuery(queryPrefix + "null::long, 3").noLeakCheck().expectSize().returns(firstThreeRows);

            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok("NULL lo", firstThreeRows, binds -> {
                binds.setLong("lo", Numbers.LONG_NULL);
                binds.setLong("hi", 3);
            }));
            cases.add(BindVarTuple.ok("NULL lo and hi", "id\n", binds -> {
                binds.setLong("lo", Numbers.LONG_NULL);
                binds.setLong("hi", Numbers.LONG_NULL);
            }));
            assertQuery(queryPrefix + ":lo, :hi").noLeakCheck().expectSize().assertBinds(cases);
        }));
    }

    @Test
    public void testOrderByTimestampDescWithWhereAndLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id LONG, price DOUBLE, timestamp TIMESTAMP) timestamp(timestamp);");
            execute("INSERT INTO trades " +
                    "SELECT x, x * 1.5, " +
                    "  timestamp_sequence(to_timestamp('2024-01-01T00:00:00', 'yyyy-MM-ddTHH:mm:ss'), 3600000000) " +
                    "FROM long_sequence(100);");

            assertQuery("SELECT * FROM trades WHERE timestamp < '2025-01-01' ORDER BY timestamp DESC LIMIT 10")
                    .timestampDesc("timestamp")
                    .returns("""
                            id\tprice\ttimestamp
                            100\t150.0\t2024-01-05T03:00:00.000000Z
                            99\t148.5\t2024-01-05T02:00:00.000000Z
                            98\t147.0\t2024-01-05T01:00:00.000000Z
                            97\t145.5\t2024-01-05T00:00:00.000000Z
                            96\t144.0\t2024-01-04T23:00:00.000000Z
                            95\t142.5\t2024-01-04T22:00:00.000000Z
                            94\t141.0\t2024-01-04T21:00:00.000000Z
                            93\t139.5\t2024-01-04T20:00:00.000000Z
                            92\t138.0\t2024-01-04T19:00:00.000000Z
                            91\t136.5\t2024-01-04T18:00:00.000000Z
                            """);

            // Both queries should return the same results - the last 10 rows in descending order
            // Query 1: Direct ORDER BY DESC LIMIT (this was broken - returned 0 rows)
            // Query 2: Workaround with negative LIMIT then ORDER BY DESC
            assertSqlCursors(
                    "SELECT * FROM trades WHERE timestamp < '2025-01-01' ORDER BY timestamp DESC LIMIT 10",
                    "(SELECT * FROM trades WHERE timestamp < '2025-01-01' LIMIT -10) ORDER BY timestamp DESC"
            );
        });
    }

    @Test
    public void testPlanUnresolvedBounds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tango (name VARCHAR)");
            assertQuery("tango WHERE name <> 'a' LIMIT 2, -3")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Limit        |       |       1 |
                            |* 1 | └─Table Scan | tango |       1 |
                            ---------------------------------------
                            
                              0 - limit: 2, -3
                              1 - filter: name != 'a'
                            """)
                    .assertsPlan("""
                            Limit left: 2 right: -3 skip-rows-max: 2 take-rows: baseRows-5
                                Async Filter workers: 1
                                  filter: name!='a'
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: tango
                            """);
            assertQuery("(tango WHERE name <> 'a' LIMIT 2, -3) LIMIT 2, -3")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Limit          |       |       1 |
                            |  1 | └─Limit        |       |       1 |
                            |* 2 |   └─Table Scan | tango |       1 |
                            -----------------------------------------
                            
                              0 - limit: 2, -3
                              1 - limit: 2, -3
                              2 - filter: name != 'a'
                            """)
                    .assertsPlan("""
                            Limit left: 2 right: -3 skip-rows-max: 2 take-rows: baseRows-5
                                Limit left: 2 right: -3 skip-rows-max: 2 take-rows: baseRows-5
                                    Async Filter workers: 1
                                      filter: name!='a'
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: tango
                            """);
            assertQuery("(tango WHERE name <> 'a' LIMIT 2, 5) LIMIT 2, 5")
                    .noLeakCheck()
                    .returns("""
                            name
                            """);
            assertQuery("tango WHERE name <> 'a' LIMIT 2, 10")
                    .noLeakCheck()
                    .returns("""
                            name
                            """);
        });
    }

    @Test
    public void testPlanZeroLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tango (name VARCHAR)");
            String query = "tango WHERE name <> 'a' LIMIT 2, 2";
            assertQuery(query)
                    .noLeakCheck()
                    .withPlan("""
                            Limit left: 2 right: 2 skip-rows-max: 0 take-rows-max: 0
                                Async Filter workers: 1
                                  filter: name!='a'
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: tango
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Limit        |       |       1 |
                            |* 1 | └─Table Scan | tango |       1 |
                            ---------------------------------------
                            
                              0 - limit: 2, 2
                              1 - filter: name != 'a'
                            """)
                    .returns("""
                            name
                            """);
        });
    }

    @Test
    public void testRangeVariable() throws Exception {
        final String query = "select * from y limit :lo,:hi";
        assertMemoryLeak(() -> {
            try {
                String expected1 = """
                        i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                        5\tgoogl\t0.868\t2018-01-01T00:10:00.000000Z\ttrue\tZ\t0.4274704286353759\t0.021189213\t179\t\t\t5746626297238459939\t1970-01-01T01:06:40.000000Z\t35\t00000000 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb\tRGIIH
                        6\tmsft\t0.297\t2018-01-01T00:12:00.000000Z\tfalse\tY\t0.2672120489216767\t0.13264287\t215\t\t\t-8534688874718947140\t1970-01-01T01:23:20.000000Z\t34\t00000000 1c 0b 20 a2 86 89 37 11 2c 14\tUSZMZVQE
                        7\tgoogl\t0.076\t2018-01-01T00:14:00.000000Z\ttrue\tE\t0.7606252634124595\t0.065787554\t1018\t2015-02-23T07:09:35.550Z\tPEHN\t7797019568426198829\t1970-01-01T01:40:00.000000Z\t10\t00000000 80 c9 eb a3 67 7a 1a 79 e4 35 e4 3a dc 5c 65 ff\tIGYVFZ
                        8\tibm\t0.543\t2018-01-01T00:16:00.000000Z\ttrue\tO\t0.4835256202036067\t0.8687886\t355\t2015-09-06T20:21:06.672Z\t\t-9219078548506735248\t1970-01-01T01:56:40.000000Z\t33\t00000000 b3 14 cd 47 0b 0c 39 12 f7 05 10 f4 6d f1\tXUKLGMXSLUQ
                        """;

                String expected2 = """
                        i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                        7\tgoogl\t0.076\t2018-01-01T00:14:00.000000Z\ttrue\tE\t0.7606252634124595\t0.065787554\t1018\t2015-02-23T07:09:35.550Z\tPEHN\t7797019568426198829\t1970-01-01T01:40:00.000000Z\t10\t00000000 80 c9 eb a3 67 7a 1a 79 e4 35 e4 3a dc 5c 65 ff\tIGYVFZ
                        8\tibm\t0.543\t2018-01-01T00:16:00.000000Z\ttrue\tO\t0.4835256202036067\t0.8687886\t355\t2015-09-06T20:21:06.672Z\t\t-9219078548506735248\t1970-01-01T01:56:40.000000Z\t33\t00000000 b3 14 cd 47 0b 0c 39 12 f7 05 10 f4 6d f1\tXUKLGMXSLUQ
                        9\tmsft\t0.623\t2018-01-01T00:18:00.000000Z\tfalse\tI\t0.8786111112537701\t0.9966377\t403\t2015-08-19T00:36:24.375Z\tCPSW\t-8506266080452644687\t1970-01-01T02:13:20.000000Z\t6\t00000000 9a ef 88 cb 4b a1 cf cf 41 7d a6\t
                        10\tmsft\t0.509\t2018-01-01T00:20:00.000000Z\ttrue\tI\t0.49153268154777974\t0.0024457574\t195\t2015-10-15T17:45:21.025Z\t\t3987576220753016999\t1970-01-01T02:30:00.000000Z\t20\t00000000 96 37 08 dd 98 ef 54 88 2a a2\t
                        11\tmsft\t0.578\t2018-01-01T00:22:00.000000Z\ttrue\tP\t0.7467013668130107\t0.5794665\t122\t2015-11-25T07:36:56.937Z\t\t2004830221820243556\t1970-01-01T02:46:40.000000Z\t45\t00000000 a0 dd 44 11 e2 a3 24 4e 44 a8 0d fe 27 ec 53 13
                        00000010 5d b2 15 e7\tWGRMDGGIJYDVRV
                        12\tmsft\t0.661\t2018-01-01T00:24:00.000000Z\ttrue\tO\t0.01396079545983997\t0.81360143\t345\t2015-08-18T10:31:42.373Z\tVTJW\t5045825384817367685\t1970-01-01T03:03:20.000000Z\t23\t00000000 51 9d 5d 28 ac 02 2e fe 05 3b 94 5f ec d3 dc f8
                        00000010 43\tJCTIZKYFLUHZ
                        """;

                execute(
                        "create table y as (" +
                                "select" +
                                " cast(x as int) i," +
                                " rnd_symbol('msft','ibm', 'googl') sym2," +
                                " round(rnd_double(0), 3) price," +
                                " to_timestamp('2018-01', 'yyyy-MM') + x * 120000000 timestamp," +
                                " rnd_boolean() b," +
                                " rnd_str(1,1,2) c," +
                                " rnd_double(2) d," +
                                " rnd_float(2) e," +
                                " rnd_short(10,1024) f," +
                                " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
                                " rnd_symbol(4,4,4,2) ik," +
                                " rnd_long() j," +
                                " timestamp_sequence(0, 1000000000) k," +
                                " rnd_byte(2,50) l," +
                                " rnd_bin(10, 20, 2) m," +
                                " rnd_str(5,16,2) n" +
                                " from long_sequence(30)" +
                                ") timestamp(timestamp)"
                );

                bindVariableService.setLong("lo", 4);
                bindVariableService.setInt("hi", 8);

                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("timestamp")
                        .expectSize()
                        .returns(expected1);
                bindVariableService.setLong("lo", 6);
                bindVariableService.setInt("hi", 12);

                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("timestamp")
                        .expectSize()
                        .returns(expected2);
            } finally {
                engine.clear();
            }
        });
    }

    @Test
    public void testSelectLast10RecordsInReverseTsOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE intervaltest (
                      id long,
                      ts TIMESTAMP
                    ) timestamp (ts) PARTITION BY DAY""");

            execute("""
                    insert into intervaltest
                    select x, ('2023-04-06T00:00:00.000000Z'::timestamp::long + (x*1000))::timestamp
                    from long_sequence(600000)""");

            assertQuery("""
                    select count(*)
                    from intervaltest
                    WHERE ts > '2023-04-06T00:09:59.000000Z'""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n1000\n");

            String query = """
                    select *
                    from intervaltest
                    WHERE ts > '2023-04-06T00:09:59.000000Z'
                    ORDER BY ts DESC
                    LIMIT 10""";

            assertQuery(query)
                    .timestampDesc("ts")
                    .withPlan("""
                            Limit value: 10 skip-rows-max: 0 take-rows-max: 10
                                PageFrame
                                    Row backward scan
                                    Interval backward scan on: intervaltest
                                      intervals: [("2023-04-06T00:09:59.000001Z","MAX")]
                            """)
                    .withBatchPlan("""
                            -------------------------------------------------
                            | Id | Operation       | Table        | Workers |
                            -------------------------------------------------
                            |  0 | Limit           |              |       1 |
                            |* 1 | └─Interval Scan | intervaltest |       1 |
                            -------------------------------------------------
                            
                              0 - limit: 10
                              1 - intervals: ts in [2023-04-06T00:09:59.000001Z, +inf)
                                  order: ts desc
                            
                            Note
                              - output ordered by ts desc
                            """)
                    .returns("""
                            id\tts
                            600000\t2023-04-06T00:10:00.000000Z
                            599999\t2023-04-06T00:09:59.999000Z
                            599998\t2023-04-06T00:09:59.998000Z
                            599997\t2023-04-06T00:09:59.997000Z
                            599996\t2023-04-06T00:09:59.996000Z
                            599995\t2023-04-06T00:09:59.995000Z
                            599994\t2023-04-06T00:09:59.994000Z
                            599993\t2023-04-06T00:09:59.993000Z
                            599992\t2023-04-06T00:09:59.992000Z
                            599991\t2023-04-06T00:09:59.991000Z
                            """);
        });
    }

    @Test
    public void testSortAndDistinctUnderLimitReportDeterminismOfBoundsAndInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x v, x % 4 k, x::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts)");
            for (boolean isEncoded : new boolean[]{true, false}) {
                node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, isEncoded);
                final Class<? extends RecordCursorFactory> sortClass = isEncoded
                        ? EncodedSortLimitedLightRecordCursorFactory.class
                        : LimitedSizeSortedLightRecordCursorFactory.class;
                assertNonDeterministic("SELECT * FROM t ORDER BY v DESC, ts LIMIT 2, 4", sortClass, false);
                assertNonDeterministic("SELECT * FROM t ORDER BY v DESC, ts LIMIT now()::LONG % 3 + 1", sortClass, true);
            }
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try {
                assertNonDeterministic("SELECT DISTINCT count() c FROM t GROUP BY k LIMIT 2", DistinctRecordCursorFactory.class, false);
                assertNonDeterministic("SELECT DISTINCT count() c FROM t GROUP BY k LIMIT now()::LONG % 3 + 1", DistinctRecordCursorFactory.class, true);
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(configuration.isSqlParallelGroupByEnabled());
            }
        });
    }

    @Test
    public void testSortedAndLimitedFactoriesCorrectlyUpdateWhenLimitsChange() throws Exception {
        assertMemoryLeak(() -> {
            execute(createTableDdl);
            execute(createTableDml);

            String query = "select * from y order by timestamp desc, c limit $1, $2";

            bindVariableService.setLong(0, 2L);
            bindVariableService.setLong(1, 5L);

            assertQuery(query)
                    .noLeakCheck()
                    .timestampDesc("timestamp")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: $0::long hi: $1::long
                              keys: [timestamp desc, c]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [timestamp desc, c]
                                  limit: $1, $2
                            
                            Note
                              - output ordered by timestamp desc
                            """)
                    .returns("""
                            i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                            58\tibm\t0.445\t2018-01-01T01:56:00.000000Z\ttrue\tCDE\t0.7613115945849444\tnull\t118\t\tHGKR\t-5065534156372441821\t1970-01-01T07:30:00.000000Z\t4\t00000000 cd 98 7d ba 9d 68 2a 79 76 fc\tBGCKOSB
                            57\tgoogl\t0.756\t2018-01-01T01:54:00.000000Z\tfalse\tKZZ\t0.8925723033175609\t0.9924997\t416\t2015-11-08T09:45:16.753Z\tLVSY\t7173713836788833462\t1970-01-01T07:13:20.000000Z\t29\t00000000 4d 0d d7 44 2d f1 57 ea aa 41 c5 55 ef 19 d9 0f
                            00000010 61 2d\tEYDNMIOCCVV
                            56\tmsft\t0.061\t2018-01-01T01:52:00.000000Z\ttrue\tCDE\t0.7792511437604662\t0.39658612\t341\t2015-03-04T08:18:06.265Z\tLVSY\t5320837171213814710\t1970-01-01T06:56:40.000000Z\t16\t\tJCUBBMQSRHLWSX
                            """);

            bindVariableService.setLong(0, 8L);
            bindVariableService.setLong(1, 13L);

            assertQuery(query)
                    .timestampDesc("timestamp")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: $0::long hi: $1::long
                              keys: [timestamp desc, c]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [timestamp desc, c]
                                  limit: $1, $2
                            
                            Note
                              - output ordered by timestamp desc
                            """)
                    .returns("""
                            i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                            52\tgoogl\t0.512\t2018-01-01T01:44:00.000000Z\tfalse\tABC\t0.4112208369860437\t0.27559507\t740\t2015-02-23T09:03:19.389Z\tHGKR\t1930705357282501293\t1970-01-01T05:50:00.000000Z\t19\t\t
                            51\tgoogl\t0.761\t2018-01-01T01:42:00.000000Z\ttrue\tABC\t0.25251288918411996\tnull\t719\t2015-05-22T06:14:06.815Z\tHGKR\t7822359916932392178\t1970-01-01T05:33:20.000000Z\t2\t00000000 26 4f e4 51 37 85 e1 e4 6e 75 fc f4 57 0e 7b 09
                            00000010 de 09 5e d7\tWCDVPWCYCTDDNJ
                            50\tibm\t0.706\t2018-01-01T01:40:00.000000Z\tfalse\tKZZ\t0.4743479290495217\t0.5189641\t864\t2015-04-26T09:59:33.624Z\tKKUS\t2808899229016932370\t1970-01-01T05:16:40.000000Z\t5\t00000000 39 dc 8c 6c 6b ac 60 aa bc f4 27 61 78\tPGHPS
                            49\tibm\t0.048\t2018-01-01T01:38:00.000000Z\ttrue\t\t0.3744661371925302\t0.12639552\t28\t2015-09-06T14:09:17.223Z\tHGKR\t-7172806426401245043\t1970-01-01T05:00:00.000000Z\t29\t00000000 42 9e 8a 86 17 89 6b c0 cd a4 21 12 b7 e3\tRPYKHPMBMDR
                            48\tgoogl\t0.164\t2018-01-01T01:36:00.000000Z\ttrue\tABC\t0.18100042286604445\t0.5755603\t415\t2015-04-28T21:13:18.568Z\t\t7970442953226983551\t1970-01-01T04:43:20.000000Z\t19\t\t
                            """);

            // non-parameterized query
            assertQuery("select * from y order by timestamp desc, c limit -10, -3")
                    .timestampDesc("timestamp")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: -10 hi: -3
                              keys: [timestamp desc, c]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [timestamp desc, c]
                                  limit: -10, -3
                            
                            Note
                              - output ordered by timestamp desc
                            """)
                    .returns("""
                            i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                            10\tmsft\t0.509\t2018-01-01T00:20:00.000000Z\ttrue\tI\t0.49153268154777974\t0.0024457574\t195\t2015-10-15T17:45:21.025Z\t\t3987576220753016999\t1970-01-01T02:30:00.000000Z\t20\t00000000 96 37 08 dd 98 ef 54 88 2a a2\t
                            9\tmsft\t0.623\t2018-01-01T00:18:00.000000Z\tfalse\tI\t0.8786111112537701\t0.9966377\t403\t2015-08-19T00:36:24.375Z\tCPSW\t-8506266080452644687\t1970-01-01T02:13:20.000000Z\t6\t00000000 9a ef 88 cb 4b a1 cf cf 41 7d a6\t
                            8\tibm\t0.543\t2018-01-01T00:16:00.000000Z\ttrue\tO\t0.4835256202036067\t0.8687886\t355\t2015-09-06T20:21:06.672Z\t\t-9219078548506735248\t1970-01-01T01:56:40.000000Z\t33\t00000000 b3 14 cd 47 0b 0c 39 12 f7 05 10 f4 6d f1\tXUKLGMXSLUQ
                            7\tgoogl\t0.076\t2018-01-01T00:14:00.000000Z\ttrue\tE\t0.7606252634124595\t0.065787554\t1018\t2015-02-23T07:09:35.550Z\tPEHN\t7797019568426198829\t1970-01-01T01:40:00.000000Z\t10\t00000000 80 c9 eb a3 67 7a 1a 79 e4 35 e4 3a dc 5c 65 ff\tIGYVFZ
                            6\tmsft\t0.297\t2018-01-01T00:12:00.000000Z\tfalse\tY\t0.2672120489216767\t0.13264287\t215\t\t\t-8534688874718947140\t1970-01-01T01:23:20.000000Z\t34\t00000000 1c 0b 20 a2 86 89 37 11 2c 14\tUSZMZVQE
                            5\tgoogl\t0.868\t2018-01-01T00:10:00.000000Z\ttrue\tZ\t0.4274704286353759\t0.021189213\t179\t\t\t5746626297238459939\t1970-01-01T01:06:40.000000Z\t35\t00000000 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb\tRGIIH
                            4\tibm\t0.148\t2018-01-01T00:08:00.000000Z\ttrue\tI\t0.3456897991538844\t0.24008358\t775\t2015-08-03T15:58:03.335Z\tVTJW\t-8910603140262731534\t1970-01-01T00:50:00.000000Z\t24\t00000000 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69 38 e1 77 9a
                            00000010 e7 0c 89\tLJUMLGLHMLLEO
                            """);

            bindVariableService.setLong(0, -10);
            bindVariableService.setLong(1, -3);

            assertQuery(query)
                    .timestampDesc("timestamp")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: $0::long hi: $1::long
                              keys: [timestamp desc, c]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [timestamp desc, c]
                                  limit: $1, $2
                            
                            Note
                              - output ordered by timestamp desc
                            """)
                    .returns("""
                            i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                            10\tmsft\t0.509\t2018-01-01T00:20:00.000000Z\ttrue\tI\t0.49153268154777974\t0.0024457574\t195\t2015-10-15T17:45:21.025Z\t\t3987576220753016999\t1970-01-01T02:30:00.000000Z\t20\t00000000 96 37 08 dd 98 ef 54 88 2a a2\t
                            9\tmsft\t0.623\t2018-01-01T00:18:00.000000Z\tfalse\tI\t0.8786111112537701\t0.9966377\t403\t2015-08-19T00:36:24.375Z\tCPSW\t-8506266080452644687\t1970-01-01T02:13:20.000000Z\t6\t00000000 9a ef 88 cb 4b a1 cf cf 41 7d a6\t
                            8\tibm\t0.543\t2018-01-01T00:16:00.000000Z\ttrue\tO\t0.4835256202036067\t0.8687886\t355\t2015-09-06T20:21:06.672Z\t\t-9219078548506735248\t1970-01-01T01:56:40.000000Z\t33\t00000000 b3 14 cd 47 0b 0c 39 12 f7 05 10 f4 6d f1\tXUKLGMXSLUQ
                            7\tgoogl\t0.076\t2018-01-01T00:14:00.000000Z\ttrue\tE\t0.7606252634124595\t0.065787554\t1018\t2015-02-23T07:09:35.550Z\tPEHN\t7797019568426198829\t1970-01-01T01:40:00.000000Z\t10\t00000000 80 c9 eb a3 67 7a 1a 79 e4 35 e4 3a dc 5c 65 ff\tIGYVFZ
                            6\tmsft\t0.297\t2018-01-01T00:12:00.000000Z\tfalse\tY\t0.2672120489216767\t0.13264287\t215\t\t\t-8534688874718947140\t1970-01-01T01:23:20.000000Z\t34\t00000000 1c 0b 20 a2 86 89 37 11 2c 14\tUSZMZVQE
                            5\tgoogl\t0.868\t2018-01-01T00:10:00.000000Z\ttrue\tZ\t0.4274704286353759\t0.021189213\t179\t\t\t5746626297238459939\t1970-01-01T01:06:40.000000Z\t35\t00000000 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb\tRGIIH
                            4\tibm\t0.148\t2018-01-01T00:08:00.000000Z\ttrue\tI\t0.3456897991538844\t0.24008358\t775\t2015-08-03T15:58:03.335Z\tVTJW\t-8910603140262731534\t1970-01-01T00:50:00.000000Z\t24\t00000000 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69 38 e1 77 9a
                            00000010 e7 0c 89\tLJUMLGLHMLLEO
                            """);
        });
    }

    @Test
    public void testSortedAndLimitedFactoriesCorrectlyUpdateWhenLimitsChangePartiallySorted() throws Exception {
        assertMemoryLeak(() -> {
            execute(createTableDdl);
            execute(createTableDml);

            String query = "select * from y order by timestamp, c limit :lo, :hi";

            bindVariableService.setLong("lo", 2L);
            bindVariableService.setLong("hi", 5L);

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: :lo::long hi: :hi::long partiallySorted: true
                              keys: [timestamp, c]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [timestamp, c]
                                  limit: :lo, :hi
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .returns("""
                            i	sym2	price	timestamp	b	c	d	e	f	g	ik	j	k	l	m	n
                            3	googl	0.17400000000000002	2018-01-01T00:06:00.000000Z	false	W	0.8828228366697741	0.72300154	845	2015-08-26T10:57:26.275Z	VTJW	9029468389542245059	1970-01-01T00:33:20.000000Z	46	00000000 e5 61 2f 64 0e 2c 7f d7 6f b8 c9 ae 28 c7 84 47	DSWUGSHOLNV
                            4	ibm	0.148	2018-01-01T00:08:00.000000Z	true	I	0.3456897991538844	0.24008358	775	2015-08-03T15:58:03.335Z	VTJW	-8910603140262731534	1970-01-01T00:50:00.000000Z	24	00000000 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69 38 e1 77 9a
                            00000010 e7 0c 89	LJUMLGLHMLLEO
                            5	googl	0.868	2018-01-01T00:10:00.000000Z	true	Z	0.4274704286353759	0.021189213	179			5746626297238459939	1970-01-01T01:06:40.000000Z	35	00000000 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb	RGIIH
                            """);

            bindVariableService.setLong("lo", 8L);
            bindVariableService.setLong("hi", 13L);

            assertQuery(query)
                    .timestamp("timestamp")
                    .expectSize()
                    .withPlan("""
                            Encode sort light lo: :lo::long hi: :hi::long partiallySorted: true
                              keys: [timestamp, c]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: y
                            """)
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | y     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [timestamp, c]
                                  limit: :lo, :hi
                            
                            Note
                              - output ordered by timestamp
                            """)
                    .returns("""
                            i	sym2	price	timestamp	b	c	d	e	f	g	ik	j	k	l	m	n
                            9	msft	0.623	2018-01-01T00:18:00.000000Z	false	I	0.8786111112537701	0.9966377	403	2015-08-19T00:36:24.375Z	CPSW	-8506266080452644687	1970-01-01T02:13:20.000000Z	6	00000000 9a ef 88 cb 4b a1 cf cf 41 7d a6\t
                            10	msft	0.509	2018-01-01T00:20:00.000000Z	true	I	0.49153268154777974	0.0024457574	195	2015-10-15T17:45:21.025Z		3987576220753016999	1970-01-01T02:30:00.000000Z	20	00000000 96 37 08 dd 98 ef 54 88 2a a2\t
                            11	msft	0.578	2018-01-01T00:22:00.000000Z	true	P	0.7467013668130107	0.5794665	122	2015-11-25T07:36:56.937Z		2004830221820243556	1970-01-01T02:46:40.000000Z	45	00000000 a0 dd 44 11 e2 a3 24 4e 44 a8 0d fe 27 ec 53 13
                            00000010 5d b2 15 e7	WGRMDGGIJYDVRV
                            12	msft	0.661	2018-01-01T00:24:00.000000Z	true	O	0.01396079545983997	0.81360143	345	2015-08-18T10:31:42.373Z	VTJW	5045825384817367685	1970-01-01T03:03:20.000000Z	23	00000000 51 9d 5d 28 ac 02 2e fe 05 3b 94 5f ec d3 dc f8
                            00000010 43	JCTIZKYFLUHZ
                            13	ibm	0.704	2018-01-01T00:26:00.000000Z	true	K	0.036735155240002815	0.84058154	742	2015-05-03T18:49:03.996Z	PEHN	2568830294369411037	1970-01-01T03:20:00.000000Z	24	00000000 76 bc 45 24 cd 13 00 7c fb 01 19 ca f2 bf 84 5a
                            00000010 6f 38 35\t
                            """);
        });
    }

    @Test
    public void testTopBottomRange() throws Exception {
        String expected = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                5\tgoogl\t0.868\t2018-01-01T00:10:00.000000Z\ttrue\tZ\t0.4274704286353759\t0.021189213\t179\t\t\t5746626297238459939\t1970-01-01T01:06:40.000000Z\t35\t00000000 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb\tRGIIH
                6\tmsft\t0.297\t2018-01-01T00:12:00.000000Z\tfalse\tY\t0.2672120489216767\t0.13264287\t215\t\t\t-8534688874718947140\t1970-01-01T01:23:20.000000Z\t34\t00000000 1c 0b 20 a2 86 89 37 11 2c 14\tUSZMZVQE
                7\tgoogl\t0.076\t2018-01-01T00:14:00.000000Z\ttrue\tE\t0.7606252634124595\t0.065787554\t1018\t2015-02-23T07:09:35.550Z\tPEHN\t7797019568426198829\t1970-01-01T01:40:00.000000Z\t10\t00000000 80 c9 eb a3 67 7a 1a 79 e4 35 e4 3a dc 5c 65 ff\tIGYVFZ
                8\tibm\t0.543\t2018-01-01T00:16:00.000000Z\ttrue\tO\t0.4835256202036067\t0.8687886\t355\t2015-09-06T20:21:06.672Z\t\t-9219078548506735248\t1970-01-01T01:56:40.000000Z\t33\t00000000 b3 14 cd 47 0b 0c 39 12 f7 05 10 f4 6d f1\tXUKLGMXSLUQ
                9\tmsft\t0.623\t2018-01-01T00:18:00.000000Z\tfalse\tI\t0.8786111112537701\t0.9966377\t403\t2015-08-19T00:36:24.375Z\tCPSW\t-8506266080452644687\t1970-01-01T02:13:20.000000Z\t6\t00000000 9a ef 88 cb 4b a1 cf cf 41 7d a6\t
                10\tmsft\t0.509\t2018-01-01T00:20:00.000000Z\ttrue\tI\t0.49153268154777974\t0.0024457574\t195\t2015-10-15T17:45:21.025Z\t\t3987576220753016999\t1970-01-01T02:30:00.000000Z\t20\t00000000 96 37 08 dd 98 ef 54 88 2a a2\t
                11\tmsft\t0.578\t2018-01-01T00:22:00.000000Z\ttrue\tP\t0.7467013668130107\t0.5794665\t122\t2015-11-25T07:36:56.937Z\t\t2004830221820243556\t1970-01-01T02:46:40.000000Z\t45\t00000000 a0 dd 44 11 e2 a3 24 4e 44 a8 0d fe 27 ec 53 13
                00000010 5d b2 15 e7\tWGRMDGGIJYDVRV
                12\tmsft\t0.661\t2018-01-01T00:24:00.000000Z\ttrue\tO\t0.01396079545983997\t0.81360143\t345\t2015-08-18T10:31:42.373Z\tVTJW\t5045825384817367685\t1970-01-01T03:03:20.000000Z\t23\t00000000 51 9d 5d 28 ac 02 2e fe 05 3b 94 5f ec d3 dc f8
                00000010 43\tJCTIZKYFLUHZ
                13\tibm\t0.704\t2018-01-01T00:26:00.000000Z\ttrue\tK\t0.036735155240002815\t0.84058154\t742\t2015-05-03T18:49:03.996Z\tPEHN\t2568830294369411037\t1970-01-01T03:20:00.000000Z\t24\t00000000 76 bc 45 24 cd 13 00 7c fb 01 19 ca f2 bf 84 5a
                00000010 6f 38 35\t
                14\tgoogl\t0.651\t2018-01-01T00:28:00.000000Z\ttrue\tL\tnull\t0.13890666\t984\t2015-04-30T08:35:52.508Z\tHYRX\t-6929866925584807039\t1970-01-01T03:36:40.000000Z\t4\t00000000 4b fb 2d 16 f3 89 a3 83 64 de\t
                15\tmsft\t0.40900000000000003\t2018-01-01T00:30:00.000000Z\tfalse\tW\t0.8034049105590781\t0.044039965\t854\t2015-04-10T01:03:15.469Z\t\t-9050844408181442061\t1970-01-01T03:53:20.000000Z\t24\t\tPFYXPV
                16\tgoogl\t0.839\t2018-01-01T00:32:00.000000Z\tfalse\tN\t0.11048000399634927\t0.70958537\t379\t2015-04-14T08:49:20.021Z\t\t-5749151825415257775\t1970-01-01T04:10:00.000000Z\t16\t\t
                17\tibm\t0.28600000000000003\t2018-01-01T00:34:00.000000Z\tfalse\t\t0.1353529674614602\tnull\t595\t\tVTJW\t-6237826420165615015\t1970-01-01T04:26:40.000000Z\t33\t\tBEGMITI
                18\tibm\t0.932\t2018-01-01T00:36:00.000000Z\ttrue\tH\t0.88982264111644\t0.7073941\t130\t2015-04-09T21:18:23.066Z\tCPSW\t-5708280760166173503\t1970-01-01T04:43:20.000000Z\t27\t00000000 69 94 3f 7d ef 3b b8 be f8 a1 46 87 28 92 a3 9b
                00000010 e3 cb\tNIZOSBOSE
                19\tibm\t0.151\t2018-01-01T00:38:00.000000Z\ttrue\tH\t0.39201296350741366\t0.5700419\t748\t\t\t-8060696376111078264\t1970-01-01T05:00:00.000000Z\t11\t00000000 10 20 81 c6 3d bc b5 05 2b 73 51 cf c3 7e c0 1d
                00000010 6c a9\tTDCEBYWXBBZV
                20\tgoogl\t0.624\t2018-01-01T00:40:00.000000Z\tfalse\tY\t0.5863937813368164\t0.21032876\t834\t2015-10-15T00:48:00.413Z\tHYRX\t7913225810447636126\t1970-01-01T05:16:40.000000Z\t12\t00000000 f6 78 09 1c 5d 88 f5 52 fd 36 02 50 d9 a0 b5 90
                00000010 6c 9c 23\tILLEYMIWTCWLFORG
                21\tmsft\t0.597\t2018-01-01T00:42:00.000000Z\ttrue\tP\t0.6690790546123128\t0.65911466\t974\t\tVTJW\t8843532011989881581\t1970-01-01T05:33:20.000000Z\t17\t00000000 a2 3c d0 65 5e b7 95 2e 4a af c6 d0 19 6a de 46
                00000010 04 d3\tZZBBUKOJSOLDYR
                22\tgoogl\t0.7020000000000001\t2018-01-01T00:44:00.000000Z\ttrue\tR\t0.7134568516750471\t0.09213334\t879\t2015-03-07T18:51:10.265Z\tHYRX\t5447530387277886439\t1970-01-01T05:50:00.000000Z\t2\t\tQSQJGDIHHNSS
                23\tibm\t0.5730000000000001\t2018-01-01T00:46:00.000000Z\ttrue\tV\t0.32282028174282695\tnull\t791\t2015-10-07T21:38:49.138Z\tPEHN\t4430387718690044436\t1970-01-01T06:06:40.000000Z\t34\t\tZVQQHSQSPZPB
                24\tmsft\t0.23800000000000002\t2018-01-01T00:48:00.000000Z\ttrue\t\t0.47930730718677406\t0.69366693\t635\t2015-10-11T00:49:46.817Z\tCPSW\t3860877990849202595\t1970-01-01T06:23:20.000000Z\t14\t\tPZNYVLTPKBBQ
                """;

        String expected2 = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                5\tgoogl\t0.868\t2018-01-01T00:10:00.000000Z\ttrue\tZ\t0.4274704286353759\t0.021189213\t179\t\t\t5746626297238459939\t1970-01-01T01:06:40.000000Z\t35\t00000000 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb\tRGIIH
                6\tmsft\t0.297\t2018-01-01T00:12:00.000000Z\tfalse\tY\t0.2672120489216767\t0.13264287\t215\t\t\t-8534688874718947140\t1970-01-01T01:23:20.000000Z\t34\t00000000 1c 0b 20 a2 86 89 37 11 2c 14\tUSZMZVQE
                7\tgoogl\t0.076\t2018-01-01T00:14:00.000000Z\ttrue\tE\t0.7606252634124595\t0.065787554\t1018\t2015-02-23T07:09:35.550Z\tPEHN\t7797019568426198829\t1970-01-01T01:40:00.000000Z\t10\t00000000 80 c9 eb a3 67 7a 1a 79 e4 35 e4 3a dc 5c 65 ff\tIGYVFZ
                8\tibm\t0.543\t2018-01-01T00:16:00.000000Z\ttrue\tO\t0.4835256202036067\t0.8687886\t355\t2015-09-06T20:21:06.672Z\t\t-9219078548506735248\t1970-01-01T01:56:40.000000Z\t33\t00000000 b3 14 cd 47 0b 0c 39 12 f7 05 10 f4 6d f1\tXUKLGMXSLUQ
                9\tmsft\t0.623\t2018-01-01T00:18:00.000000Z\tfalse\tI\t0.8786111112537701\t0.9966377\t403\t2015-08-19T00:36:24.375Z\tCPSW\t-8506266080452644687\t1970-01-01T02:13:20.000000Z\t6\t00000000 9a ef 88 cb 4b a1 cf cf 41 7d a6\t
                10\tmsft\t0.509\t2018-01-01T00:20:00.000000Z\ttrue\tI\t0.49153268154777974\t0.0024457574\t195\t2015-10-15T17:45:21.025Z\t\t3987576220753016999\t1970-01-01T02:30:00.000000Z\t20\t00000000 96 37 08 dd 98 ef 54 88 2a a2\t
                11\tmsft\t0.578\t2018-01-01T00:22:00.000000Z\ttrue\tP\t0.7467013668130107\t0.5794665\t122\t2015-11-25T07:36:56.937Z\t\t2004830221820243556\t1970-01-01T02:46:40.000000Z\t45\t00000000 a0 dd 44 11 e2 a3 24 4e 44 a8 0d fe 27 ec 53 13
                00000010 5d b2 15 e7\tWGRMDGGIJYDVRV
                12\tmsft\t0.661\t2018-01-01T00:24:00.000000Z\ttrue\tO\t0.01396079545983997\t0.81360143\t345\t2015-08-18T10:31:42.373Z\tVTJW\t5045825384817367685\t1970-01-01T03:03:20.000000Z\t23\t00000000 51 9d 5d 28 ac 02 2e fe 05 3b 94 5f ec d3 dc f8
                00000010 43\tJCTIZKYFLUHZ
                13\tibm\t0.704\t2018-01-01T00:26:00.000000Z\ttrue\tK\t0.036735155240002815\t0.84058154\t742\t2015-05-03T18:49:03.996Z\tPEHN\t2568830294369411037\t1970-01-01T03:20:00.000000Z\t24\t00000000 76 bc 45 24 cd 13 00 7c fb 01 19 ca f2 bf 84 5a
                00000010 6f 38 35\t
                14\tgoogl\t0.651\t2018-01-01T00:28:00.000000Z\ttrue\tL\tnull\t0.13890666\t984\t2015-04-30T08:35:52.508Z\tHYRX\t-6929866925584807039\t1970-01-01T03:36:40.000000Z\t4\t00000000 4b fb 2d 16 f3 89 a3 83 64 de\t
                15\tmsft\t0.40900000000000003\t2018-01-01T00:30:00.000000Z\tfalse\tW\t0.8034049105590781\t0.044039965\t854\t2015-04-10T01:03:15.469Z\t\t-9050844408181442061\t1970-01-01T03:53:20.000000Z\t24\t\tPFYXPV
                16\tgoogl\t0.839\t2018-01-01T00:32:00.000000Z\tfalse\tN\t0.11048000399634927\t0.70958537\t379\t2015-04-14T08:49:20.021Z\t\t-5749151825415257775\t1970-01-01T04:10:00.000000Z\t16\t\t
                17\tibm\t0.28600000000000003\t2018-01-01T00:34:00.000000Z\tfalse\t\t0.1353529674614602\tnull\t595\t\tVTJW\t-6237826420165615015\t1970-01-01T04:26:40.000000Z\t33\t\tBEGMITI
                18\tibm\t0.932\t2018-01-01T00:36:00.000000Z\ttrue\tH\t0.88982264111644\t0.7073941\t130\t2015-04-09T21:18:23.066Z\tCPSW\t-5708280760166173503\t1970-01-01T04:43:20.000000Z\t27\t00000000 69 94 3f 7d ef 3b b8 be f8 a1 46 87 28 92 a3 9b
                00000010 e3 cb\tNIZOSBOSE
                19\tibm\t0.151\t2018-01-01T00:38:00.000000Z\ttrue\tH\t0.39201296350741366\t0.5700419\t748\t\t\t-8060696376111078264\t1970-01-01T05:00:00.000000Z\t11\t00000000 10 20 81 c6 3d bc b5 05 2b 73 51 cf c3 7e c0 1d
                00000010 6c a9\tTDCEBYWXBBZV
                20\tgoogl\t0.624\t2018-01-01T00:40:00.000000Z\tfalse\tY\t0.5863937813368164\t0.21032876\t834\t2015-10-15T00:48:00.413Z\tHYRX\t7913225810447636126\t1970-01-01T05:16:40.000000Z\t12\t00000000 f6 78 09 1c 5d 88 f5 52 fd 36 02 50 d9 a0 b5 90
                00000010 6c 9c 23\tILLEYMIWTCWLFORG
                21\tmsft\t0.597\t2018-01-01T00:42:00.000000Z\ttrue\tP\t0.6690790546123128\t0.65911466\t974\t\tVTJW\t8843532011989881581\t1970-01-01T05:33:20.000000Z\t17\t00000000 a2 3c d0 65 5e b7 95 2e 4a af c6 d0 19 6a de 46
                00000010 04 d3\tZZBBUKOJSOLDYR
                22\tgoogl\t0.7020000000000001\t2018-01-01T00:44:00.000000Z\ttrue\tR\t0.7134568516750471\t0.09213334\t879\t2015-03-07T18:51:10.265Z\tHYRX\t5447530387277886439\t1970-01-01T05:50:00.000000Z\t2\t\tQSQJGDIHHNSS
                23\tibm\t0.5730000000000001\t2018-01-01T00:46:00.000000Z\ttrue\tV\t0.32282028174282695\tnull\t791\t2015-10-07T21:38:49.138Z\tPEHN\t4430387718690044436\t1970-01-01T06:06:40.000000Z\t34\t\tZVQQHSQSPZPB
                24\tmsft\t0.23800000000000002\t2018-01-01T00:48:00.000000Z\ttrue\t\t0.47930730718677406\t0.69366693\t635\t2015-10-11T00:49:46.817Z\tCPSW\t3860877990849202595\t1970-01-01T06:23:20.000000Z\t14\t\tPZNYVLTPKBBQ
                25\tmsft\t0.918\t2018-01-01T00:50:00.000000Z\tfalse\t\t0.32613652012030125\t0.33935094\t176\t2015-02-06T18:42:24.631Z\t\t-8352023907145286323\t1970-01-01T06:40:00.000000Z\t14\t00000000 6a 9b cd bb 2e 74 cd 44 54 13 3f ff\tIGENFEL
                26\tibm\t0.33\t2018-01-01T00:52:00.000000Z\tfalse\tM\t0.19823647700531244\tnull\t557\t2015-01-30T03:27:34.392Z\t\t5324839128380055812\t1970-01-01T06:56:40.000000Z\t25\t00000000 25 07 db 62 44 33 6e 00 8e 93 bd 27 42 f8 25 2a
                00000010 42 71 a3 7a\tDNZNLCNGZTOY
                27\tmsft\t0.673\t2018-01-01T00:54:00.000000Z\tfalse\tP\t0.527776712010911\t0.023669481\t517\t2015-05-20T07:51:29.675Z\tPEHN\t-7667438647671231061\t1970-01-01T07:13:20.000000Z\t22\t00000000 61 99 be 2d f5 30 78 6d 5a 3b\t
                28\tgoogl\t0.17300000000000001\t2018-01-01T00:56:00.000000Z\tfalse\tY\t0.991107083990332\t0.6699251\t324\t2015-03-27T18:25:29.970Z\t\t-4241819446186560308\t1970-01-01T07:30:00.000000Z\t35\t00000000 34 cd 15 35 bb a4 a3 c8 66 0c 40 71 ea 20\tTHMHZNVZHCNX
                29\tibm\t0.24\t2018-01-01T00:58:00.000000Z\tfalse\t\tnull\t0.55051345\t667\t2015-12-17T04:08:24.080Z\tPEHN\t-1549327479854558367\t1970-01-01T07:46:40.000000Z\t10\t00000000 03 5b 11 44 83 06 63 2b 58 3b 4b b7 e2 7f ab 6e
                00000010 23 03 dd\t
                30\tibm\t0.607\t2018-01-01T01:00:00.000000Z\ttrue\tF\t0.47808302567081573\t0.010880172\t998\t2015-04-30T21:40:32.732Z\tCPSW\t4654788096008024367\t1970-01-01T08:03:20.000000Z\t32\t\tJLKTRD
                31\tibm\t0.181\t2018-01-01T01:02:00.000000Z\tfalse\tCDE\t0.5455175324785665\t0.82485497\t905\t2015-03-02T13:31:56.918Z\tLVSY\t-4086246124104754347\t1970-01-01T00:00:00.000000Z\t26\t00000000 4b c0 d9 1c 71 cf 5a 8f 21 06 b2 3f\t
                32\tibm\t0.47300000000000003\t2018-01-01T01:04:00.000000Z\tfalse\tABC\t0.0396096812427591\t0.078288496\t42\t2015-05-21T22:28:44.644Z\tKKUS\t2296041148680180183\t1970-01-01T00:16:40.000000Z\t35\t\tSVCLLERSMKRZ
                33\tibm\t0.6\t2018-01-01T01:06:00.000000Z\tfalse\tCDE\t0.11423618345717534\t0.9925168\t288\t2015-11-17T19:46:21.874Z\tLVSY\t-5669452046744991419\t1970-01-01T00:33:20.000000Z\t43\t00000000 ef 2d 99 66 3d db c1 cc b8 82 3d ec f3 66 5e 70
                00000010 38 5e\tBWWXFQDCQSCMO
                34\tmsft\t0.867\t2018-01-01T01:08:00.000000Z\tfalse\tKZZ\t0.7593868458005614\tnull\t177\t2015-01-12T08:29:36.861Z\t\t7660755785254391246\t1970-01-01T00:50:00.000000Z\t22\t00000000 a0 ba a5 d1 63 ca 32 e5 0d 68 52 c6 94 c3 18 c9
                00000010 7c\t
                35\tgoogl\t0.11\t2018-01-01T01:10:00.000000Z\tfalse\t\t0.3619006645431899\t0.1061278\t510\t2015-09-11T19:36:06.058Z\t\t-8165131599894925271\t1970-01-01T01:06:40.000000Z\t4\t\tGZGKCGBZDMGYDEQ
                36\tibm\t0.07200000000000001\t2018-01-01T01:12:00.000000Z\ttrue\tABC\t0.12049392901868938\t0.7399948\t65\t2015-06-24T11:48:21.316Z\t\t7391407846465678094\t1970-01-01T01:23:20.000000Z\t39\t00000000 bb c3 ec 4b 97 27 df cd 7a 14 07 92 01 f5 6a\t
                37\tmsft\t0.73\t2018-01-01T01:14:00.000000Z\ttrue\tABC\t0.2717670505640706\t0.20943618\t941\t2015-02-13T23:00:15.193Z\tLVSY\t-4554200170857361590\t1970-01-01T01:40:00.000000Z\t11\t00000000 3f 4e 27 42 f2 f8 5e 29 d3 b9 67 75 95 fa 1f 92
                00000010 24 b1\tWYUHNBCCPM
                38\tgoogl\t0.59\t2018-01-01T01:16:00.000000Z\ttrue\tABC\t0.1296510741209903\t0.45522648\t350\t2015-05-27T12:47:41.516Z\tHGKR\t7992851382615210277\t1970-01-01T01:56:40.000000Z\t26\t\tKUNRDCWNPQYTEW
                39\tibm\t0.47700000000000004\t2018-01-01T01:18:00.000000Z\ttrue\t\t0.110401374979613\t0.42038977\t701\t2015-02-06T16:19:37.448Z\tHGKR\t7258963507745426614\t1970-01-01T02:13:20.000000Z\t13\t\tFCSRED
                40\tmsft\t0.009000000000000001\t2018-01-01T01:20:00.000000Z\ttrue\tCDE\t0.10288432263881209\t0.93362087\t626\t2015-07-16T10:03:42.421Z\tKKUS\t5578476878779881545\t1970-01-01T02:30:00.000000Z\t14\t00000000 3f d6 88 3a 93 ef 24 a5 e2 bc 86 f9 92 a3 f1 92
                00000010 08 f1 96 7f\tWUVMBPSVEZDY
                41\tibm\t0.255\t2018-01-01T01:22:00.000000Z\tfalse\tCDE\t0.007868356216637062\t0.0238384\t610\t2015-08-16T21:13:37.471Z\t\t-1995707592048806500\t1970-01-01T02:46:40.000000Z\t49\t\tXGYTEQCHND
                42\tmsft\t0.9490000000000001\t2018-01-01T01:24:00.000000Z\ttrue\tCDE\t0.09594113652452096\tnull\t521\t2015-12-25T22:48:17.395Z\tHGKR\t-7773905708214258099\t1970-01-01T03:03:20.000000Z\t31\t00000000 b8 17 f7 41 ff c1 a7 5c c3 31 17 dd 8d\tSXQSTVSTYSWHLSWP
                43\tgoogl\t0.056\t2018-01-01T01:26:00.000000Z\tfalse\tABC\t0.922772279885169\t0.6153355\t497\t2015-04-20T22:03:28.690Z\tHGKR\t-3371567840873310066\t1970-01-01T03:20:00.000000Z\t28\t00000000 b2 31 9c 69 be 74 9a ad cc cf b8 e4 d1 7a 4f\tEODDBHEVGXY
                44\tgoogl\t0.552\t2018-01-01T01:28:00.000000Z\tfalse\tABC\t0.1760335737117784\t0.15482622\t707\t\tLVSY\t3865339280024677042\t1970-01-01T03:36:40.000000Z\t15\t\tBIDSTDTFB
                45\tgoogl\t0.032\t2018-01-01T01:30:00.000000Z\ttrue\tKZZ\tnull\t0.46317148\t309\t2015-09-22T19:28:39.051Z\tLVSY\t8710436463015317840\t1970-01-01T03:53:20.000000Z\t9\t00000000 66 ca 85 56 e2 44 db b8 e9 93 fc d9 cb 99\tCIYIXGHRQQTKO
                46\tgoogl\t0.064\t2018-01-01T01:32:00.000000Z\tfalse\t\tnull\t0.30057436\t272\t2015-11-11T13:18:22.490Z\tLMSR\t8918536674918169108\t1970-01-01T04:10:00.000000Z\t34\t00000000 27 c7 97 9b 8b f8 04 6f d6 af 3f 2f 84 d5 12 fb
                00000010 71 99 34\tQUJJFGQIZKM
                47\tgoogl\t0.183\t2018-01-01T01:34:00.000000Z\ttrue\tCDE\t0.5155110628992104\t0.8307896\t1002\t2015-06-19T13:11:21.018Z\tHGKR\t-4579557415183386099\t1970-01-01T04:26:40.000000Z\t34\t00000000 92 ff 37 63 be 5f b7 70 a0 07 8f 33\tIHCTIVYIVCHUC
                48\tgoogl\t0.164\t2018-01-01T01:36:00.000000Z\ttrue\tABC\t0.18100042286604445\t0.5755603\t415\t2015-04-28T21:13:18.568Z\t\t7970442953226983551\t1970-01-01T04:43:20.000000Z\t19\t\t
                49\tibm\t0.048\t2018-01-01T01:38:00.000000Z\ttrue\t\t0.3744661371925302\t0.12639552\t28\t2015-09-06T14:09:17.223Z\tHGKR\t-7172806426401245043\t1970-01-01T05:00:00.000000Z\t29\t00000000 42 9e 8a 86 17 89 6b c0 cd a4 21 12 b7 e3\tRPYKHPMBMDR
                50\tibm\t0.706\t2018-01-01T01:40:00.000000Z\tfalse\tKZZ\t0.4743479290495217\t0.5189641\t864\t2015-04-26T09:59:33.624Z\tKKUS\t2808899229016932370\t1970-01-01T05:16:40.000000Z\t5\t00000000 39 dc 8c 6c 6b ac 60 aa bc f4 27 61 78\tPGHPS
                51\tgoogl\t0.761\t2018-01-01T01:42:00.000000Z\ttrue\tABC\t0.25251288918411996\tnull\t719\t2015-05-22T06:14:06.815Z\tHGKR\t7822359916932392178\t1970-01-01T05:33:20.000000Z\t2\t00000000 26 4f e4 51 37 85 e1 e4 6e 75 fc f4 57 0e 7b 09
                00000010 de 09 5e d7\tWCDVPWCYCTDDNJ
                52\tgoogl\t0.512\t2018-01-01T01:44:00.000000Z\tfalse\tABC\t0.4112208369860437\t0.27559507\t740\t2015-02-23T09:03:19.389Z\tHGKR\t1930705357282501293\t1970-01-01T05:50:00.000000Z\t19\t\t
                53\tgoogl\t0.106\t2018-01-01T01:46:00.000000Z\ttrue\tABC\t0.5869842992348637\t0.4214564\t762\t2015-03-07T03:16:06.453Z\tHGKR\t-7872707389967331757\t1970-01-01T06:06:40.000000Z\t3\t00000000 8d ca 1d d0 b2 eb 54 3f 32 82\tQQDOZFIDQTYO
                54\tmsft\t0.266\t2018-01-01T01:48:00.000000Z\tfalse\t\t0.26652004252953776\t0.091148734\t937\t\t\t-7761587678997431446\t1970-01-01T06:23:20.000000Z\t39\t00000000 53 28 c0 93 b2 7b c7 55 0c dd fd c1\t
                """;

        String query = "select * from y limit 4,-6";
        testLimit(expected, expected2, query);
    }

    @Test
    public void testTopKDoesNotPeelExtraNullColumnSplice() throws Exception {
        // WINDOW JOIN with always-false ON wraps the master in an ExtraNullColumnCursorFactory
        // that splices in NULL columns for every aggregate from the (vacant) right side. The
        // parallel top-K must not build itself under that wrapper; otherwise top-K iterates the
        // master directly and silently drops the window aggregate.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO trades VALUES " +
                    "('2023-01-01T09:10:00.000000Z', 'AAA', 100.0)," +
                    "('2023-01-01T09:11:00.000000Z', 'BBB', 200.0)," +
                    "('2023-01-01T09:12:00.000000Z', 'CCC', 300.0)," +
                    "('2023-01-01T09:13:00.000000Z', 'DDD', 400.0)");
            execute("INSERT INTO prices VALUES ('2023-01-01T09:00:00.000000Z', 'AAA', 1.0)");

            // ORDER BY a real master column. Pre-fix the gate peeled the splice and produced
            // three columns; post-fix the splice is preserved and window_price is present (NULL).
            assertQuery("SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price " +
                    "FROM trades t " +
                    "WINDOW JOIN prices p ON (0 = 1) " +
                    "RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING " +
                    "ORDER BY t.sym DESC LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tprice\tts\twindow_price
                            DDD\t400.0\t2023-01-01T09:13:00.000000Z\tnull
                            CCC\t300.0\t2023-01-01T09:12:00.000000Z\tnull
                            BBB\t200.0\t2023-01-01T09:11:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testTopKDoesNotPeelExtraNullColumnSpliceOrderByNullColumn() throws Exception {
        // ORDER BY a column that exists only in the spliced layer. Pre-fix this hit
        // AssertionError: index out of bounds, 3 >= 3 from SortFactoryGenerator
        // because the gate translated the projected index against the unwrapped master metadata.
        // Post-fix the splice is the page-frame leaf, baseMetadata covers the null column, and
        // top-K runs to completion (all rows tie on NULL — comparator stability picks any 3).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE prices (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO trades VALUES " +
                    "('2023-01-01T09:10:00.000000Z', 'AAA', 100.0)," +
                    "('2023-01-01T09:11:00.000000Z', 'BBB', 200.0)," +
                    "('2023-01-01T09:12:00.000000Z', 'CCC', 300.0)," +
                    "('2023-01-01T09:13:00.000000Z', 'DDD', 400.0)");
            execute("INSERT INTO prices VALUES ('2023-01-01T09:00:00.000000Z', 'AAA', 1.0)");

            // We assert column count and that window_price is NULL on every returned row;
            // exact row order on a degenerate all-NULL key is implementation defined.
            try (
                    RecordCursorFactory factory = select(
                            "SELECT t.sym, t.price, t.ts, sum(p.price) AS window_price " +
                                    "FROM trades t " +
                                    "WINDOW JOIN prices p ON (0 = 1) " +
                                    "RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING " +
                                    "ORDER BY window_price DESC LIMIT 3");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertEquals(4, factory.getMetadata().getColumnCount());
                int rows = 0;
                while (cursor.hasNext()) {
                    Assert.assertTrue(Double.isNaN(cursor.getRecord().getDouble(3)));
                    rows++;
                }
                Assert.assertEquals(3, rows);
            }
        });
    }

    @Test
    public void testTopKThroughProjection() throws Exception {
        // ts2 is reversed relative to ts: x=1 -> ts2=1000us, x=1000 -> ts2=1us.
        // A regression that mistranslated ORDER BY ts2 to the designated
        // timestamp ts would return the x=1000..996 rows instead of x=1..5.
        assertMemoryLeak(() -> {
            execute("create table tab as (" +
                    "  select x, x::timestamp as ts, (1_001 - x)::timestamp as ts2" +
                    "  from long_sequence(1_000)" +
                    ") timestamp (ts) partition by hour wal");
            drainWalQueue();

            String expected = """
                    x\tx1\tts\tts2
                    1\t1\t1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.001000Z
                    2\t2\t1970-01-01T00:00:00.000002Z\t1970-01-01T00:00:00.000999Z
                    3\t3\t1970-01-01T00:00:00.000003Z\t1970-01-01T00:00:00.000998Z
                    4\t4\t1970-01-01T00:00:00.000004Z\t1970-01-01T00:00:00.000997Z
                    5\t5\t1970-01-01T00:00:00.000005Z\t1970-01-01T00:00:00.000996Z
                    """;
            assertQuery("select x, * from tab where ts2 in '1970' order by ts2 desc limit 5")
                    .noLeakCheck()
                    .timestampDesc("ts2")
                    .expectSize()
                    .returns(expected);

            assertQuery("select x, * from tab where ts2 in '2099' order by ts2 desc limit 5")
                    .noLeakCheck()
                    .timestampDesc("ts2")
                    .expectSize()
                    .returns("x\tx1\tts\tts2\n");
        });
    }

    @Test
    public void testReversePageFrameNegativeLimitCircuitBreakerCleanup() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 20);
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "  select x, (to_timestamp('2024-01-01', 'yyyy-MM-dd') + (x - 1) * 60_000_000L) ts, ('s' || x)::varchar s" +
                    "  from long_sequence(300)" +
                    ") timestamp(ts) partition by hour wal");
            drainWalQueue();

            final String[] queries = {
                    "select x, ts, s from t where ts between '2024-01-01T00:10:00' and '2024-01-01T04:25:00' limit -180, -30",
                    "select x, ts, s from t where ts between '2024-01-01T00:10:00' and '2024-01-01T04:25:00' order by ts desc limit -180, -30"
            };

            for (String query : queries) {
                assertReverseLimitCircuitBreakerSweep(query);
            }

            execute("alter table t convert partition to parquet list " +
                    "'2024-01-01T00', '2024-01-01T01', '2024-01-01T02', '2024-01-01T03'");
            drainWalQueue();

            for (String query : queries) {
                assertReverseLimitCircuitBreakerSweep(query);
            }
        });
    }

    @Test
    public void testReversePageFrameNegativeLimitIntervalAndEdgeCases() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "  select x, (to_timestamp('2024-01-01', 'yyyy-MM-dd') + (x - 1) * 60_000_000L) ts, 's' || x s" +
                    "  from long_sequence(200)" +
                    ") timestamp(ts) partition by hour");

            // Interval scan has unknown base size (-1), so unfiltered negative LIMIT takes reverse page-frame path.
            assertQuery("select x, ts, s from t where ts between '2024-01-01T00:10:00' and '2024-01-01T02:50:00' limit -1")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts\ts
                            171\t2024-01-01T02:50:00.000000Z\ts171
                            """);

            assertQuery("select x, ts, s from t where ts between '2024-01-01T00:10:00' and '2024-01-01T02:50:00' limit -5, -2")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts\ts
                            167\t2024-01-01T02:46:00.000000Z\ts167
                            168\t2024-01-01T02:47:00.000000Z\ts168
                            169\t2024-01-01T02:48:00.000000Z\ts169
                            """);

            assertQuery("select x, ts, s from t where ts between '2024-01-01T00:10:00' and '2024-01-01T02:50:00' order by ts desc limit -1")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns("""
                            x\tts\ts
                            11\t2024-01-01T00:10:00.000000Z\ts11
                            """);

            assertQuery("select x, ts, s from t where ts between '2024-01-01T00:10:00' and '2024-01-01T02:50:00' order by ts desc limit -5, -2")
                    .noLeakCheck()
                    .timestampDesc("ts")
                    .expectSize()
                    .returns("""
                            x\tts\ts
                            15\t2024-01-01T00:14:00.000000Z\ts15
                            14\t2024-01-01T00:13:00.000000Z\ts14
                            13\t2024-01-01T00:12:00.000000Z\ts13
                            """);

            // Equal negative bounds -> empty cursor; oversized negative limit -> whole interval.
            assertQuery("select x, ts, s from t where ts between '2024-01-01T00:10:00' and '2024-01-01T02:50:00' limit -5, -5")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("x\tts\ts\n");

            assertQuery("select count() from (select * from t where ts between '2024-01-01T00:10:00' and '2024-01-01T02:50:00' limit -10)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n10\n");

            // Verify calculateSize() -> toTop() -> skipRows() -> hasNext() -> recordAt() lifecycle.
            final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
            try (RecordCursorFactory factory = select("select x, ts, s from t where ts between '2024-01-01T00:10:00' and '2024-01-01T02:50:00' limit -5");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final RecordCursor.Counter counter = new RecordCursor.Counter();
                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                Assert.assertEquals(5L, counter.get());
                if (!isBatch) {
                    Assert.assertEquals(5L, cursor.size());
                }

                cursor.toTop();
                counter.set(2);
                cursor.skipRows(counter, Long.MAX_VALUE);
                Assert.assertEquals(0L, counter.get());
                Assert.assertTrue(cursor.hasNext());
                final io.questdb.cairo.sql.Record rec = cursor.getRecord();
                Assert.assertEquals(169L, rec.getLong(0));
                if (!isBatch) {
                    // Random-access recordAt() is a LEGACY ReverseLimitPageFrameRecordCursor capability.
                    final long rowId = rec.getRowId();
                    final io.questdb.cairo.sql.Record recB = cursor.getRecordB();
                    cursor.recordAt(recB, rowId);
                    Assert.assertEquals(169L, recB.getLong(0));
                }
            }
        });
    }

    @Test
    public void testReversePageFrameNegativeLimitMultiFrameNativeAndParquet() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 20);
        assertMemoryLeak(() -> {
            execute("create table t as (" +
                    "  select x, (to_timestamp('2024-01-01', 'yyyy-MM-dd') + (x - 1) * 60_000_000L) ts, ('s' || x)::varchar s" +
                    "  from long_sequence(300)" +
                    ") timestamp(ts) partition by hour wal");
            drainWalQueue();

            // Pass 1: all-native multi-partition frames.
            assertMultiFrameReverseLimitMatchesFilteredOracle();

            // Pass 2: convert first four partitions to Parquet (3 row groups of 20 rows each) + 1 native partition.
            execute("alter table t convert partition to parquet list " +
                    "'2024-01-01T00', '2024-01-01T01', '2024-01-01T02', '2024-01-01T03'");
            drainWalQueue();
            assertMultiFrameReverseLimitMatchesFilteredOracle();
        });
    }

    private void assertLimitReachesTrailingCrossJoinInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x aid, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b AS (SELECT x bid FROM long_sequence(3))");
            execute("CREATE TABLE c AS (SELECT x cid FROM long_sequence(2))");
            assertQuery("SELECT a.aid, b.bid FROM a CROSS JOIN b JOIN c ON b.bid = c.cid WHERE a.aid > 1 LIMIT -5")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -5 skip-rows: baseRows-5 take-rows-max: 5
                                SelectedRecord
                                    Cross Join
                                        Hash Join Light
                                          condition: c.cid=b.bid
                                            Last Rows
                                              limit: 5
                                                PageFrame
                                                    Row backward scan
                                                    Frame backward scan on: b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: c
                                        Materialize
                                            Async JIT Filter workers: 1
                                              limit: 5
                                              filter: 1<aid
                                                PageFrame
                                                    Row backward scan
                                                    Frame backward scan on: a
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Limit                |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |  2 |   └─Cross Join       |       |       1 |
                            |* 3 |     ├─Hash Join      |       |       1 |
                            |  4 |     │ ├─Table Scan   | b     |       1 |
                            |  5 |     │ └─Hash Build   |       |       1 |
                            |  6 |     │   └─Table Scan | c     |       1 |
                            |  7 |     └─Build          |       |       1 |
                            |* 8 |       └─Table Scan   | a     |       1 |
                            -----------------------------------------------
                            
                              0 - limit: -5
                              1 - columns: [a.aid, b.bid]
                              3 - condition: b.bid = c.cid
                              8 - filter: a.aid > 1
                            """)
                    .returns("""
                            aid\tbid
                            16\t2
                            17\t2
                            18\t2
                            19\t2
                            20\t2
                            """);
            assertQuery("SELECT a.aid, b.bid FROM a CROSS JOIN b JOIN c ON b.bid = c.cid WHERE a.aid > 1 LIMIT 5")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            Limit value: 5 skip-rows-max: 0 take-rows-max: 5
                                SelectedRecord
                                    Cross Join
                                        Hash Join Light
                                          condition: c.cid=b.bid
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: c
                                        Materialize
                                            Async JIT Filter workers: 1
                                              limit: 5
                                              filter: 1<aid
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: a
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Limit                |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |  2 |   └─Cross Join       |       |       1 |
                            |* 3 |     ├─Hash Join      |       |       1 |
                            |  4 |     │ ├─Table Scan   | b     |       1 |
                            |  5 |     │ └─Hash Build   |       |       1 |
                            |  6 |     │   └─Table Scan | c     |       1 |
                            |  7 |     └─Build          |       |       1 |
                            |* 8 |       └─Table Scan   | a     |       1 |
                            -----------------------------------------------
                            
                              0 - limit: 5
                              1 - columns: [a.aid, b.bid]
                              3 - condition: b.bid = c.cid
                              8 - filter: a.aid > 1
                            """)
                    .returns("""
                            aid\tbid
                            2\t1
                            3\t1
                            4\t1
                            5\t1
                            6\t1
                            """);
            assertQuery("SELECT b.bid, a.aid FROM b CROSS JOIN a WHERE a.aid > 1 LIMIT -5")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -5 skip-rows: baseRows-5 take-rows-max: 5
                                SelectedRecord
                                    Cross Join
                                        Last Rows
                                          limit: 5
                                            PageFrame
                                                Row backward scan
                                                Frame backward scan on: b
                                        Materialize
                                            Async JIT Filter workers: 1
                                              limit: 5
                                              filter: 1<aid
                                                PageFrame
                                                    Row backward scan
                                                    Frame backward scan on: a
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Limit              |       |       1 |
                            |  1 | └─Projection       |       |       1 |
                            |  2 |   └─Cross Join     |       |       1 |
                            |  3 |     ├─Table Scan   | b     |       1 |
                            |  4 |     └─Build        |       |       1 |
                            |* 5 |       └─Table Scan | a     |       1 |
                            ---------------------------------------------
                            
                              0 - limit: -5
                              1 - columns: [b.bid, a.aid]
                              5 - filter: a.aid > 1
                            """)
                    .returns("""
                            bid\taid
                            3\t16
                            3\t17
                            3\t18
                            3\t19
                            3\t20
                            """);
            // the filter of a returns no more rows from its end than the maximum negative LIMIT
            assertQuery("SELECT count() FROM (SELECT b.bid, a.aid FROM b CROSS JOIN a WHERE a.aid > 1 LIMIT -10_001)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            57
                            """);
            // the filter reads both inputs, so it may reject the last rows of a
            assertQuery("SELECT b.bid, a.aid FROM b CROSS JOIN a WHERE a.aid > b.bid * 6 LIMIT -5")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -5 skip-rows: baseRows-5 take-rows-max: 5
                                SelectedRecord
                                    Filter filter: b.bid*6<a.aid
                                        Cross Join
                                            Last Rows
                                              limit: 5
                                                PageFrame
                                                    Row backward scan
                                                    Frame backward scan on: b
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: a
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Limit                |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |* 2 |   └─Filter           |       |       1 |
                            |  3 |     └─Cross Join     |       |       1 |
                            |  4 |       ├─Table Scan   | b     |       1 |
                            |  5 |       └─Build        |       |       1 |
                            |  6 |         └─Table Scan | a     |       1 |
                            -----------------------------------------------
                            
                              0 - limit: -5
                              1 - columns: [b.bid, a.aid]
                              2 - filter: a.aid > b.bid * 6
                            """)
                    .returns("""
                            bid\taid
                            2\t18
                            2\t19
                            2\t20
                            3\t19
                            3\t20
                            """);
            // a is not the last input, so the last rows read more of a than the LIMIT
            assertQuery("SELECT b.bid, a.aid, c.cid FROM b CROSS JOIN a CROSS JOIN c WHERE a.aid > 1 LIMIT -5")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Limit value: -5 skip-rows: baseRows-5 take-rows-max: 5
                                SelectedRecord
                                    Cross Join
                                        Cross Join
                                            Last Rows
                                              limit: 5
                                                PageFrame
                                                    Row backward scan
                                                    Frame backward scan on: b
                                            Materialize
                                                Async JIT Filter workers: 1
                                                  filter: 1<aid
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: a
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: c
                            """)
                    .withBatchPlan("""
                            -----------------------------------------------
                            | Id | Operation            | Table | Workers |
                            -----------------------------------------------
                            |  0 | Limit                |       |       1 |
                            |  1 | └─Projection         |       |       1 |
                            |  2 |   └─Cross Join       |       |       1 |
                            |  3 |     ├─Cross Join     |       |       1 |
                            |  4 |     │ ├─Table Scan   | b     |       1 |
                            |  5 |     │ └─Build        |       |       1 |
                            |* 6 |     │   └─Table Scan | a     |       1 |
                            |  7 |     └─Build          |       |       1 |
                            |  8 |       └─Table Scan   | c     |       1 |
                            -----------------------------------------------
                            
                              0 - limit: -5
                              1 - columns: [b.bid, a.aid, c.cid]
                              6 - filter: a.aid > 1
                            """)
                    .returns("""
                            bid\taid\tcid
                            3\t18\t2
                            3\t19\t1
                            3\t19\t2
                            3\t20\t1
                            3\t20\t2
                            """);
        });
    }

    private void assertMultiFrameReverseLimitMatchesFilteredOracle() throws Exception {
        final String[] whereClauses = {
                "ts between '2024-01-01T00:10:00' and '2024-01-01T04:25:00'",
                "(ts between '2024-01-01T00:10:00' and '2024-01-01T00:40:00' or ts between '2024-01-01T02:15:00' and '2024-01-01T03:45:00')",
                "ts between '2023-12-31T00:00:00' and '2023-12-31T01:00:00'",
                "ts between '2024-01-01T01:00:10' and '2024-01-01T01:00:50'",
                "ts between '2024-01-02T00:00:00' and '2024-01-02T01:00:00'"
        };
        final String[] orderClauses = {"", " order by ts desc"};
        final String[] limitClauses = {
                "limit -1",
                "limit -100",
                "limit -500",
                "limit -120, -15",
                "limit -180, -80",
                "limit -256, -200",
                "limit -500, -300",
                "limit -10, -10"
        };
        final StringSink expected = new StringSink();
        final StringSink actual = new StringSink();
        for (String where : whereClauses) {
            for (String order : orderClauses) {
                for (String limit : limitClauses) {
                    final String query = "select x, ts, s from t where " + where + order + " " + limit;
                    final String oracle = "select x, ts, s from t where (" + where + ") and x > 0" + order + " " + limit;
                    expected.clear();
                    actual.clear();
                    TestUtils.printSql(engine, sqlExecutionContext, oracle, expected);
                    TestUtils.printSql(engine, sqlExecutionContext, query, actual);
                    TestUtils.assertEquals("mismatch for: " + query, expected, actual);
                }
            }
        }

        // Lifecycle across multiple slices (both ASC and DESC): calculateSize, toTop, hasNext, skipRows, recordAt.
        final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
        for (String order : orderClauses) {
            final String query = "select x, ts, s from t where ts between '2024-01-01T00:10:00' and '2024-01-01T04:25:00'"
                    + order + " limit -180, -30";
            final LongList expectedX = new LongList();
            final LongList rowIds = new LongList();
            try (RecordCursorFactory factory = select(query);
                 RecordCursor cursor = (isBatch ? factory : factory.getBaseFactory()).getCursor(sqlExecutionContext)) {
                if (!isBatch) {
                    // ReverseLimitPageFrameRecordCursor is a LEGACY-only cursor implementation.
                    Assert.assertEquals("ReverseLimitPageFrameRecordCursor", cursor.getClass().getSimpleName());
                }

                final RecordCursor.Counter counter = new RecordCursor.Counter();
                cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                Assert.assertEquals(150L, counter.get());
                if (!isBatch) {
                    Assert.assertEquals(150L, cursor.size());
                }

                cursor.toTop();
                final io.questdb.cairo.sql.Record rec = cursor.getRecord();
                while (cursor.hasNext()) {
                    expectedX.add(rec.getLong(0));
                    if (!isBatch) {
                        rowIds.add(rec.getRowId());
                    }
                }
                Assert.assertEquals(150, expectedX.size());

                if (!isBatch) {
                    // recordAt across non-current slices (first, middle, last) while positioned at the end.
                    final io.questdb.cairo.sql.Record recB = cursor.getRecordB();
                    for (int idx : new int[]{0, 1, 49, 50, 100, 148, 149}) {
                        cursor.recordAt(recB, rowIds.getQuick(idx));
                        final long x = expectedX.getQuick(idx);
                        Assert.assertEquals("recordAt x at idx=" + idx, x, recB.getLong(0));
                        TestUtils.assertEquals("s" + x, recB.getVarcharA(2).toString());
                    }
                }

                // skipRows crossing multiple slice boundaries.
                cursor.toTop();
                counter.set(75);
                cursor.skipRows(counter, Long.MAX_VALUE);
                Assert.assertEquals(0L, counter.get());
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(expectedX.getQuick(75), rec.getLong(0));

                // skipRows to the exact end of the remaining slices.
                counter.set(74);
                cursor.skipRows(counter, Long.MAX_VALUE);
                Assert.assertEquals(0L, counter.get());
                Assert.assertFalse(cursor.hasNext());

                // skipRows past the end leaves leftover count in counter.
                cursor.toTop();
                counter.set(200);
                cursor.skipRows(counter, Long.MAX_VALUE);
                Assert.assertEquals(50L, counter.get());
                Assert.assertFalse(cursor.hasNext());
            }

            // skipRows on a fresh (unfetched) cursor with countOnly (maxRowsAfterSkip == 0).
            try (RecordCursorFactory factory = select(query);
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final RecordCursor.Counter counter = new RecordCursor.Counter();
                counter.set(150);
                cursor.skipRows(counter, 0);
                Assert.assertEquals(0L, counter.get());
                Assert.assertFalse(cursor.hasNext());
            }
        }
    }

    @Test
    public void testTopKThroughVirtualProjection() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab as (" +
                    "  select x, x::timestamp as ts, (1_001 - x)::timestamp as ts2" +
                    "  from long_sequence(1_000)" +
                    ") timestamp (ts) partition by hour wal");
            drainWalQueue();

            String expected = """
                    x_plus
                    2
                    3
                    4
                    5
                    6
                    """;
            assertQuery("select x + 1 as x_plus from tab where ts2 in '1970' order by ts2 desc limit 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);

            // repeated execution must not leak filter, function, page-frame or
            // comparator state across the stolen filter's transfer to the top-K.
            for (int i = 0; i < 5; i++) {
                assertQuery("select x + 1 as x_plus from tab where ts2 in '1970' order by ts2 desc limit 1")
                        .noLeakCheck()
                        .expectSize()
                        .returns("x_plus\n2\n");
            }
        });
    }

    @Test
    public void testTopN() throws Exception {
        String expected = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                1\tmsft\t0.509\t2018-01-01T00:02:00.000000Z\tfalse\tU\t0.5243722859289777\t0.8072372\t365\t2015-05-02T19:30:57.935Z\t\t-4485747798769957016\t1970-01-01T00:00:00.000000Z\t19\t00000000 19 c4 95 94 36 53 49 b4 59 7e 3b 08 a1 1e\tYSBEOUOJSHRUEDRQ
                2\tgoogl\t0.423\t2018-01-01T00:04:00.000000Z\tfalse\tG\t0.5298405941762054\tnull\t493\t2015-04-09T11:42:28.332Z\tHYRX\t-8811278461560712840\t1970-01-01T00:16:40.000000Z\t29\t00000000 53 d0 fb 64 bb 1a d4 f0 2d 40 e2 4b b1 3e e3 f1\t
                3\tgoogl\t0.17400000000000002\t2018-01-01T00:06:00.000000Z\tfalse\tW\t0.8828228366697741\t0.72300154\t845\t2015-08-26T10:57:26.275Z\tVTJW\t9029468389542245059\t1970-01-01T00:33:20.000000Z\t46\t00000000 e5 61 2f 64 0e 2c 7f d7 6f b8 c9 ae 28 c7 84 47\tDSWUGSHOLNV
                4\tibm\t0.148\t2018-01-01T00:08:00.000000Z\ttrue\tI\t0.3456897991538844\t0.24008358\t775\t2015-08-03T15:58:03.335Z\tVTJW\t-8910603140262731534\t1970-01-01T00:50:00.000000Z\t24\t00000000 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69 38 e1 77 9a
                00000010 e7 0c 89\tLJUMLGLHMLLEO
                5\tgoogl\t0.868\t2018-01-01T00:10:00.000000Z\ttrue\tZ\t0.4274704286353759\t0.021189213\t179\t\t\t5746626297238459939\t1970-01-01T01:06:40.000000Z\t35\t00000000 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb\tRGIIH
                """;

        testLimit(expected, expected, "select * from y limit 5");
    }

    @Test
    public void testTopN2() throws Exception {
        String expected = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                1\tmsft\t0.509\t2018-01-01T00:02:00.000000Z\tfalse\tU\t0.5243722859289777\t0.8072372\t365\t2015-05-02T19:30:57.935Z\t\t-4485747798769957016\t1970-01-01T00:00:00.000000Z\t19\t00000000 19 c4 95 94 36 53 49 b4 59 7e 3b 08 a1 1e\tYSBEOUOJSHRUEDRQ
                2\tgoogl\t0.423\t2018-01-01T00:04:00.000000Z\tfalse\tG\t0.5298405941762054\tnull\t493\t2015-04-09T11:42:28.332Z\tHYRX\t-8811278461560712840\t1970-01-01T00:16:40.000000Z\t29\t00000000 53 d0 fb 64 bb 1a d4 f0 2d 40 e2 4b b1 3e e3 f1\t
                3\tgoogl\t0.17400000000000002\t2018-01-01T00:06:00.000000Z\tfalse\tW\t0.8828228366697741\t0.72300154\t845\t2015-08-26T10:57:26.275Z\tVTJW\t9029468389542245059\t1970-01-01T00:33:20.000000Z\t46\t00000000 e5 61 2f 64 0e 2c 7f d7 6f b8 c9 ae 28 c7 84 47\tDSWUGSHOLNV
                4\tibm\t0.148\t2018-01-01T00:08:00.000000Z\ttrue\tI\t0.3456897991538844\t0.24008358\t775\t2015-08-03T15:58:03.335Z\tVTJW\t-8910603140262731534\t1970-01-01T00:50:00.000000Z\t24\t00000000 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69 38 e1 77 9a
                00000010 e7 0c 89\tLJUMLGLHMLLEO
                5\tgoogl\t0.868\t2018-01-01T00:10:00.000000Z\ttrue\tZ\t0.4274704286353759\t0.021189213\t179\t\t\t5746626297238459939\t1970-01-01T01:06:40.000000Z\t35\t00000000 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb\tRGIIH
                """;

        testLimit(expected, expected, "select * from y limit 0,5");
    }

    @Test
    public void testTopNIndexVariable() throws Exception {
        final String query = "select * from y limit $1";
        assertMemoryLeak(() -> {
            try {
                String expected1 = """
                        i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                        1\tmsft\t0.509\t2018-01-01T00:02:00.000000Z\tfalse\tU\t0.5243722859289777\t0.8072372\t365\t2015-05-02T19:30:57.935Z\t\t-4485747798769957016\t1970-01-01T00:00:00.000000Z\t19\t00000000 19 c4 95 94 36 53 49 b4 59 7e 3b 08 a1 1e\tYSBEOUOJSHRUEDRQ
                        2\tgoogl\t0.423\t2018-01-01T00:04:00.000000Z\tfalse\tG\t0.5298405941762054\tnull\t493\t2015-04-09T11:42:28.332Z\tHYRX\t-8811278461560712840\t1970-01-01T00:16:40.000000Z\t29\t00000000 53 d0 fb 64 bb 1a d4 f0 2d 40 e2 4b b1 3e e3 f1\t
                        3\tgoogl\t0.17400000000000002\t2018-01-01T00:06:00.000000Z\tfalse\tW\t0.8828228366697741\t0.72300154\t845\t2015-08-26T10:57:26.275Z\tVTJW\t9029468389542245059\t1970-01-01T00:33:20.000000Z\t46\t00000000 e5 61 2f 64 0e 2c 7f d7 6f b8 c9 ae 28 c7 84 47\tDSWUGSHOLNV
                        4\tibm\t0.148\t2018-01-01T00:08:00.000000Z\ttrue\tI\t0.3456897991538844\t0.24008358\t775\t2015-08-03T15:58:03.335Z\tVTJW\t-8910603140262731534\t1970-01-01T00:50:00.000000Z\t24\t00000000 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69 38 e1 77 9a
                        00000010 e7 0c 89\tLJUMLGLHMLLEO
                        """;

                String expected2 = """
                        i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                        1\tmsft\t0.509\t2018-01-01T00:02:00.000000Z\tfalse\tU\t0.5243722859289777\t0.8072372\t365\t2015-05-02T19:30:57.935Z\t\t-4485747798769957016\t1970-01-01T00:00:00.000000Z\t19\t00000000 19 c4 95 94 36 53 49 b4 59 7e 3b 08 a1 1e\tYSBEOUOJSHRUEDRQ
                        2\tgoogl\t0.423\t2018-01-01T00:04:00.000000Z\tfalse\tG\t0.5298405941762054\tnull\t493\t2015-04-09T11:42:28.332Z\tHYRX\t-8811278461560712840\t1970-01-01T00:16:40.000000Z\t29\t00000000 53 d0 fb 64 bb 1a d4 f0 2d 40 e2 4b b1 3e e3 f1\t
                        3\tgoogl\t0.17400000000000002\t2018-01-01T00:06:00.000000Z\tfalse\tW\t0.8828228366697741\t0.72300154\t845\t2015-08-26T10:57:26.275Z\tVTJW\t9029468389542245059\t1970-01-01T00:33:20.000000Z\t46\t00000000 e5 61 2f 64 0e 2c 7f d7 6f b8 c9 ae 28 c7 84 47\tDSWUGSHOLNV
                        4\tibm\t0.148\t2018-01-01T00:08:00.000000Z\ttrue\tI\t0.3456897991538844\t0.24008358\t775\t2015-08-03T15:58:03.335Z\tVTJW\t-8910603140262731534\t1970-01-01T00:50:00.000000Z\t24\t00000000 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69 38 e1 77 9a
                        00000010 e7 0c 89\tLJUMLGLHMLLEO
                        5\tgoogl\t0.868\t2018-01-01T00:10:00.000000Z\ttrue\tZ\t0.4274704286353759\t0.021189213\t179\t\t\t5746626297238459939\t1970-01-01T01:06:40.000000Z\t35\t00000000 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb\tRGIIH
                        6\tmsft\t0.297\t2018-01-01T00:12:00.000000Z\tfalse\tY\t0.2672120489216767\t0.13264287\t215\t\t\t-8534688874718947140\t1970-01-01T01:23:20.000000Z\t34\t00000000 1c 0b 20 a2 86 89 37 11 2c 14\tUSZMZVQE
                        """;

                execute(
                        "create table y as (" +
                                "select" +
                                " cast(x as int) i," +
                                " rnd_symbol('msft','ibm', 'googl') sym2," +
                                " round(rnd_double(0), 3) price," +
                                " to_timestamp('2018-01', 'yyyy-MM') + x * 120000000 timestamp," +
                                " rnd_boolean() b," +
                                " rnd_str(1,1,2) c," +
                                " rnd_double(2) d," +
                                " rnd_float(2) e," +
                                " rnd_short(10,1024) f," +
                                " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
                                " rnd_symbol(4,4,4,2) ik," +
                                " rnd_long() j," +
                                " timestamp_sequence(0, 1000000000) k," +
                                " rnd_byte(2,50) l," +
                                " rnd_bin(10, 20, 2) m," +
                                " rnd_str(5,16,2) n" +
                                " from long_sequence(30)" +
                                ") timestamp(timestamp)"
                );

                bindVariableService.setLong(0, 4);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("timestamp")
                        .expectSize()
                        .returns(expected1);
                bindVariableService.setLong(0, 6);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("timestamp")
                        .expectSize()
                        .returns(expected2);
            } finally {
                engine.clear();
            }
        });
    }

    @Test
    public void testTopNVariable() throws Exception {
        final String query = "select * from y limit :lim";
        assertMemoryLeak(() -> {
            try {
                String expected1 = """
                        i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                        1\tmsft\t0.509\t2018-01-01T00:02:00.000000Z\tfalse\tU\t0.5243722859289777\t0.8072372\t365\t2015-05-02T19:30:57.935Z\t\t-4485747798769957016\t1970-01-01T00:00:00.000000Z\t19\t00000000 19 c4 95 94 36 53 49 b4 59 7e 3b 08 a1 1e\tYSBEOUOJSHRUEDRQ
                        2\tgoogl\t0.423\t2018-01-01T00:04:00.000000Z\tfalse\tG\t0.5298405941762054\tnull\t493\t2015-04-09T11:42:28.332Z\tHYRX\t-8811278461560712840\t1970-01-01T00:16:40.000000Z\t29\t00000000 53 d0 fb 64 bb 1a d4 f0 2d 40 e2 4b b1 3e e3 f1\t
                        3\tgoogl\t0.17400000000000002\t2018-01-01T00:06:00.000000Z\tfalse\tW\t0.8828228366697741\t0.72300154\t845\t2015-08-26T10:57:26.275Z\tVTJW\t9029468389542245059\t1970-01-01T00:33:20.000000Z\t46\t00000000 e5 61 2f 64 0e 2c 7f d7 6f b8 c9 ae 28 c7 84 47\tDSWUGSHOLNV
                        4\tibm\t0.148\t2018-01-01T00:08:00.000000Z\ttrue\tI\t0.3456897991538844\t0.24008358\t775\t2015-08-03T15:58:03.335Z\tVTJW\t-8910603140262731534\t1970-01-01T00:50:00.000000Z\t24\t00000000 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69 38 e1 77 9a
                        00000010 e7 0c 89\tLJUMLGLHMLLEO
                        """;

                String expected2 = """
                        i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                        1\tmsft\t0.509\t2018-01-01T00:02:00.000000Z\tfalse\tU\t0.5243722859289777\t0.8072372\t365\t2015-05-02T19:30:57.935Z\t\t-4485747798769957016\t1970-01-01T00:00:00.000000Z\t19\t00000000 19 c4 95 94 36 53 49 b4 59 7e 3b 08 a1 1e\tYSBEOUOJSHRUEDRQ
                        2\tgoogl\t0.423\t2018-01-01T00:04:00.000000Z\tfalse\tG\t0.5298405941762054\tnull\t493\t2015-04-09T11:42:28.332Z\tHYRX\t-8811278461560712840\t1970-01-01T00:16:40.000000Z\t29\t00000000 53 d0 fb 64 bb 1a d4 f0 2d 40 e2 4b b1 3e e3 f1\t
                        3\tgoogl\t0.17400000000000002\t2018-01-01T00:06:00.000000Z\tfalse\tW\t0.8828228366697741\t0.72300154\t845\t2015-08-26T10:57:26.275Z\tVTJW\t9029468389542245059\t1970-01-01T00:33:20.000000Z\t46\t00000000 e5 61 2f 64 0e 2c 7f d7 6f b8 c9 ae 28 c7 84 47\tDSWUGSHOLNV
                        4\tibm\t0.148\t2018-01-01T00:08:00.000000Z\ttrue\tI\t0.3456897991538844\t0.24008358\t775\t2015-08-03T15:58:03.335Z\tVTJW\t-8910603140262731534\t1970-01-01T00:50:00.000000Z\t24\t00000000 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69 38 e1 77 9a
                        00000010 e7 0c 89\tLJUMLGLHMLLEO
                        5\tgoogl\t0.868\t2018-01-01T00:10:00.000000Z\ttrue\tZ\t0.4274704286353759\t0.021189213\t179\t\t\t5746626297238459939\t1970-01-01T01:06:40.000000Z\t35\t00000000 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb\tRGIIH
                        6\tmsft\t0.297\t2018-01-01T00:12:00.000000Z\tfalse\tY\t0.2672120489216767\t0.13264287\t215\t\t\t-8534688874718947140\t1970-01-01T01:23:20.000000Z\t34\t00000000 1c 0b 20 a2 86 89 37 11 2c 14\tUSZMZVQE
                        """;

                execute(
                        "create table y as (" +
                                "select" +
                                " cast(x as int) i," +
                                " rnd_symbol('msft','ibm', 'googl') sym2," +
                                " round(rnd_double(0), 3) price," +
                                " to_timestamp('2018-01', 'yyyy-MM') + x * 120000000 timestamp," +
                                " rnd_boolean() b," +
                                " rnd_str(1,1,2) c," +
                                " rnd_double(2) d," +
                                " rnd_float(2) e," +
                                " rnd_short(10,1024) f," +
                                " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
                                " rnd_symbol(4,4,4,2) ik," +
                                " rnd_long() j," +
                                " timestamp_sequence(0, 1000000000) k," +
                                " rnd_byte(2,50) l," +
                                " rnd_bin(10, 20, 2) m," +
                                " rnd_str(5,16,2) n" +
                                " from long_sequence(30)" +
                                ") timestamp(timestamp)"
                );

                bindVariableService.setLong("lim", 4);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("timestamp")
                        .expectSize()
                        .returns(expected1);
                bindVariableService.setLong("lim", 6);
                assertQuery(query)
                        .noLeakCheck()
                        .timestamp("timestamp")
                        .expectSize()
                        .returns(expected2);
            } finally {
                engine.clear();
            }
        });
    }

    @Test
    public void testTopRange() throws Exception {
        String expected = """
                i\tsym2\tprice\ttimestamp\tb\tc\td\te\tf\tg\tik\tj\tk\tl\tm\tn
                5\tgoogl\t0.868\t2018-01-01T00:10:00.000000Z\ttrue\tZ\t0.4274704286353759\t0.021189213\t179\t\t\t5746626297238459939\t1970-01-01T01:06:40.000000Z\t35\t00000000 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb\tRGIIH
                6\tmsft\t0.297\t2018-01-01T00:12:00.000000Z\tfalse\tY\t0.2672120489216767\t0.13264287\t215\t\t\t-8534688874718947140\t1970-01-01T01:23:20.000000Z\t34\t00000000 1c 0b 20 a2 86 89 37 11 2c 14\tUSZMZVQE
                """;

        String query = "select * from y limit 4,6";
        testLimit(expected, expected, query);
    }

    private static void assertNonDeterministic(String query, Class<? extends RecordCursorFactory> factoryClass, boolean isNonDeterministic)
            throws SqlException {
        // RecordCursorFactory.isNonDeterministic() is a LEGACY optimizer flag; BATCH derives determinism from the logical plan.
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory factory = select(query)) {
            RecordCursorFactory node = factory;
            while (node.getClass() != factoryClass) {
                node = node.getBaseFactory();
            }
            Assert.assertEquals(isNonDeterministic, node.isNonDeterministic());
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    private static void assertReadsNoCountedRows(String query, boolean isFullFat) throws SqlException {
        TestLatchedCounterFunctionFactory.reset(null);
        final RecordCursor.Counter counter = new RecordCursor.Counter();
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = compileWithFullFatJoins(compiler, query, isFullFat);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            Assert.assertFalse(query, cursor.hasNext());
            cursor.toTop();
            cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
            Assert.assertEquals(query, 0, counter.get());
            cursor.toTop();
            counter.set(3);
            cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
            Assert.assertEquals(query, 3, counter.get());
            cursor.toTop();
            final long size = cursor.size();
            Assert.assertTrue(query, size == 0 || size == -1);
        }
        if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
            // LEGACY short-circuits building the hash-join slave when the master is empty; BATCH builds the right side eagerly.
            Assert.assertEquals(query, 0, TestLatchedCounterFunctionFactory.getCount());
        }
    }

    private static void assertSlaveRowReads(String query, int expectedReads) throws SqlException {
        TestLatchedCounterFunctionFactory.reset(null);
        try (
                RecordCursorFactory factory = select(query);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            while (cursor.hasNext()) {
                cursor.getRecord();
            }
        }
        if (expectedReads > 0 || sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
            // LEGACY short-circuits building the hash-join slave when the master is empty; BATCH builds the right side eagerly.
            Assert.assertEquals(expectedReads, TestLatchedCounterFunctionFactory.getCount());
        }
    }

    private static void assertSlaveRowReads(RecordCursorFactory factory, int expectedReads, String expectedRows) throws SqlException {
        TestLatchedCounterFunctionFactory.reset(null);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            sink.clear();
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        TestUtils.assertEquals(expectedRows, sink);
        if (expectedReads > 0 || sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
            // LEGACY short-circuits building the hash-join slave when the master is empty; BATCH builds the right side eagerly.
            Assert.assertEquals(expectedReads, TestLatchedCounterFunctionFactory.getCount());
        }
    }

    private static RecordCursorFactory compileWithFullFatJoins(SqlCompiler compiler, String query, boolean isFullFat) throws SqlException {
        compiler.setFullFatJoins(isFullFat);
        return select(compiler, query, sqlExecutionContext);
    }

    private static String lastRows(String rows, int count) {
        final int headerEnd = rows.indexOf('\n');
        int start = rows.length() - 1;
        for (int i = 0; i < count && start > headerEnd; i++) {
            start = rows.lastIndexOf('\n', start - 1);
        }
        return rows.substring(0, headerEnd + 1) + rows.substring(start + 1);
    }

    private static String rowRange(String rows, int lo, int hi) {
        final int headerEnd = rows.indexOf('\n');
        int start = headerEnd + 1;
        for (int i = 0; i < lo && start < rows.length(); i++) {
            start = rows.indexOf('\n', start) + 1;
        }
        int end = start;
        for (int i = lo; i < hi && end < rows.length(); i++) {
            end = rows.indexOf('\n', end) + 1;
        }
        return rows.substring(0, headerEnd + 1) + rows.substring(start, end);
    }

    private static void setLimitBindVariable(int type, long value) throws SqlException {
        switch (type) {
            case ColumnType.LONG -> bindVariableService.setLong(0, value);
            case ColumnType.INT -> bindVariableService.setInt(0, (int) value);
            case ColumnType.SHORT -> bindVariableService.setShort(0, (short) value);
            default -> bindVariableService.setByte(0, (byte) value);
        }
    }

    private static void testLimitDefinesBindVariables0(String sqlText, int bindVarCount) throws SqlException {
        // ensure clear test environment
        sqlExecutionContext.getBindVariableService().clear();
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            try (RecordCursorFactory ignored = compiler.compile(sqlText, sqlExecutionContext).getRecordCursorFactory()) {
                for (int i = 0; i < bindVarCount; i++) {
                    Function fun = sqlExecutionContext.getBindVariableService().getFunction(i);
                    Assert.assertNotNull(fun);
                    Assert.assertEquals(ColumnType.LONG, fun.getType());
                    Assert.assertEquals(Numbers.LONG_NULL, fun.getLong(null));
                }
            }
        }
    }

    private void testInvalidNegativeLimit() throws Exception {
        final int maxLimit = configuration.getSqlMaxNegativeLimit();

        assertMemoryLeak(() -> {
            execute("create table y as (" +
                    "select" +
                    " cast(x as int) i," +
                    " to_timestamp('2018-01', 'yyyy-MM') + x * 120000000 timestamp" +
                    " from long_sequence(100)" +
                    ") timestamp(timestamp)");

            // the filter cannot hold the last rows a constant past the maximum selects, so the LIMIT reads all rows
            assertRowCount("select * from y where i > 0 limit -" + (maxLimit + 1), 100);

            // Numbers.LONG_NULL IS Long.MIN_VALUE, so that bit pattern is not a negative limit of
            // magnitude 2^63 - it is a NULL limit, which means "no limit". The unfiltered path has
            // always read it that way, so the filtered path has to agree: an unset LIMIT :lim bind
            // variable must not turn a working query into an error just because a WHERE was added.
            // A bind variable feeds the exact value without the parser rejecting the out-of-range
            // literal first.
            sqlExecutionContext.getBindVariableService().clear();
            sqlExecutionContext.getBindVariableService().setLong("lim", Long.MIN_VALUE);
            assertRowCount("select * from y where i > 0 limit :lim", 100);
            assertRowCount("select * from y limit :lim", 100);
            // The same through the NULL spelling, and with the JIT filter in play.
            sqlExecutionContext.getBindVariableService().clear();
            assertRowCount("select * from y where i > 0 limit null::long", 100);
            assertRowCount("select * from y limit null::long", 100);

            // past the maximum, a filter given a bind variable's value reads all rows and keeps the last ones
            sqlExecutionContext.getBindVariableService().setLong("lim", -(maxLimit + 1));
            assertRowCount("select * from y where i > 0 limit :lim", 100);
        });
    }

    private void assertNullFirstBoundReadsZero(String select, String expectedIds, String plan) throws Exception {
        final String expected = "id\n" + expectedIds;
        assertQuery(select + " LIMIT NULL::LONG, 3")
                .noLeakCheck()
                .expectSize()
                .withPlanContaining(plan)
                .withBatchPlanContaining(select.contains("ORDER BY") ? "Top K" : "Limit", "limit: null, 3")
                .returns(expected);
        bindVariableService.clear();
        bindVariableService.setLong(0, Numbers.LONG_NULL);
        bindVariableService.setLong(1, 3);
        assertQuery(select + " LIMIT $1, $2").noLeakCheck().expectSize().returns(expected);
    }

    private void createJoinLimitTables() throws SqlException {
        execute("CREATE TABLE t AS (SELECT (x * 1_000_000)::TIMESTAMP ts, x % 5 l, x::INT i FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE sp (ts TIMESTAMP, l LONG, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO sp VALUES
                    ('1970-01-01T00:00:00.500000Z', 0, 100),
                    ('1970-01-01T00:00:01.500000Z', 0, 101),
                    ('1970-01-01T00:00:02.500000Z', 1, 102),
                    ('1970-01-01T00:00:03.500000Z', 2, 103)
                """);
    }

    private void createNullFirstBoundTable() throws SqlException {
        execute("CREATE TABLE t (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO t VALUES (5, 0), (3, 1), (1, 2), (4, 3), (2, 4)");
    }

    private void assertEveryLimitPath(LimitPathAssertion assertion) throws Exception {
        execute("CREATE TABLE tango (id LONG)");
        execute("INSERT INTO tango SELECT x FROM long_sequence(10)");
        assertion.run("SELECT id FROM tango LIMIT ", "Limit left: ", "id\n1\n2\n3\n");
        assertion.run("SELECT id FROM tango ORDER BY id DESC LIMIT ", "Encode sort light lo: ", "id\n10\n9\n8\n");
        assertion.run(
                "SELECT id FROM (SELECT id FROM tango UNION ALL SELECT id FROM tango) ORDER BY id DESC LIMIT ",
                "Encode sort lo: ",
                "id\n10\n10\n9\n"
        );
        setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, "false");
        assertion.run("SELECT id FROM tango ORDER BY id DESC LIMIT ", "Sort light lo: ", "id\n10\n9\n8\n");
    }

    private void assertRowCount(String query, long expected) throws SqlException {
        try (final RecordCursorFactory factory = select(query)) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                long count = 0;
                while (cursor.hasNext()) {
                    count++;
                }
                Assert.assertEquals(query, expected, count);
            }
        }
    }

    private void testLimit(String expected1, String expected2, String query) throws Exception {
        assertMemoryLeak(() -> {
            execute(createTableDdl);

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected1);

            execute(
                    "insert into y select * from " +
                            "(select" +
                            " cast(x + 30 as int) i," +
                            " rnd_symbol('msft','ibm', 'googl') sym2," +
                            " round(rnd_double(0), 3) price," +
                            " to_timestamp('2018-01', 'yyyy-MM') + (x + 30) * 120000000 timestamp," +
                            " rnd_boolean() b," +
                            " rnd_str('ABC', 'CDE', null, 'KZZ') c," +
                            " rnd_double(2) d," +
                            " rnd_float(2) e," +
                            " rnd_short(10,1024) f," +
                            " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
                            " rnd_symbol(4,4,4,2) ik," +
                            " rnd_long() j," +
                            " timestamp_sequence(0, 1000000000) k," +
                            " rnd_byte(2,50) l," +
                            " rnd_bin(10, 20, 2) m," +
                            " rnd_str(5,16,2) n" +
                            " from long_sequence(30)" +
                            ") timestamp(timestamp)"
            );

            assertQuery(query)
                    .timestamp("timestamp")
                    .expectSize()
                    .returns(expected2);
        });
    }

    private void assertReverseLimitCircuitBreakerSweep(String query) throws Exception {
        final StringSink expected = new StringSink();
        TestUtils.printSql(engine, sqlExecutionContext, query, expected);

        final SqlExecutionCircuitBreaker prev = sqlExecutionContext.getCircuitBreaker();
        final TripAtCheckCircuitBreaker breaker = new TripAtCheckCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, Long.MAX_VALUE);
        try {
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);

            int openFailures = 0;
            int iterFailures = 0;
            final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
            try (RecordCursorFactory factory = select(query)) {
                final RecordCursorFactory limitFactory = isBatch ? factory : factory.getBaseFactory();
                boolean completed = false;
                for (long tripAt = 1; !completed; tripAt++) {
                    breaker.arm(tripAt);
                    RecordCursor cursor = null;
                    try {
                        cursor = limitFactory.getCursor(sqlExecutionContext);
                        if (!isBatch) {
                            Assert.assertEquals("ReverseLimitPageFrameRecordCursor", cursor.getClass().getSimpleName());
                        }
                        final io.questdb.cairo.sql.Record rec = cursor.getRecord();
                        while (cursor.hasNext()) {
                            rec.getLong(0);
                        }
                        completed = true;
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                        if (cursor == null) {
                            openFailures++;
                        } else {
                            iterFailures++;
                        }
                    } finally {
                        Misc.free(cursor);
                    }
                    // Assert while factory is still open so factory.close() cannot hide a leaked reader.
                    Assert.assertEquals("leaked reader while factory open at tripAt=" + tripAt, 0, engine.getBusyReaderCount());
                }
                if (isBatch) {
                    // BATCH executes the reverse-limit pipeline during iteration rather than inside getCursor().
                    Assert.assertTrue("expected circuit breaker to trip at least once", openFailures + iterFailures > 0);
                } else {
                    Assert.assertTrue("expected getCursor() to trip at least once", openFailures > 0);
                    Assert.assertTrue("expected cursor iteration to trip at least once", iterFailures > 0);
                }

                breaker.arm(Long.MAX_VALUE);
                final StringSink actual = new StringSink();
                try (RecordCursor cursor = limitFactory.getCursor(sqlExecutionContext)) {
                    if (!isBatch) {
                        Assert.assertEquals("ReverseLimitPageFrameRecordCursor", cursor.getClass().getSimpleName());
                    }
                    final RecordMetadata metadata = limitFactory.getMetadata();
                    CursorPrinter.println(metadata, actual);
                    final io.questdb.cairo.sql.Record rec = cursor.getRecord();
                    while (cursor.hasNext()) {
                        TestUtils.println(rec, metadata, actual);
                    }
                }
                TestUtils.assertEquals(expected, actual);
                Assert.assertEquals(0, engine.getBusyReaderCount());
            }

            // Fresh factory: trip on the first open before reverseCursor has ever succeeded.
            for (long tripAt = 1; tripAt <= openFailures; tripAt++) {
                try (RecordCursorFactory factory = select(query)) {
                    final RecordCursorFactory limitFactory = isBatch ? factory : factory.getBaseFactory();
                    breaker.arm(tripAt);
                    try (RecordCursor cursor = limitFactory.getCursor(sqlExecutionContext)) {
                        Assert.fail("expected interruption during getCursor() at tripAt=" + tripAt + ", got " + cursor);
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                    }
                    Assert.assertEquals("leaked reader on fresh factory at tripAt=" + tripAt, 0, engine.getBusyReaderCount());
                }
            }
        } finally {
            ((SqlExecutionContextImpl) sqlExecutionContext).with(prev);
        }
    }

    private void testLimitMinusOne() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t1 (ts timestamp, id symbol)");

            String inserts = """
                    insert into t1 values (0L, 'abc')
                    insert into t1 values (2L, 'a1')
                    insert into t1 values (3L, 'abc')
                    insert into t1 values (4L, 'abc')
                    insert into t1 values (5L, 'a2')""";

            for (String sql : inserts.split("\\r?\\n")) {
                execute(sql);
            }

            assertQuery("select * from t1 where id = 'abc' limit -1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            ts\tid
                            1970-01-01T00:00:00.000004Z\tabc
                            """);

            // now with a virtual column
            assertQuery("select 42*42 as the_answer, ts, id from t1 where id = 'abc' limit -1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            the_answer\tts\tid
                            1764\t1970-01-01T00:00:00.000004Z\tabc
                            """);
        });
    }

    @FunctionalInterface
    private interface LimitPathAssertion {
        void run(String queryPrefix, String planFragment, String firstThreeRows) throws Exception;
    }
}
