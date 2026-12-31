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

import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

public class RndMemoizationTest extends AbstractCairoTest {

    @Test
    public void insertRndValues() throws Exception {
        allowFunctionMemoization();

        execute("create table t(b byte, c char, dt date, d double, f float, i int, ip ipv4, l256 long256, l long, s short, ts timestamp, u uuid, bool boolean)");
        for (int j = 0; j < 5; j++) {
            execute("insert into t values (rnd_byte(), rnd_char(), rnd_date(), rnd_double(), rnd_float(), rnd_int(), rnd_ipv4(), rnd_long256(), rnd_long(), rnd_short(), rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'),0), rnd_uuid4(), rnd_boolean())");
        }

        assertQuery("select * from t limit 10")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        b\tc\tdt\td\tf\ti\tip\tl256\tl\ts\tts\tu\tbool
                        76\tT\t1970-01-01T01:45:29.025Z\t0.12966659791573354\t0.28455776\t1326447242\t35.86.82.23\t0x322a2198864beb14797fa69eb8fec6cce8beef38cd7bb3d8db2d34586f6275fa\t7513930126251977934\t-24335\t2015-02-03T06:25:32.160816Z\t716de3d2-5dcc-4d91-9fa2-397a5d8c84c4\tfalse
                        74\tS\t1970-01-01T01:02:34.893Z\t0.7611029514995744\t0.5243723\t-1849627000\t170.161.43.222\t0x38b73d329210d2774cdfb9e29522133c87aa0968faec6879a0d8cea7196b33a0\t7039584373105579285\t-30872\t2015-07-29T12:16:46.224603Z\t05374f5f-bcef-4819-923e-b59d99c647af\tfalse
                        77\tY\t1970-01-01T00:55:56.086Z\t0.0035983672154330515\t0.5249321\t1699553881\t66.56.51.126\t0x63eb3740c80f661e9c8afa23e6ca6ca17c1b058af93c08086bafc47f4abcd93b\t-8889930662239044040\t12941\t2015-08-14T03:10:00.784479Z\tbccb30ed-7795-4bc8-9f20-a35e80e154f4\ttrue
                        103\tO\t1970-01-01T01:54:23.064Z\t0.9038068796506872\t0.12026119\t-1272693194\t4.17.166.106\t0xbacd57f41b59057caa237cfb02a208e494cfe42988a633de738bab883dc7e332\t-7885528361265853230\t18229\t2015-07-05T05:27:40.318830Z\t336dc434-790e-4331-abbf-cf66bab932fc\tfalse
                        31\tJ\t1970-01-01T02:24:01.409Z\t0.022965637512889825\t0.24593449\t-2034804966\t10.52.79.142\t0x60802a2ca499f211b771e27f939096b9c356f99ae70523b585b80cec619f9178\t7585187984144261203\t25296\t2015-04-13T22:30:14.635949Z\t9a77e857-727e-451a-bd67-d36a09a1b5bb\tfalse
                        """);

    }

    @Test
    public void testIPv4() throws Exception {
        allowFunctionMemoization();
        assertQuery("select rnd_ipv4() i, i::string from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        i\tcast
                        187.139.150.80\t187.139.150.80
                        18.206.96.238\t18.206.96.238
                        92.80.211.65\t92.80.211.65
                        212.159.205.29\t212.159.205.29
                        4.98.173.21\t4.98.173.21
                        199.122.166.85\t199.122.166.85
                        79.15.250.138\t79.15.250.138
                        35.86.82.23\t35.86.82.23
                        111.98.117.250\t111.98.117.250
                        205.123.179.216\t205.123.179.216
                        """);
    }

    @Test
    public void testMemoizedFunctionsTriggerFullMaterialization() throws Exception {
        allowFunctionMemoization();
        assertQuery("select rnd_int()+1 x1, x1+1 x12 from long_sequence(3) order by x12;")
                .noLeakCheck()
                .returnsOnce("""
                        x1\tx12
                        -1148479919\t-1148479918
                        315515119\t315515120
                        1548800834\t1548800835
                        """);
    }

    @Test
    public void testRndArray() throws Exception {
        allowFunctionMemoization();
        assertQuery("select rnd_double_array(1, 2) arr, arr[1] first_elem, first_elem * 2 doubled from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        arr	first_elem	doubled
                        [0.2845577791213847,0.20447441837877756]	0.2845577791213847	0.5691155582427694
                        [0.19202208853547864,0.5093827001617407,0.11427984775756228,0.5243722859289777,null,null,0.7261136209823622,0.4224356661645131,null,0.3100545983862456,0.1985581797355932]	0.19202208853547864	0.3840441770709573
                        [null,0.021651819007252326,null,null,0.15786635599554755]	null	null
                        [null,null,0.9687423276940171,null]	null	null
                        [null,null,0.7883065830055033,null,0.4138164748227684,0.5522494170511608,0.2459345277606021,null,null,0.8847591603509142,0.4900510449885239,null]	null	null
                        [0.18769708157331322,0.16381374773748514,0.6590341607692226,null,null,null,0.8837421918800907,0.05384400312338511,null,0.7230015763133606]	0.18769708157331322	0.37539416314662644
                        [0.5406709846540508,null,0.9269068519549879,null,null,null,0.1202416087573498,null,0.6230184956534065,0.42020442539326086,null,null,0.4971342426836798,null,0.5065228336156442]	0.5406709846540508	1.0813419693081017
                        [0.8940917126581895,0.2879973939681931,null]	0.8940917126581895	1.788183425316379
                        [0.5797447096307482,0.9455893004802433,null,null,0.2185865835029681,null,0.24079155981438216,0.10643046345788132]	0.5797447096307482	1.1594894192614964
                        [null,0.3679848625908545]	null	null
                        """);
    }

    @Test
    public void testRndByte() throws Exception {
        allowFunctionMemoization();
        assertQuery("select rnd_byte() b, b + 10 k from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        b\tk
                        76\t86
                        102\t112
                        27\t37
                        87\t97
                        79\t89
                        79\t89
                        122\t132
                        83\t93
                        90\t100
                        76\t86
                        """);
    }

    @Test
    public void testRndChar() throws Exception {
        allowFunctionMemoization();
        assertQuery("select rnd_char() c, to_lowercase(c::string) k from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        c\tk
                        V\tv
                        T\tt
                        J\tj
                        W\tw
                        C\tc
                        P\tp
                        S\ts
                        W\tw
                        H\th
                        Y\ty
                        """);
    }

    @Test
    public void testRndDate() throws Exception {
        allowFunctionMemoization();
        // assertQuery does not reset rnd between SQL executions - using assertSql
        assertQuery("select rnd_date() d, d + 1 k from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        d\tk
                        1970-01-01T02:07:23.856Z\t1970-01-01T02:07:23.856001Z
                        1970-01-01T02:29:52.366Z\t1970-01-01T02:29:52.366001Z
                        1970-01-01T01:45:29.025Z\t1970-01-01T01:45:29.025001Z
                        1970-01-01T01:15:01.475Z\t1970-01-01T01:15:01.475001Z
                        1970-01-01T00:43:07.029Z\t1970-01-01T00:43:07.029001Z
                        1970-01-01T02:07:40.373Z\t1970-01-01T02:07:40.373001Z
                        1970-01-01T00:18:02.998Z\t1970-01-01T00:18:02.998001Z
                        1970-01-01T02:14:51.881Z\t1970-01-01T02:14:51.881001Z
                        1970-01-01T00:14:24.006Z\t1970-01-01T00:14:24.006001Z
                        1970-01-01T00:10:02.536Z\t1970-01-01T00:10:02.536001Z
                        """);
    }

    @Test
    public void testRndDecimal() throws Exception {
        allowFunctionMemoization();
        // Each alias is re-read once, so the projection wraps every storage width in a
        // DecimalFunctionMemoizer. Pinning the drawn value per row catches both a memoizer that
        // re-draws (the pair disagrees) and one that never invalidates (every row repeats row 1).
        assertQuery("""
                SELECT rnd_decimal(2, 1, 2) a, a a2,
                       rnd_decimal(4, 2, 2) b, b b2,
                       rnd_decimal(9, 4, 2) c, c c2,
                       rnd_decimal(18, 4, 2) e, e e2,
                       rnd_decimal(38, 18, 2) f, f f2,
                       rnd_decimal(76, 38, 2) g, g g2
                FROM long_sequence(5)""")
                .noLeakCheck()
                .returnsOnce("""
                        a\ta2\tb\tb2\tc\tc2\te\te2\tf\tf2\tg\tg2
                        3.9\t3.9\t\t\t7357.5701\t7357.5701\t61184357814108.3005\t61184357814108.3005\t\t\t42410546395300151836226305523655526752.83660960515174370725563638714558246094\t42410546395300151836226305523655526752.83660960515174370725563638714558246094
                        2.2\t2.2\t70.80\t70.80\t\t\t40863994239165.1703\t40863994239165.1703\t\t\t14832310603661962183009007960465462563.27016421860803228938933079881231167112\t14832310603661962183009007960465462563.27016421860803228938933079881231167112
                        0.4\t0.4\t82.74\t82.74\t52087.2172\t52087.2172\t10033904595397.3667\t10033904595397.3667\t17088581293595190926.688371824814671897\t17088581293595190926.688371824814671897\t26161279898442918804852603416216986418.87250503716905202176730509926109011283\t26161279898442918804852603416216986418.87250503716905202176730509926109011283
                        7.0\t7.0\t\t\t25389.0364\t25389.0364\t16664082490389.7958\t16664082490389.7958\t16416323169670502455.153885733440205453\t16416323169670502455.153885733440205453\t25363665748183740765358025251209280730.08614983121005465418009508944407191097\t25363665748183740765358025251209280730.08614983121005465418009508944407191097
                        3.5\t3.5\t20.57\t20.57\t\t\t20559518411576.0695\t20559518411576.0695\t6012475275117814766.927126811373876190\t6012475275117814766.927126811373876190\t\t
                        """);
    }

    @Test
    public void testRndDouble() throws Exception {
        allowFunctionMemoization();
        // assertQuery does not reset rnd between SQL executions - using assertSql
        assertQuery("select rnd_double() d, d + 10 k from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        d\tk
                        0.6607777894187332\t10.660777789418733
                        0.2246301342497259\t10.224630134249725
                        0.08486964232560668\t10.084869642325607
                        0.299199045961845\t10.299199045961846
                        0.20447441837877756\t10.204474418378778
                        0.6508594025855301\t10.65085940258553
                        0.8423410920883345\t10.842341092088335
                        0.9856290845874263\t10.985629084587426
                        0.22452340856088226\t10.224523408560882
                        0.5093827001617407\t10.50938270016174
                        """);
    }

    @Test
    public void testRndDoubleBinary() throws Exception {
        allowFunctionMemoization();
        // assertQuery does not reset rnd between SQL executions - using assertSql
        assertQuery("select rnd_double() * 2 d, d + 10 k from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        d\tk
                        1.3215555788374664\t11.321555578837467
                        0.4492602684994518\t10.44926026849945
                        0.16973928465121335\t10.169739284651213
                        0.59839809192369\t10.59839809192369
                        0.4089488367575551\t10.408948836757554
                        1.3017188051710602\t11.30171880517106
                        1.684682184176669\t11.684682184176669
                        1.9712581691748525\t11.971258169174853
                        0.44904681712176453\t10.449046817121765
                        1.0187654003234814\t11.018765400323481
                        """);
    }

    @Test
    public void testRndDoubleUnary() throws Exception {
        allowFunctionMemoization();
        // assertQuery does not reset rnd between SQL executions - using assertSql
        assertQuery("select -rnd_double() d, d + 10 k from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        d\tk
                        -0.6607777894187332\t9.339222210581267
                        -0.2246301342497259\t9.775369865750275
                        -0.08486964232560668\t9.915130357674393
                        -0.299199045961845\t9.700800954038154
                        -0.20447441837877756\t9.795525581621222
                        -0.6508594025855301\t9.34914059741447
                        -0.8423410920883345\t9.157658907911665
                        -0.9856290845874263\t9.014370915412574
                        -0.22452340856088226\t9.775476591439118
                        -0.5093827001617407\t9.49061729983826
                        """);
    }

    @Test
    public void testRndFloat() throws Exception {
        allowFunctionMemoization();
        // assertQuery does not reset rnd between SQL executions - using assertSql
        assertQuery("select rnd_float() d, d + 10 k from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        d\tk
                        0.66077775\t10.660778
                        0.80432236\t10.804322
                        0.22463012\t10.22463
                        0.12966657\t10.129666
                        0.08486962\t10.084869
                        0.28455776\t10.284557
                        0.29919904\t10.299199
                        0.08438319\t10.084383
                        0.20447439\t10.204474
                        0.93446046\t10.934461
                        """);
    }

    @Test
    public void testRndInt() throws Exception {
        allowFunctionMemoization();
        // assertQuery does not reset rnd between SQL executions - using assertSql
        assertQuery("select rnd_int() i, i + 10 k from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        i\tk
                        -1148479920\t-1148479910
                        315515118\t315515128
                        1548800833\t1548800843
                        -727724771\t-727724761
                        73575701\t73575711
                        -948263339\t-948263329
                        1326447242\t1326447252
                        592859671\t592859681
                        1868723706\t1868723716
                        -847531048\t-847531038
                        """);
    }

    @Test
    public void testRndIntBinary() throws Exception {
        allowFunctionMemoization();
        // assertQuery does not reset rnd between SQL executions - using assertSql
        assertQuery("select rnd_int() * 2 i, i + 10 k from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        i\tk
                        1998007456\t1998007466
                        631030236\t631030246
                        -1197365630\t-1197365620
                        -1455449542\t-1455449532
                        147151402\t147151412
                        -1896526678\t-1896526668
                        -1642072812\t-1642072802
                        1185719342\t1185719352
                        -557519884\t-557519874
                        -1695062096\t-1695062086
                        """);
    }

    @Test
    public void testRndIntBinaryAliasReadAtBothWidths() throws Exception {
        allowFunctionMemoization();
        // The alias is read at INT width by its own column and at 64 bits by the sibling cast.
        // Both come from one draw, and the INT expression carries one value, so k is i
        // sign-extended: the memoizer is what keeps the two reads on the same draw, and the
        // one-value rule is what keeps them equal.
        // assertQuery does not reset rnd between SQL executions - using returnsOnce
        assertQuery("select rnd_int() * 2 i, i::long k from long_sequence(5)")
                .noLeakCheck()
                .returnsOnce("""
                        i\tk
                        1998007456\t1998007456
                        631030236\t631030236
                        -1197365630\t-1197365630
                        -1455449542\t-1455449542
                        147151402\t147151402
                        """);
    }

    @Test
    public void testRndIntDivisionAliasReadAtBothWidths() throws Exception {
        allowFunctionMemoization();
        // Division was the operator whose two widths did not agree on their low 32 bits, so a
        // memoizer serving two widths from one draw had to choose which one was authoritative.
        // With one value per expression there is nothing to choose: the quotient is computed at
        // INT width and k is that value sign-extended.
        // assertQuery does not reset rnd between SQL executions - using returnsOnce
        assertQuery("select (rnd_int() * 1000000) / 7 i, i::long k from long_sequence(5)")
                .noLeakCheck()
                .returnsOnce("""
                        i\tk
                        -195726043\t-195726043
                        -252785536\t-252785536
                        180903433\t180903433
                        228961764\t228961764
                        -197678253\t-197678253
                        """);
    }

    @Test
    public void testRndIntUnary() throws Exception {
        allowFunctionMemoization();
        // assertQuery does not reset rnd between SQL executions - using assertSql
        assertQuery("select -rnd_int() i, i + 10 k from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        i\tk
                        1148479920\t1148479930
                        -315515118\t-315515108
                        -1548800833\t-1548800823
                        727724771\t727724781
                        -73575701\t-73575691
                        948263339\t948263349
                        -1326447242\t-1326447232
                        -592859671\t-592859661
                        -1868723706\t-1868723696
                        847531048\t847531058
                        """);
    }

    @Test
    public void testRndLong() throws Exception {
        allowFunctionMemoization();
        // assertQuery does not reset rnd between SQL executions - using assertSql
        assertQuery("select rnd_long() i, i + 10 k from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        i\tk
                        4689592037643856\t4689592037643866
                        4729996258992366\t4729996258992376
                        7746536061816329025\t7746536061816329035
                        -6945921502384501475\t-6945921502384501465
                        8260188555232587029\t8260188555232587039
                        8920866532787660373\t8920866532787660383
                        -7611843578141082998\t-7611843578141082988
                        -5354193255228091881\t-5354193255228091871
                        -2653407051020864006\t-2653407051020863996
                        -1675638984090602536\t-1675638984090602526
                        """);
    }

    @Test
    public void testRndLong256() throws Exception {
        allowFunctionMemoization();
        assertQuery("select rnd_long256() l, l::string s from long_sequence(3)")
                .noLeakCheck()
                .returnsOnce("""
                        l\ts
                        0x9f9b2131d49fcd1d6b8139815c50d3410010cde812ce60ee0010a928bb8b9650\t0x9f9b2131d49fcd1d6b8139815c50d3410010cde812ce60ee0010a928bb8b9650
                        0xb5b2159a23565217965d4c984f0ffa8a7bcd48d8c77aa65572a215ba0462ad15\t0xb5b2159a23565217965d4c984f0ffa8a7bcd48d8c77aa65572a215ba0462ad15
                        0x322a2198864beb14797fa69eb8fec6cce8beef38cd7bb3d8db2d34586f6275fa\t0x322a2198864beb14797fa69eb8fec6cce8beef38cd7bb3d8db2d34586f6275fa
                        """);
    }

    @Test
    public void testRndLongBinary() throws Exception {
        allowFunctionMemoization();
        // assertQuery does not reset rnd between SQL executions - using assertSql
        assertQuery("select rnd_long() * 2 i, i + 10 k from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        i\tk
                        9379184075287712\t9379184075287722
                        9459992517984732\t9459992517984742
                        -2953671950076893566\t-2953671950076893556
                        4554901068940548666\t4554901068940548676
                        -1926366963244377558\t-1926366963244377548
                        -605011008134230870\t-605011008134230860
                        3223056917427385620\t3223056917427385630
                        7738357563253367854\t7738357563253367864
                        -5306814102041728012\t-5306814102041728002
                        -3351277968181205072\t-3351277968181205062
                        """);
    }

    @Test
    public void testRndLongUnary() throws Exception {
        allowFunctionMemoization();
        // assertQuery does not reset rnd between SQL executions - using assertSql
        assertQuery("select -rnd_long() i, i + 10 k from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        i\tk
                        -4689592037643856\t-4689592037643846
                        -4729996258992366\t-4729996258992356
                        -7746536061816329025\t-7746536061816329015
                        6945921502384501475\t6945921502384501485
                        -8260188555232587029\t-8260188555232587019
                        -8920866532787660373\t-8920866532787660363
                        7611843578141082998\t7611843578141083008
                        5354193255228091881\t5354193255228091891
                        2653407051020864006\t2653407051020864016
                        1675638984090602536\t1675638984090602546
                        """);
    }

    @Test
    public void testRndShort() throws Exception {
        allowFunctionMemoization();
        // assertQuery does not reset rnd between SQL executions - using assertSql
        assertQuery("select rnd_short() s, s + 10 k from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        s\tk
                        -27056\t-27046
                        24814\t24824
                        -11455\t-11445
                        -13027\t-13017
                        -21227\t-21217
                        -22955\t-22945
                        -1398\t-1388
                        21015\t21025
                        30202\t30212
                        -19496\t-19486
                        """);
    }

    @Test
    public void testRndStr() throws Exception {
        allowFunctionMemoization();
        assertQuery("select rnd_str(5, 17, 0) s, upper(s) upper, upper || '_UPPER' concat from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        s	upper	concat
                        JWCPSWHYRXPEHN	JWCPSWHYRXPEHN	JWCPSWHYRXPEHN_UPPER
                        GZSXUXIBBTGP	GZSXUXIBBTGP	GZSXUXIBBTGP_UPPER
                        FFYUD	FFYUD	FFYUD_UPPER
                        YQEHBHFOWLP	YQEHBHFOWLP	YQEHBHFOWLP_UPPER
                        YSBEOUOJS	YSBEOUOJS	YSBEOUOJS_UPPER
                        UEDRQQULOFJ	UEDRQQULOFJ	UEDRQQULOFJ_UPPER
                        TJRSZSRYRFB	TJRSZSRYRFB	TJRSZSRYRFB_UPPER
                        MHGOOZZVDZJMY	MHGOOZZVDZJMY	MHGOOZZVDZJMY_UPPER
                        CXZOUIC	CXZOUIC	CXZOUIC_UPPER
                        KGHVUVSD	KGHVUVSD	KGHVUVSD_UPPER
                        """);
    }

    @Test
    public void testRndSymbol() throws Exception {
        allowFunctionMemoization();
        assertQuery("select rnd_symbol('apple', 'banana', 'cherry') sym, upper(sym) upper, upper || '_FRUIT' concat from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        sym	upper	concat
                        apple	APPLE	APPLE_FRUIT
                        apple	APPLE	APPLE_FRUIT
                        banana	BANANA	BANANA_FRUIT
                        cherry	CHERRY	CHERRY_FRUIT
                        cherry	CHERRY	CHERRY_FRUIT
                        cherry	CHERRY	CHERRY_FRUIT
                        cherry	CHERRY	CHERRY_FRUIT
                        banana	BANANA	BANANA_FRUIT
                        apple	APPLE	APPLE_FRUIT
                        banana	BANANA	BANANA_FRUIT
                        """);
    }

    @Test
    public void testRndUuid() throws Exception {
        allowFunctionMemoization();
        assertQuery("select rnd_uuid4() u, u::string from long_sequence(3)")
                .noLeakCheck()
                .returnsOnce("""
                        u\tcast
                        0010cde8-12ce-40ee-8010-a928bb8b9650\t0010cde8-12ce-40ee-8010-a928bb8b9650
                        9f9b2131-d49f-4d1d-ab81-39815c50d341\t9f9b2131-d49f-4d1d-ab81-39815c50d341
                        7bcd48d8-c77a-4655-b2a2-15ba0462ad15\t7bcd48d8-c77a-4655-b2a2-15ba0462ad15
                        """);
    }

    @Test
    public void testRndVarchar() throws Exception {
        allowFunctionMemoization();
        assertQuery("select rnd_varchar(2, 10, 0) v, upper(v) upper, upper || '_UPPER' concat from long_sequence(10)")
                .noLeakCheck()
                .returnsOnce("""
                        v	upper	concat
                        &򗺘|񙈄۲	&򗺘|񙈄۲	&򗺘|񙈄۲_UPPER
                        ǈ2Lg񦯙	Ǉ2LG񦯙	Ǉ2LG񦯙_UPPER
                        ZzV	ZZV	ZZV_UPPER
                        BO^2Y9}#	BO^2Y9}#	BO^2Y9}#_UPPER
                        и򲞤~2󁫓ڎBH뤻䰭	И򲞤~2󁫓ڎBH뤻䰭	И򲞤~2󁫓ڎBH뤻䰭_UPPER
                        :}w?5J8A.m	:}W?5J8A.M	:}W?5J8A.M_UPPER
                        ~Wb	~WB	~WB_UPPER
                        Ɛ㙎ᯤ\\篸{򅿥	Ɛ㙎ᯤ\\篸{򅿥	Ɛ㙎ᯤ\\篸{򅿥_UPPER
                        (OFг󻤒ɜ|\\軦	(OFГ󻤒Ɜ|\\軦	(OFГ󻤒Ɜ|\\軦_UPPER
                        㒾񷚧K裷򃉳+	㒾񷚧K裷򃉳+	㒾񷚧K裷򃉳+_UPPER
                        """);
    }

    @Test
    public void testRndDateAndTimestampBounds() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("""
                    SELECT
                        count() c,
                        min(v) >= 10_000_000_000_000_000L::timestamp_ns lo_ok,
                        max(v) <= 20_000_000_000_000_000L::timestamp_ns hi_ok
                    FROM (SELECT rnd_timestamp_ns(10_000_000_000_000_000L, 20_000_000_000_000_000L, 0) v FROM long_sequence(20))""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c\tlo_ok\thi_ok
                            20\ttrue\ttrue
                            """);

            assertQuery("""
                    SELECT
                        count() c,
                        min(v) >= 1000L::timestamp_ns lo_ok,
                        max(v) <= '1970-01-01T00:00:00.000500000Z'::timestamp_ns hi_ok
                    FROM (SELECT rnd_timestamp_ns(1000L, '1970-01-01T00:00:00.000500000Z'::timestamp_ns, 0) v FROM long_sequence(20))""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c\tlo_ok\thi_ok
                            20\ttrue\ttrue
                            """);

            assertQuery("""
                    SELECT
                        count() c,
                        min(v) >= '2024-01-01T00:00:00.000000000Z'::timestamp_ns lo_ok,
                        max(v) <= '2024-01-02T00:00:00.000000000Z'::timestamp_ns hi_ok
                    FROM (SELECT rnd_timestamp_ns('2024-01-01'::date, '2024-01-02'::date, 0) v FROM long_sequence(20))""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c\tlo_ok\thi_ok
                            20\ttrue\ttrue
                            """);

            assertQuery("""
                    SELECT
                        count() c,
                        min(v) >= '2024-01-01T00:00:00.000000000Z'::timestamp_ns lo_ok,
                        max(v) <= '2024-01-01T00:00:01.000000000Z'::timestamp_ns hi_ok
                    FROM (SELECT rnd_timestamp_ns('2024-01-01'::date, '2024-01-01T00:00:01.000000000Z'::timestamp_ns, 0) v FROM long_sequence(20))""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c\tlo_ok\thi_ok
                            20\ttrue\ttrue
                            """);

            assertQuery("""
                    SELECT
                        count() c,
                        min(v) >= '2024-01-01T00:00:00.000000Z'::timestamp lo_ok,
                        max(v) <= '2024-01-02T00:00:00.000000Z'::timestamp hi_ok
                    FROM (SELECT rnd_timestamp('2024-01-01'::date, '2024-01-02'::date, 0) v FROM long_sequence(20))""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c\tlo_ok\thi_ok
                            20\ttrue\ttrue
                            """);

            assertQuery("""
                    SELECT
                        count() c,
                        sum(CASE WHEN v > (-3_000_000_000L)::date THEN 1 ELSE 0 END) above
                    FROM (SELECT rnd_date(null::int, -3_000_000_000L, 0) v FROM long_sequence(20))""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c\tabove
                            20\t0
                            """);

            assertQuery("SELECT rnd_timestamp_ns(600_000L, '1970-01-01T00:00:00.000500000Z'::timestamp_ns, 0) FROM long_sequence(1)")
                    .noLeakCheck()
                    .fails(7, "invalid range");
            assertQuery("SELECT rnd_timestamp_ns('2024-01-02'::date, '2024-01-01T00:00:00.000000000Z'::timestamp_ns, 0) FROM long_sequence(1)")
                    .noLeakCheck()
                    .fails(7, "invalid range");
            assertQuery("SELECT rnd_timestamp_ns(-3_000_000_000L, null::int, 0) FROM long_sequence(1)")
                    .noLeakCheck()
                    .fails(7, "invalid range");
            assertQuery("SELECT rnd_date(-3_000_000_000L, null::int, 0) FROM long_sequence(1)")
                    .noLeakCheck()
                    .fails(7, "invalid range");
        });
    }

    @Test
    public void testTimestampSequenceNoRandomAccess() throws Exception {
        assertQuery("select timestamp_sequence(0, 1000000000) + 42 ts, ts + 1 from long_sequence(3);")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        ts\tcolumn
                        1970-01-01T00:00:00.000042Z\t1970-01-01T00:00:00.000043Z
                        1970-01-01T00:16:40.000042Z\t1970-01-01T00:16:40.000043Z
                        1970-01-01T00:33:20.000042Z\t1970-01-01T00:33:20.000043Z
                        """);
    }
}
