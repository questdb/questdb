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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.TableWriter;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Set;

/**
 * Compares the Rust expression engine with LEGACY's functions over the wide types, LONG256, UUID, LONG128,
 * GEOHASH, IPv4 and INTERVAL, and over places and prices. Each case is a projection of the table {@code t}: LEGACY
 * runs it, and the engine runs the expressions the binder made of it over the columns the batch engine scans,
 * whose rows it reads in order, backwards, through an index and as one row for all. Each case also runs over the rows
 * that a condition selects. Every cell must hold the same bits, and a cell that fails on one side must fail on the other
 * with the same message and position, see {@link NativeExpressionComparison}.
 */
public class NativeWideExpressionTest extends AbstractCairoTest {
    /**
     * Precisions at both ends of each storage of a GEOHASH, and some in its middle.
     */
    private static final int[] BITS = {1, 5, 7, 8, 10, 15, 16, 20, 31, 32, 45, 60};
    private static final String[] ODD_ADDRESSES = {"", "null", "1.2.3", "1.2.3.256", "x", "1.2.3.4.5", "1..2.3", "1.2.3.4\u00e9", "\u20ac"};
    private static final double[] ODD_DOUBLES = {
            Double.NaN, 0.0, -0.0, 1, -1, 0.5, 90, -90, 180, -180, 90.000_001, -180.000_001, 1e300, -1e300, Double.MIN_VALUE, 9.3e18, -9.3e18,
            Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY
    };
    private static final String[] ODD_NETWORKS = {
            "", "10/8", "10.1/16", "1.2.3/32", "1.2.3.4/a", "1.2.3.4/33", "x/8", "\u00e9/8", "0.0.0.0/0", "1.2.3.4/"
    };
    private static final long[] ODD_WORDS = {0, 1, -1, Long.MIN_VALUE, Long.MIN_VALUE + 1, Long.MAX_VALUE, 0xFFL, 1L << 32};
    private static final int ROWS = 400;
    private static final String[] TYPES = {
            "flag BOOLEAN", "u UUID", "u2 UUID", "l256 LONG256", "k256 LONG256", "ip IPv4", "ip2 IPv4", "ut VARCHAR", "us STRING", "lt VARCHAR",
            "ls STRING", "it VARCHAR", "is_ STRING", "nt VARCHAR", "ns STRING", "gt VARCHAR", "gs STRING", "bt BYTE", "sh SHORT", "c CHAR", "i INT",
            "l LONG", "m LONG", "f FLOAT", "d DOUBLE", "dt DATE", "tn TIMESTAMP_NS", "lat DOUBLE", "lon DOUBLE", "lat2 DOUBLE", "lon2 DOUBLE",
            "meters DOUBLE", "x DOUBLE", "y DOUBLE", "x2 DOUBLE", "y2 DOUBLE", "r DOUBLE", "bid DOUBLE", "ask DOUBLE", "size DOUBLE", "size2 DOUBLE"
    };

    @Test
    public void testBindVariables() throws Exception {
        assertWide((rnd, t) -> {
            for (int k = 0; k < 24; k++) {
                bindVariableService.clear();
                final boolean isNull = k == 0;
                final long[] words = words(rnd, 4);
                bindVariableService.setUuid(0, words[0], words[1]);
                bindVariableService.setLong256(1, words[0], words[1], words[2], words[3]);
                final int address = isNull ? 0 : address(rnd);
                bindVariableService.setIPv4(2, address);
                final int bits = BITS[rnd.nextInt(BITS.length)];
                bindVariableService.setGeoHash(3, isNull ? GeoHashes.NULL : geohash(rnd, bits), ColumnType.getGeoHashTypeWithBits(bits));
                final String uuid = isNull ? null : uuidText(rnd, words[0], words[1]);
                bindVariableService.setStr(4, uuid);
                bindVariableService.setVarchar(5, uuid == null ? null : new Utf8String(uuid));
                compare(t,
                        "u = $1", "$1 != u", "coalesce(u, $1)", "CASE WHEN flag THEN $1 ELSE u END", "$1::VARCHAR",
                        "l256 = $2", "l256 < $2", "$2 <= l256", "l256 + $2", "coalesce($2, l256)", "$2::DOUBLE", "$2::STRING",
                        "ip = $3", "ip < $3", "$3 <= ip", "$3::VARCHAR", "coalesce(ip, $3)",
                        "u = $5", "u != $6", "$5::UUID", "$6::UUID"
                );
                compare(t, "g" + bits + " = $4", "g60 = $4", "$4 != g" + bits, "$4::VARCHAR", "coalesce(g" + bits + ", $4)");
                final String text = isNull ? null : k <= ODD_ADDRESSES.length ? ODD_ADDRESSES[k - 1] : addressText(rnd, address);
                bindVariableService.clear();
                bindVariableService.setStr(0, text);
                bindVariableService.setVarchar(1, text == null ? null : new Utf8String(text));
                compare(t, "ip = $1");
                compare(t, "$2 != ip");
                compare(t, "ip < $1");
                compare(t, "$2 <= ip");
                final String network = isNull ? null : k <= ODD_NETWORKS.length ? ODD_NETWORKS[k - 1] : networkText(rnd, address);
                bindVariableService.setStr(0, network);
                bindVariableService.setVarchar(1, network == null ? null : new Utf8String(network));
                compare(t, "ip << $1");
                compare(t, "ip <<= $2");
                compare(t, "$2 >> ip");
                compare(t, "$1 >>= ip");
                compare(t, "netmask($1)", "netmask($2)");
            }
            t.assertOperations("EQ_UUID", "EQ_LONG256", "LT_LONG256", "ADD_LONG256", "EQ_IPV4", "LT_IPV4", "EQ_UUID_STR", "EQ_GEOHASH",
                    "IPV4_CONTAINED_BY", "IPV4_CONTAINED_BY_OR_EQUAL", "IPV4_CONTAINS", "IPV4_CONTAINS_OR_EQUAL", "NETMASK");
            Assert.assertTrue(t.toString(), t.failureCount() > 0);
        });
    }

    @Test
    public void testGeohashes() throws Exception {
        assertWide((rnd, t) -> {
            for (int bits : BITS) {
                final String g = "g" + bits;
                final String h = "h" + bits;
                compare(t,
                        g + " = " + h, g + " != " + h, g + " = NULL", "NULL != " + g, "coalesce(" + g + ", " + h + ")",
                        "CASE WHEN l > 0 THEN " + g + " ELSE " + h + " END",
                        g + " = gt", "gs != " + g, "gt = " + g, g + " != gs", g + "::STRING", g + "::VARCHAR",
                        "gt::GEOHASH(" + bits + "b)", "gs::GEOHASH(" + bits + "b)", "c::GEOHASH(" + bits + "b)", "l::GEOHASH(" + bits + "b)",
                        "i::GEOHASH(" + bits + "b)", "sh::GEOHASH(" + bits + "b)", "bt::GEOHASH(" + bits + "b)",
                        "make_geohash(lon, lat, " + bits + ")", "make_geohash(x, y, " + bits + ")", "make_geohash(NULL, lat, " + bits + ")",
                        g + " != 'sp052w92p1xt'", g + " = '" + "9v1s8hm7wpks".substring(0, (bits + 4) / 5) + "'",
                        g + " = NULL::VARCHAR", "NULL::GEOHASH(" + bits + "b) = " + g
                );
                for (int other : BITS) {
                    if (other < bits) {
                        compare(t, g + "::GEOHASH(" + other + "b)", g + " = g" + other, "h" + other + " != " + g);
                    }
                }
            }
            t.assertOperations("EQ_GEOHASH", "EQ_GEOHASH_STR", "MAKE_GEOHASH", "CAST", "COALESCE", "CASE");
        });
    }

    @Test
    public void testIPv4() throws Exception {
        assertWide((rnd, t) -> {
            compare(t,
                    "ip = ip2", "ip != ip2", "ip < ip2", "ip <= ip2", "ip > ip2", "ip >= ip2", "ip = NULL", "coalesce(ip, ip2)", "nullif(ip, ip2)",
                    "CASE WHEN l > 0 THEN ip ELSE ip2 END", "ip::STRING", "ip::VARCHAR", "it::IPv4", "is_::IPv4", "ip::INT", "i::IPv4",
                    "ip = it::IPv4", "is_::IPv4 >= ip", "'10.0.0.1'::IPv4", "ip = '10.0.0.1'", "'10.0.0.1' != ip",
                    "ip < '192.168.1.7'", "'200.1.1.1' >= ip", "ip < NULL::STRING", "ip >= NULL::VARCHAR", "ip = NULL::STRING",
                    "ip << nt", "ip <<= nt", "nt >> ip", "nt >>= ip", "ip << ns", "ip <<= ns", "ns >> ip", "ns >>= ip",
                    "netmask(nt)", "netmask(ns)", "netmask('1.2.3.4/12')", "ip & netmask('255.255.255.255/16')", "netmask('x/40')",
                    "ip << NULL::STRING", "NULL::VARCHAR >>= ip"
            );
            for (String network : new String[]{
                    "10.0.0.0/8", "10/8", "10.1/16", "0.0.0.0/0", "255.255.255.255/1", "192.168.1.7", "192.168.1.7/32", "192.168.1.0/31"
            }) {
                compare(t, "ip << '" + network + "'", "ip <<= '" + network + "'", "'" + network + "' >> ip", "'" + network + "' >>= ip",
                        "ip << '" + network + "'::VARCHAR", "'" + network + "'::VARCHAR >>= ip");
            }
            t.assertOperations("EQ_IPV4", "LT_IPV4", "NULLIF", "COALESCE", "CASE", "CAST", "NETMASK", "IPV4_CONTAINED_BY",
                    "IPV4_CONTAINED_BY_OR_EQUAL", "IPV4_CONTAINS", "IPV4_CONTAINS_OR_EQUAL");
        });
    }

    @Test
    public void testLong256() throws Exception {
        assertWide((rnd, t) -> {
            compare(t,
                    "l256 = k256", "l256 != k256", "l256 < k256", "l256 <= k256", "l256 > k256", "l256 >= k256", "l256 + k256", "l256 + l256 + k256",
                    "l256 = NULL", "NULL != l256", "l256 < NULL", "l256 >= NULL::LONG256", "l256 + NULL::LONG256", "nullif(l256, k256)",
                    "coalesce(l256, k256)", "CASE WHEN l > 0 THEN l256 ELSE k256 END", "to_long256(l, m, i, sh)", "to_long256(l, l, l, l)",
                    "l256::BOOLEAN", "l256::BYTE", "l256::SHORT", "l256::CHAR", "l256::INT", "l256::LONG", "l256::FLOAT", "l256::DOUBLE", "l256::DATE",
                    "l256::TIMESTAMP", "l256::STRING", "l256::VARCHAR",
                    "flag::LONG256", "bt::LONG256", "sh::LONG256", "i::LONG256", "l::LONG256", "f::LONG256", "d::LONG256", "dt::LONG256", "ts::LONG256",
                    "tn::LONG256", "c::LONG256", "lt::LONG256", "ls::LONG256", "'7'::CHAR::LONG256", "'0x1234'::LONG256", "'zz'::LONG256",
                    "l::LONG256 = l256", "l256 = '0x1234'", "l256 != ''", "'0xff' = l256", "l256 = '" + "0x" + "f".repeat(64) + "'",
                    "l256 = 'zz12'", "l256 = NULL::STRING", "l256 = ls::LONG256"
            );
            t.assertOperations("EQ_LONG256", "LT_LONG256", "ADD_LONG256", "TO_LONG256", "EQ_LONG256_STR", "NULLIF", "COALESCE", "CASE", "CAST");
            Assert.assertTrue(t.toString(), t.failureCount() > 0);
        });
    }

    /**
     * An operand of a LONG256 that another type converts to.
     */
    @Test
    public void testLong256Operands() throws Exception {
        assertWide((rnd, t) -> compare(t, "l256 + l", "l256 = i", "l256 < sh", "bt + l256", "l256 = l", "nullif(l256, l)", "l256 = 5", "l256 < 7",
                "l256 + 9"));
    }

    @Test
    public void testPlaces() throws Exception {
        assertWide((rnd, t) -> {
            // LEGACY takes the cosine of Math, which HotSpot may replace with an intrinsic, and the engine that of
            // StrictMath, so two distances may be a few units in the last place apart
            t.withUlps(2);
            compare(t,
                    "within_box(x, y, x2 - 3, y2 - 3, x2 + 3, y2 + 3)", "within_box(x, y, x2, y2, r, r)", "within_box(x, y, -1, -1, 1, 1)",
                    "within_box(x, y, NULL, -1, 1, 1)", "within_box(0, 0, x, y, x2, y2)", "within_box(d, d, d, d, d, d)",
                    "within_radius(x, y, x2, y2, r)", "within_radius(x, y, 0, 0, 2.5)", "within_radius(x, y, 0, 0, -1)",
                    "within_radius(x, y, NULL, 0, 1)", "within_radius(1, 1, x, y, r)", "within_radius(d, d, d, d, d)",
                    "geo_distance_meters(lat, lon, lat2, lon2)", "geo_distance_meters(37.5, -122.3, lat, lon)",
                    "geo_distance_meters(lat, lon, 37.5, -122.3)", "geo_distance_meters(NULL, 1, lat, lon)", "geo_distance_meters(d, d, x, y)",
                    "geo_distance_meters(lat, lon, lat, lon)",
                    "geo_within_radius_latlon(lat, lon, lat2, lon2, meters)", "geo_within_radius_latlon(lat, lon, 37.5, -122.3, 5000000)",
                    "geo_within_radius_latlon(lat, lon, 37.5, -122.3, NULL)", "geo_within_radius_latlon(lat, lon, 37.5, -122.3, -1)",
                    "geo_within_radius_latlon(lat, lon, NULL, -122.3, 7)", "geo_within_radius_latlon(d, d, d, d, d)",
                    "geo_within_radius_latlon(1, 2, lat, lon, meters)", "geo_within_radius_latlon(lat, 200, lat2, lon2, meters)"
            );
            // the arguments a row reads depend on the values before them: a CHAR that is no digit fails where it is read
            compare(t,
                    "geo_distance_meters(d, c, lat, lon)", "geo_distance_meters(NULL, 1, c, lon)", "geo_distance_meters(1, c, lat, lon)",
                    "geo_within_radius_latlon(c, lon, lat2, lon2, d)", "geo_within_radius_latlon(lat, lon, lat2, c, d)",
                    "within_radius(c, y, x2, y2, d)", "within_box(c, y, x2, y2, c, c)", "within_radius(x, y, c, y2, r)"
            );
            t.assertOperations("WITHIN_BOX", "WITHIN_RADIUS", "GEO_DISTANCE_METERS", "GEO_WITHIN_RADIUS_LATLON");
            Assert.assertTrue(t.toString(), t.failureCount() > 0);
        });
    }

    @Test
    public void testPrices() throws Exception {
        assertWide((rnd, t) -> {
            compare(t,
                    "mid(bid, ask)", "mid(d, ask)", "mid(bid, 100)", "mid(NULL, ask)", "spread(bid, ask)", "spread(bid, d)", "spread(1.5, ask)",
                    "spread_bps(bid, ask)", "spread_bps(d, bid)", "spread_bps(bid, 100)", "wmid(size, bid, ask, size2)", "wmid(d, bid, ask, size2)",
                    "wmid(1, bid, ask, 3)", "wmid(size, NULL, ask, size2)", "mid(i, l)", "spread(bt, f)"
            );
            for (int levels : new int[]{1, 2, 3, 4, 5, 6, 9}) {
                final StringBuilder book = new StringBuilder("l2price(");
                // a CHAR that is no digit fails where a level reads it
                final StringBuilder digits = new StringBuilder("l2price(");
                book.append(new String[]{"size * 2", "50", "d", "NULL", "size2 * 4"}[levels % 5]);
                digits.append(levels % 3 == 0 ? "mid(c, 9)" : "abs(bt)");
                for (int level = 0; level < levels; level++) {
                    book.append(", ").append(new String[]{"size", "size2", "20", "d"}[(level + levels) % 4])
                            .append(", ").append(new String[]{"bid", "ask", "101.5", "d"}[(level * 3 + levels) % 4]);
                    digits.append(level == levels / 2 ? ", mid(c, 9), bid" : ", 15, mid(5, c)");
                }
                compare(t, book.append(')').toString(), digits.append(')').toString());
            }
            t.assertOperations("MID_PRICE", "SPREAD", "SPREAD_BPS", "WEIGHTED_MID_PRICE", "L2PRICE");
            Assert.assertTrue(t.toString(), t.failureCount() > 0);
        });
    }

    @Test
    public void testUuidAndLong128() throws Exception {
        assertWide((rnd, t) -> {
            final String id = "1f0b1a9c-0000-4000-8000-00000000abcd";
            compare(t,
                    "u = u2", "u != u2", "u = NULL", "NULL != u", "coalesce(u, u2)", "CASE WHEN l > 0 THEN u ELSE u2 END", "u::STRING", "u::VARCHAR",
                    "ut::UUID", "us::UUID", "u = ut", "us != u", "ut != u", "u = us", "u = '" + id + "'", "'" + id + "' != u", "u = 'abc'",
                    "u != 'abc'", "u = ''", "'" + id + "'::UUID", "u = NULL::STRING", "u != NULL::VARCHAR", "u = '" + id + "'::VARCHAR",
                    "to_uuid(l, m)", "to_uuid(l, NULL)", "to_uuid(i, 7)", "to_uuid(l, m) = u", "to_uuid(l, m)::VARCHAR",
                    "to_long128(l, m)", "to_long128(l, l)", "to_long128(l, m) = to_long128(m, l)", "to_long128(l, m) != to_long128(l, NULL)",
                    "to_long128(NULL, NULL) = to_long128(l, m)", "to_long128(l, m) = NULL",
                    "CASE WHEN l > m THEN to_long128(l, m) ELSE to_long128(m, l) END"
            );
            t.assertOperations("EQ_UUID", "EQ_UUID_STR", "TO_UUID", "TO_LONG128", "EQ_LONG128", "COALESCE", "CASE", "CAST");
        });
    }

    @Test
    public void testWithin() throws Exception {
        assertWide((rnd, t) -> {
            for (int bits : BITS) {
                final String g = "g" + bits;
                final ObjList<String> cases = new ObjList<>();
                for (int other : BITS) {
                    if (other <= bits) {
                        cases.add(g + " within(h" + other + ")");
                        cases.add(g + " within(NULL::GEOHASH(" + other + "b), h" + other + ")");
                        cases.add(g + " within(h" + other + ", " + g + "::GEOHASH(1b))");
                    }
                    // LEGACY asserts that a constant prefix has no more bits than the geohash
                    if (other % 5 == 0 && other <= bits) {
                        cases.add(g + " within(#" + "sp052w92p1xt".substring(0, other / 5) + ")");
                        cases.add(g + " within(#s, #" + "u4pruydqqvj8".substring(0, other / 5) + ")");
                    }
                }
                cases.add(g + " within(##1, ##0)");
                for (int i = 0, n = cases.size(); i < n; i++) {
                    compare(t, cases.getQuick(i));
                }
                for (int other : new int[]{1, 5, 8, 20, 45}) {
                    for (long hash : new long[]{GeoHashes.NULL, geohash(rnd, other), 0}) {
                        bindVariableService.clear();
                        bindVariableService.setGeoHash(0, hash, ColumnType.getGeoHashTypeWithBits(other));
                        compare(t, g + " within($1)");
                        compare(t, "(" + g + " within(##1, $1))");
                    }
                }
            }
            t.assertOperations("WITHIN_GEOHASH");
            Assert.assertTrue(t.toString(), t.failureCount() > 0);
        });
    }

    /**
     * Constant and chosen intervals, which the engine carries though P2 owns what computes them.
     */
    @Test
    public void testIntervals() throws Exception {
        assertWide((rnd, t) -> compare(t,
                "CASE WHEN flag THEN interval('2020-01-01', '2020-01-02') ELSE interval('2021-01-01', '2021-01-02') END",
                "coalesce(CASE WHEN flag THEN interval('2020-01-01', '2020-01-02') END, interval('2021-01-01', '2021-01-02'))",
                "interval('2020-01-01', '2020-01-02')"
        ));
    }

    private static int address(Rnd rnd) {
        return switch (rnd.nextInt(6)) {
            case 0 -> 0;
            case 1 -> new int[]{1, -1, Integer.MIN_VALUE, Integer.MAX_VALUE, 0x0A00_0001, 0xC0A8_0107}[rnd.nextInt(6)];
            case 2 -> 0x0A00_0000 | rnd.nextInt(1 << 18);
            case 3 -> 0xC0A8_0100 | rnd.nextInt(16);
            default -> rnd.nextInt();
        };
    }

    private static String addressText(Rnd rnd, int address) {
        final String text = (address >>> 24) + "." + (address >>> 16 & 0xFF) + '.' + (address >>> 8 & 0xFF) + '.' + (address & 0xFF);
        return switch (rnd.nextInt(12)) {
            case 0 -> null;
            case 1 -> ODD_ADDRESSES[rnd.nextInt(ODD_ADDRESSES.length)];
            case 2 -> '.' + text;
            case 3 -> text + '.';
            default -> text;
        };
    }

    /**
     * A place, on the globe with few exceptions: a coordinate of at most {@code max} degrees.
     */
    private static double degrees(Rnd rnd, double max) {
        return switch (rnd.nextInt(24)) {
            case 0 -> ODD_DOUBLES[rnd.nextInt(ODD_DOUBLES.length)];
            case 1 -> Double.NaN;
            case 2 -> max;
            default -> (rnd.nextDouble() * 2 - 1) * max;
        };
    }

    private static long geohash(Rnd rnd, int bits) {
        return switch (rnd.nextInt(6)) {
            case 0 -> GeoHashes.NULL;
            case 1 -> 0;
            case 2 -> (1L << bits) - 1;
            default -> rnd.nextLong() & (1L << bits) - 1;
        };
    }

    private static String geohashText(Rnd rnd, long hash) {
        final StringSink sink = new StringSink();
        GeoHashes.appendCharsUnsafe(hash, 1 + rnd.nextInt(12), sink);
        return switch (rnd.nextInt(10)) {
            case 0 -> null;
            case 1 -> new String[]{"", "a", "sp052w92p1xtsp05", "sp\u00e9", "spil", "S", "9V1S"}[rnd.nextInt(7)];
            case 2 -> sink.toString().toUpperCase();
            case 3 -> sink + "!";
            default -> sink.toString();
        };
    }

    private static String long256Text(Rnd rnd, long[] words) {
        final StringBuilder sink = new StringBuilder("0x");
        for (int i = rnd.nextInt(4); i >= 0; i--) {
            sink.append(String.format("%016x", words[i]));
        }
        return switch (rnd.nextInt(10)) {
            case 0 -> null;
            case 1 -> new String[]{"", "0x", "0", "12", "0xg", "0x1", "0X12", "0x\u00e9"}[rnd.nextInt(8)];
            case 2 -> sink.substring(0, sink.length() - 1);
            case 3 -> sink.toString().toUpperCase().replace('X', 'x');
            case 4 -> sink + "00".repeat(rnd.nextInt(20));
            case 5 -> "0x" + Integer.toHexString(256 + rnd.nextInt(3840)) + '0';
            default -> sink.toString();
        };
    }

    private static String networkText(Rnd rnd, int address) {
        return switch (rnd.nextInt(10)) {
            case 0 -> null;
            case 1 -> ODD_NETWORKS[rnd.nextInt(ODD_NETWORKS.length)];
            case 2 ->
                    (address >>> 24) + "." + (address >>> 16 & 0xFF) + '.' + (address >>> 8 & 0xFF) + '.' + (address & 0xFF);
            default ->
                    (address >>> 24) + "." + (address >>> 16 & 0xFF) + '.' + (address >>> 8 & 0xFF) + '.' + (address & 0xFF) + '/'
                            + rnd.nextInt(33);
        };
    }

    private static double number(Rnd rnd, double max) {
        return switch (rnd.nextInt(16)) {
            case 0 -> ODD_DOUBLES[rnd.nextInt(ODD_DOUBLES.length)];
            case 1 -> Double.NaN;
            case 2 -> rnd.nextInt((int) max);
            default -> rnd.nextDouble() * max;
        };
    }

    private static String uuidText(Rnd rnd, long lo, long hi) {
        final String hex = String.format("%016x%016x", hi, lo);
        final String text = hex.substring(0, 8) + '-' + hex.substring(8, 12) + '-' + hex.substring(12, 16) + '-' + hex.substring(16, 20) + '-'
                + hex.substring(20);
        final int at = rnd.nextInt(text.length());
        return switch (rnd.nextInt(10)) {
            case 0 -> null;
            case 1 -> text.toUpperCase();
            case 2 -> text.substring(0, at) + 'g' + text.substring(at + 1);
            case 3 -> text.substring(0, at) + '\u00e9' + text.substring(Math.min(at + 2, text.length()));
            case 4 -> new String[]{"", "abc", text + '0', text.replace("-", "")}[rnd.nextInt(4)];
            default -> text;
        };
    }

    /**
     * Words of a wide value, or of NULL.
     */
    private static long[] words(Rnd rnd, int count) {
        final long[] words = new long[count];
        final int shape = rnd.nextInt(5);
        for (int i = 0; i < count; i++) {
            words[i] = switch (shape) {
                case 0 -> Long.MIN_VALUE;
                case 1, 2 -> ODD_WORDS[rnd.nextInt(ODD_WORDS.length)];
                default -> rnd.nextLong();
            };
        }
        return words;
    }

    /**
     * {@code text}, or one near it that is no UTF-8.
     */
    private static Utf8String varchar(Rnd rnd, String text) {
        if (text == null) {
            return null;
        }
        final byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > 0 && rnd.nextInt(12) == 0) {
            bytes[rnd.nextInt(bytes.length)] = (byte) (0x80 + rnd.nextInt(0x80));
            return new Utf8String(bytes, false);
        }
        return new Utf8String(text);
    }

    private static void appendRow(TableWriter.Row row, Rnd rnd) {
        int at = 1;
        row.putBool(at++, rnd.nextInt(3) == 0);
        final long[] a = words(rnd, 4);
        final long[] b = words(rnd, 4);
        if (rnd.nextInt(3) == 0) {
            System.arraycopy(a, 0, b, 0, 4);
            if (rnd.nextBoolean()) {
                b[rnd.nextInt(4)] = rnd.nextLong();
            }
        }
        row.putLong128(at++, a[0], a[1]);
        row.putLong128(at++, b[0], b[1]);
        row.putLong256(at++, a[0], a[1], a[2], a[3]);
        row.putLong256(at++, b[0], b[1], b[2], b[3]);
        final int address = address(rnd);
        row.putIPv4(at++, address);
        row.putIPv4(at++, rnd.nextInt(3) == 0 ? address : address(rnd));
        for (String text : new String[]{
                uuidText(rnd, a[0], a[1]), long256Text(rnd, a), addressText(rnd, address), networkText(rnd, address), null
        }) {
            // the text of a geohash comes last, with the geohashes
            if (at == 16) {
                break;
            }
            row.putVarchar(at++, varchar(rnd, text));
            row.putStr(at++, text);
        }
        final long hash = rnd.nextLong() >>> 4;
        final String text = geohashText(rnd, hash);
        row.putVarchar(at++, varchar(rnd, text));
        row.putStr(at++, text);
        row.putByte(at++, (byte) rnd.nextInt());
        row.putShort(at++, (short) rnd.nextInt());
        row.putChar(at++, new char[]{'0', '7', '9', 's', 'S', 'a', 0, '\u20ac'}[rnd.nextInt(8)]);
        row.putInt(at++, rnd.nextInt(4) == 0 ? new int[]{0, Integer.MIN_VALUE, -1, Integer.MAX_VALUE}[rnd.nextInt(4)] : rnd.nextInt());
        final long number = rnd.nextInt(3) == 0 ? ODD_WORDS[rnd.nextInt(ODD_WORDS.length)] : rnd.nextLong();
        row.putLong(at++, number);
        row.putLong(at++, rnd.nextInt(4) == 0 ? number : rnd.nextInt(3) == 0 ? ODD_WORDS[rnd.nextInt(ODD_WORDS.length)] : rnd.nextLong());
        final double odd = rnd.nextBoolean() ? ODD_DOUBLES[rnd.nextInt(ODD_DOUBLES.length)] : (rnd.nextDouble() - 0.5) * 100;
        row.putFloat(at++, (float) odd);
        row.putDouble(at++, odd);
        row.putDate(at++, number / 1000);
        row.putTimestamp(at++, number);
        for (int i = 0; i < 2; i++) {
            row.putDouble(at++, degrees(rnd, 90));
            row.putDouble(at++, degrees(rnd, 180));
        }
        row.putDouble(at++, number(rnd, 20_000_000));
        for (int i = 0; i < 4; i++) {
            row.putDouble(at++, number(rnd, 6) - 3);
        }
        row.putDouble(at++, number(rnd, 6));
        for (int i = 0; i < 4; i++) {
            row.putDouble(at++, number(rnd, 100));
        }
        Assert.assertEquals(TYPES.length + 1, at);
        for (int side = 0; side < 2; side++) {
            for (int bits : BITS) {
                row.putGeoHash(at++, rnd.nextInt(8) == 0 ? GeoHashes.NULL : rnd.nextInt(4) > 0 ? hash >>> (60 - bits) : geohash(rnd, bits));
            }
        }
        row.append();
    }

    private static String columnNames() {
        final StringBuilder names = new StringBuilder("ts");
        for (String column : TYPES) {
            names.append(", ").append(column, 0, column.indexOf(' '));
        }
        for (String side : new String[]{"g", "h"}) {
            for (int bits : BITS) {
                names.append(", ").append(side).append(bits);
            }
        }
        return names.toString();
    }

    private void assertWide(WideTest test) throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            createTable(rnd);
            final NativeExpressionComparison t = new NativeExpressionComparison(sqlExecutionContext, columnNames(), "t");
            test.run(rnd, t);
            // the engine reads the vectors a partition decodes into as it reads mapped columns
            if (rnd.nextBoolean()) {
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
                test.run(rnd, t);
            }
            LOG.info().$("wide types [compared=").$safe(t.toString()).I$();
            Assert.assertEquals("expressions the test must compile", Set.of(), t.uncompiled());
        });
    }

    /**
     * Compares the expressions, over all rows and over the rows that {@code flag} selects.
     */
    private static void compare(NativeExpressionComparison t, String... expressions) throws Exception {
        t.compare(expressions);
        final String[] selected = new String[expressions.length];
        for (int i = 0; i < expressions.length; i++) {
            // the choice of a BOOLEAN too: its rows with no value read false
            selected[i] = "CASE WHEN flag THEN " + expressions[i] + " END";
        }
        t.compare(selected);
    }

    /**
     * A partition whose geohashes {@code h} hold no value in the first half of the rows, and a few rows in the next
     * partition, so that the first can be converted to Parquet.
     */
    private void createTable(Rnd rnd) throws Exception {
        final StringBuilder ddl = new StringBuilder("CREATE TABLE t (ts TIMESTAMP");
        for (String column : TYPES) {
            ddl.append(", ").append(column);
        }
        for (String side : new String[]{"g", "h"}) {
            for (int bits : BITS) {
                ddl.append(", ").append(side).append(bits).append(" GEOHASH(").append(bits).append("b)");
            }
        }
        execute(ddl.append(") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL"));
        try (TableWriter writer = getWriter("t")) {
            for (int i = 0; i < ROWS; i++) {
                appendRow(writer.newRow(i < ROWS - 7 ? i : 86_400_000_000L + i), rnd);
            }
            writer.commit();
        }
    }

    @FunctionalInterface
    private interface WideTest {
        void run(Rnd rnd, NativeExpressionComparison t) throws Exception;
    }
}
