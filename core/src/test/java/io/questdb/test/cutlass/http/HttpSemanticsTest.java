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

package io.questdb.test.cutlass.http;

import io.questdb.cutlass.http.HttpSemantics;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import org.junit.Assert;
import org.junit.Test;

public class HttpSemanticsTest {

    @Test
    public void testCountQuotedStringEscapes() {
        Assert.assertEquals(0, HttpSemantics.countQuotedStringEscapes(""));
        Assert.assertEquals(0, HttpSemantics.countQuotedStringEscapes("report_2026.csv"));
        Assert.assertEquals(0, HttpSemantics.countQuotedStringEscapes("\u0080\u009Fété報告\uD83D\uDE00"));
        Assert.assertEquals(1, HttpSemantics.countQuotedStringEscapes("\""));
        Assert.assertEquals(1, HttpSemantics.countQuotedStringEscapes("\\"));
        Assert.assertEquals(4, HttpSemantics.countQuotedStringEscapes("a\"b\\c\"d\\"));
        Assert.assertEquals(2, HttpSemantics.countQuotedStringEscapes("é\"\uD83D\uDE00\\"));

        for (int c = 0; c < 0x80; c = c == 0x1F ? 0x7F : c + 1) {
            final char ctl = (char) c;
            Assert.assertEquals(-1, HttpSemantics.countQuotedStringEscapes(String.valueOf(ctl)));
            Assert.assertEquals(-1, HttpSemantics.countQuotedStringEscapes(ctl + "\"\\"));
            Assert.assertEquals(-1, HttpSemantics.countQuotedStringEscapes("\"\\" + ctl + "a"));
            Assert.assertEquals(-1, HttpSemantics.countQuotedStringEscapes("a" + ctl));
        }
    }

    @Test
    public void testHasControlCharUtf8() {
        Assert.assertFalse(HttpSemantics.hasControlChar(new Utf8String("")));
        Assert.assertFalse(HttpSemantics.hasControlChar(new Utf8String(" ~report_2026.csv")));
        Assert.assertFalse(HttpSemantics.hasControlChar(new Utf8String("\u0080\u009Fété報告\uD83D\uDE00")));

        for (int c = 0; c < 0x80; c++) {
            final boolean expected = c < 0x20 || c == 0x7F;
            final String s = "a" + (char) c + "b";
            Assert.assertEquals("code point " + c, expected, HttpSemantics.hasControlChar(new Utf8String(s)));
        }
    }

    @Test
    public void testIsControlChar() {
        for (int c = 0; c < 0x80; c++) {
            final boolean expected = c < 0x20 || c == 0x7F;
            Assert.assertEquals("code point " + c, expected, HttpSemantics.isControlChar((char) c));
        }
        Assert.assertFalse(HttpSemantics.isControlChar('\u0080'));
        Assert.assertFalse(HttpSemantics.isControlChar('\u009F'));
        Assert.assertFalse(HttpSemantics.isControlChar('é'));
        Assert.assertFalse(HttpSemantics.isControlChar('\uFFFF'));
    }

    @Test
    public void testPutQuotedStringContentCharSequence() {
        final Utf8StringSink sink = new Utf8StringSink();

        HttpSemantics.putQuotedStringContent(sink, "");
        Assert.assertEquals("", sink.toString());
        Assert.assertTrue(sink.isAscii());

        sink.clear();
        HttpSemantics.putQuotedStringContent(sink, "a\"b\\c\\");
        Assert.assertEquals("a\\\"b\\\\c\\\\", sink.toString());
        Assert.assertTrue(sink.isAscii());

        sink.clear();
        HttpSemantics.putQuotedStringContent(sink, "é\"\uD83D\uDE00\\");
        Assert.assertEquals("é\\\"\uD83D\uDE00\\\\", sink.toString());
        Assert.assertFalse(sink.isAscii());

        Assert.assertThrows(AssertionError.class, () -> HttpSemantics.putQuotedStringContent(sink, "a\r\nb"));
    }

    @Test
    public void testPutQuotedStringContentUtf8Sequence() {
        final Utf8StringSink sink = new Utf8StringSink();

        HttpSemantics.putQuotedStringContent(sink, new Utf8String(""));
        Assert.assertEquals("", sink.toString());
        Assert.assertTrue(sink.isAscii());

        sink.clear();
        HttpSemantics.putQuotedStringContent(sink, new Utf8String("a\"b\\c\\"));
        Assert.assertEquals("a\\\"b\\\\c\\\\", sink.toString());
        Assert.assertTrue(sink.isAscii());

        sink.clear();
        HttpSemantics.putQuotedStringContent(sink, new Utf8String("é\"\uD83D\uDE00\\"));
        Assert.assertEquals("é\\\"\uD83D\uDE00\\\\", sink.toString());
        Assert.assertFalse(sink.isAscii());

        Assert.assertThrows(AssertionError.class, () -> HttpSemantics.putQuotedStringContent(sink, new Utf8String("a\nb")));
    }
}
