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

import io.questdb.cutlass.http.HttpKeywords;
import io.questdb.std.str.Utf8String;
import org.junit.Assert;
import org.junit.Test;

public class HttpKeywordsTest {

    @Test
    public void testIsConnectionClose() {
        // RFC 9110 7.6.1: a comma-separated list of case-insensitive tokens, with optional
        // whitespace around each, and empty list elements, which recipients skip
        for (String connection : new String[]{
                "close",
                "Close",
                "CLOSE",
                "cLoSe",
                " close",
                "close ",
                "\tclose\t",
                "keep-alive, close",
                "close, keep-alive",
                "keep-alive,close",
                "Keep-Alive , Close",
                "Upgrade, close",
                "TE, close, Upgrade",
                ",close",
                "close,",
                ", ,\tclose , ,"
        }) {
            Assert.assertTrue(connection, HttpKeywords.isConnectionClose(new Utf8String(connection)));
        }
        Assert.assertFalse(HttpKeywords.isConnectionClose(null));
        for (String connection : new String[]{
                "",
                " ",
                ",",
                ", ,",
                "keep-alive",
                "Upgrade",
                "keep-alive, Upgrade",
                // whole tokens only
                "closed",
                "xclose",
                "enclose",
                "close-x",
                "clos",
                "lose",
                "close;q=1",
                "close keep-alive",
                "c lose",
                "keep-alive, closed",
                "closed, keep-alive",
                // five bytes, one of them off
                "\u00e7los",
                "cxose",
                "clxse",
                "cloxe",
                "closx"
        }) {
            Assert.assertFalse(connection, HttpKeywords.isConnectionClose(new Utf8String(connection)));
        }
    }

    @Test
    public void testIsDelivered() {
        Assert.assertTrue(HttpKeywords.isDelivered(new Utf8String("delivered")));
        Assert.assertTrue(HttpKeywords.isDelivered(new Utf8String("DeLiVeReD")));
        Assert.assertFalse(HttpKeywords.isDelivered(null));
        Assert.assertFalse(HttpKeywords.isDelivered(new Utf8String("deliver")));
        Assert.assertFalse(HttpKeywords.isDelivered(new Utf8String("deliverex")));
    }

    @Test
    public void testIsHeaderContentLength() {
        for (String name : new String[]{
                "Content-Length",
                "content-length",
                "CONTENT-LENGTH",
                "CoNtEnT-LeNgTh"
        }) {
            Assert.assertTrue(name, HttpKeywords.isHeaderContentLength(new Utf8String(name)));
        }
        Assert.assertFalse(HttpKeywords.isHeaderContentLength(null));
        for (String name : new String[]{
                "",
                "Content-Lengt",
                "Content-Lengths",
                "Content_Length",
                "Xontent-Length",
                "Content-Length ",
                " Content-Length",
                "Content-Lengt\u00e8"
        }) {
            Assert.assertFalse(name, HttpKeywords.isHeaderContentLength(new Utf8String(name)));
        }
    }

    @Test
    public void testIsHeaderTransferEncoding() {
        for (String name : new String[]{
                "Transfer-Encoding",
                "transfer-encoding",
                "TRANSFER-ENCODING",
                "TrAnSfEr-EnCoDiNg"
        }) {
            Assert.assertTrue(name, HttpKeywords.isHeaderTransferEncoding(new Utf8String(name)));
        }
        Assert.assertFalse(HttpKeywords.isHeaderTransferEncoding(null));
        for (String name : new String[]{
                "",
                "Transfer-Encodin",
                "Transfer-Encodings",
                "Transfer_Encoding",
                "Xransfer-Encoding",
                "Transfer-Encoding ",
                " Transfer-Encoding",
                "Transfer-Encodin\u00e7"
        }) {
            Assert.assertFalse(name, HttpKeywords.isHeaderTransferEncoding(new Utf8String(name)));
        }
    }

    @Test
    public void testParseTransferEncoding() {
        Assert.assertEquals(HttpKeywords.TRANSFER_ENCODING_NONE, HttpKeywords.parseTransferEncoding(null));

        for (String validChunked : new String[]{
                "chunked",
                "CHUNKED",
                "ChUnKeD",
                " chunked",
                "chunked ",
                "\tchunked\t",
                "  \t CHUNKED \t  ",
                ", chunked",
                "chunked,",
                ", ,\tchunked , ,"
        }) {
            Assert.assertEquals(
                    validChunked,
                    HttpKeywords.TRANSFER_ENCODING_CHUNKED,
                    HttpKeywords.parseTransferEncoding(new Utf8String(validChunked))
            );
        }

        for (String unsupported : new String[]{
                "gzip",
                "deflate",
                "compress",
                "identity",
                "br",
                "zstd",
                "x-custom",
                "gzip, chunked",
                "GZIP , CHUNKED",
                "br, chunked",
                "gzip, deflate, chunked",
                "gzip, deflate",
                "xchunked",
                "chunkedx",
                "chunk",
                "chunked-2",
                "xhunked",
                "cxunked",
                "chxnked",
                "chuxked",
                "chunxed",
                "chunkxd",
                "chunkex"
        }) {
            Assert.assertEquals(
                    unsupported,
                    HttpKeywords.TRANSFER_ENCODING_UNSUPPORTED,
                    HttpKeywords.parseTransferEncoding(new Utf8String(unsupported))
            );
        }

        for (String malformed : new String[]{
                "",
                " ",
                "\t",
                "   \t  ",
                ",",
                ", ,",
                " , \t , ",
                "chunked, chunked",
                "CHUNKED, chunked",
                "chunked, gzip",
                "gzip, chunked, deflate",
                "gzip, chunked, chunked",
                "chunked gzip",
                "gzip, bad token",
                "chunked;q=1",
                "chunked;",
                "gzip;level=1, chunked",
                "chunked\u000b",
                "chunked\u0000",
                "chunked\u007f",
                "\u000bchunked",
                "chunked\u00e9",
                "\u00e3hunked",
                "gzip, \u0001"
        }) {
            Assert.assertEquals(
                    malformed,
                    HttpKeywords.TRANSFER_ENCODING_MALFORMED,
                    HttpKeywords.parseTransferEncoding(new Utf8String(malformed))
            );
        }
    }
}
