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

package io.questdb.test.cutlass.qwp;

import io.questdb.cutlass.qwp.protocol.QwpColumnDef;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpParseException;
import org.junit.Assert;
import org.junit.Test;

public class QwpColumnDefTest {

    @Test
    public void testValidateAcceptsAllValidTypes() throws QwpParseException {
        byte[] validTypes = {
                QwpConstants.TYPE_BOOLEAN,
                QwpConstants.TYPE_BYTE,
                QwpConstants.TYPE_SHORT,
                QwpConstants.TYPE_INT,
                QwpConstants.TYPE_LONG,
                QwpConstants.TYPE_FLOAT,
                QwpConstants.TYPE_DOUBLE,
                QwpConstants.TYPE_SYMBOL,
                QwpConstants.TYPE_TIMESTAMP,
                QwpConstants.TYPE_DATE,
                QwpConstants.TYPE_UUID,
                QwpConstants.TYPE_LONG256,
                QwpConstants.TYPE_GEOHASH,
                QwpConstants.TYPE_VARCHAR,
                QwpConstants.TYPE_BINARY,
                QwpConstants.TYPE_TIMESTAMP_NANOS,
                QwpConstants.TYPE_DOUBLE_ARRAY,
                QwpConstants.TYPE_LONG_ARRAY,
                QwpConstants.TYPE_DECIMAL64,
                QwpConstants.TYPE_DECIMAL128,
                QwpConstants.TYPE_DECIMAL256,
                QwpConstants.TYPE_CHAR,
                QwpConstants.TYPE_IPV4,
        };
        for (byte type : validTypes) {
            QwpColumnDef col = new QwpColumnDef("col", type);
            col.validate(); // must not throw
        }
    }

    @Test
    public void testValidateCharType() throws QwpParseException {
        // TYPE_CHAR (0x16) must pass validation
        QwpColumnDef col = new QwpColumnDef("ch", QwpConstants.TYPE_CHAR);
        col.validate();
        Assert.assertEquals("CHAR", col.getTypeName());
        Assert.assertEquals(QwpConstants.TYPE_CHAR, col.getTypeCode());
    }

    @Test
    public void testValidateRejectsEgressOnlyTypes() {
        // Query results carry INTERVAL and NULL columns, but no table can
        // store either, so ingress refuses them. Ingress sends string values
        // as VARCHAR, so it refuses the STRING type code too. A table can store
        // LONG128, but only query results carry it.
        assertRejected(QwpConstants.TYPE_INTERVAL, "invalid column type code: 0x19");
        assertRejected(QwpConstants.TYPE_NULL, "invalid column type code: 0x1a");
        assertRejected(QwpConstants.TYPE_STRING, "invalid column type code: 0x1b");
        assertRejected(QwpConstants.TYPE_LONG128, "invalid column type code: 0x1c");
    }

    @Test(expected = QwpParseException.class)
    public void testValidateRejectsHighBit() throws QwpParseException {
        // The high bit is not a valid part of the type code
        byte badType = (byte) (QwpConstants.TYPE_CHAR | 0x80);
        QwpColumnDef col = new QwpColumnDef("ch", badType);
        col.validate();
    }

    @Test(expected = QwpParseException.class)
    public void testValidateRejectsInvalidType() throws QwpParseException {
        // 0x1D sits just past TYPE_LONG128 (0x1C) and is not currently assigned
        // to any QWP wire type. If a new type lands at 0x1D, pick another
        // unassigned byte to keep this rejection coverage meaningful.
        QwpColumnDef col = new QwpColumnDef("bad", (byte) 0x1D);
        col.validate();
    }

    @Test(expected = QwpParseException.class)
    public void testValidateRejectsZeroType() throws QwpParseException {
        QwpColumnDef col = new QwpColumnDef("bad", (byte) 0x00);
        col.validate();
    }

    private static void assertRejected(byte typeCode, String message) {
        try {
            new QwpColumnDef("col", typeCode).validate();
            Assert.fail("ingress must reject type code " + typeCode);
        } catch (QwpParseException e) {
            Assert.assertEquals(QwpParseException.ErrorCode.INVALID_COLUMN_TYPE, e.getErrorCode());
            Assert.assertEquals(message, e.getFlyweightMessage().toString());
        }
    }
}
