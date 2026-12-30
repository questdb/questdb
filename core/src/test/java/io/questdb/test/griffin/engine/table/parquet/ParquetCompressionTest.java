/*******************************************************************************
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

package io.questdb.test.griffin.engine.table.parquet;

import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class ParquetCompressionTest {
    @Test
    public void testAutoCodecMappingAndLevelValidation() throws SqlException {
        Assert.assertEquals(ParquetCompression.COMPRESSION_AUTO, ParquetCompression.getCompressionCodec("auto"));
        Assert.assertEquals(ParquetCompression.COMPRESSION_AUTO, ParquetCompression.getCompressionCodec("AUTO"));
        Assert.assertEquals(ParquetCompression.COMPRESSION_AUTO, ParquetCompression.getCompressionCodec("Auto"));
        Assert.assertEquals("auto", ParquetCompression.getCompressionName(ParquetCompression.COMPRESSION_AUTO).toString());

        Assert.assertEquals(
                ParquetCompression.WRITER_COMPRESSION_AUTO,
                ParquetCompression.packCompressionCodecLevel(ParquetCompression.COMPRESSION_AUTO, 0)
        );
        Assert.assertEquals(
                (3L << 32) | ParquetCompression.WRITER_COMPRESSION_AUTO,
                ParquetCompression.packCompressionCodecLevel(ParquetCompression.COMPRESSION_AUTO, 3)
        );

        ParquetCompression.validateCompressionLevel(ParquetCompression.COMPRESSION_AUTO, 1, 10);
        ParquetCompression.validateCompressionLevel(ParquetCompression.COMPRESSION_AUTO, 3, 10);
        ParquetCompression.validateCompressionLevel(ParquetCompression.COMPRESSION_AUTO, 22, 10);

        for (int badLevel : new int[]{-1, 0, 23, 100}) {
            try {
                ParquetCompression.validateCompressionLevel(ParquetCompression.COMPRESSION_AUTO, badLevel, 42);
                Assert.fail("expected SqlException for AUTO level " + badLevel);
            } catch (SqlException e) {
                Assert.assertEquals(42, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "AUTO compression level must be between 1 and 22");
            }
        }
    }

    @Test
    public void testUnknownCompression() {
        int unknownCodec = 999;
        Assert.assertEquals("unknown(" + unknownCodec + ")", ParquetCompression.getCompressionName(unknownCodec));
    }
}
