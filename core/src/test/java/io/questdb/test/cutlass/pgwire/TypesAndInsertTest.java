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

package io.questdb.test.cutlass.pgwire;

import io.questdb.cairo.pool.WriterSource;
import io.questdb.cairo.sql.InsertMethod;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cutlass.pgwire.TypesAndInsert;
import io.questdb.griffin.InsertRowImpl;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.WeakSelfReturningObjectPool;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

public class TypesAndInsertTest {

    @Test
    public void testRefCountKeepsSharedInsertAliveUntilLastHolderCloses() {
        final WeakSelfReturningObjectPool<TypesAndInsert> pool = new WeakSelfReturningObjectPool<>(TypesAndInsert::new, 4);
        final AtomicInteger closeCount = new AtomicInteger();
        final InsertOperation stubInsert = new InsertOperation() {
            @Override
            public void addInsertRow(InsertRowImpl row) {
            }

            @Override
            public void close() {
                closeCount.incrementAndGet();
            }

            @Override
            public InsertMethod createMethod(SqlExecutionContext executionContext) {
                throw new UnsupportedOperationException();
            }

            @Override
            public InsertMethod createMethod(SqlExecutionContext executionContext, WriterSource writerSource) {
                throw new UnsupportedOperationException();
            }

            @Override
            public OperationFuture execute(SqlExecutionContext sqlExecutionContext) {
                throw new UnsupportedOperationException();
            }
        };

        final TypesAndInsert first = pool.pop();
        final IntList pgTypes = new IntList();
        pgTypes.add(23);
        final LongList bindTypes = new LongList();
        bindTypes.add(1L);
        first.of(stubInsert, (short) 1, "INSERT INTO t VALUES ($1)", pgTypes, bindTypes);

        Assert.assertFalse(first.isShared());
        final TypesAndInsert second = first.acquire();
        Assert.assertSame(first, second);
        Assert.assertTrue(first.isShared());

        // Closing the first holder must decrement the ref count without closing or pooling the insert.
        first.close();
        Assert.assertEquals(0, closeCount.get());
        Assert.assertFalse(second.isShared());
        Assert.assertSame(stubInsert, second.getInsert());

        // Closing the last holder must close the insert once and return the object to the pool.
        second.close();
        Assert.assertEquals(1, closeCount.get());

        // Reusing from pool must start with a clean ref count of 1.
        final TypesAndInsert reused = pool.pop();
        Assert.assertSame(first, reused);
        Assert.assertFalse(reused.isShared());
        reused.close();
        Assert.assertEquals(1, closeCount.get());
    }

    @Test
    public void testReturnToPoolCausesStackOverflow() {
        WeakSelfReturningObjectPool<TypesAndInsert> typesAndSelectPool = new WeakSelfReturningObjectPool<>(TypesAndInsert::new, 1);
        TypesAndInsert i1 = typesAndSelectPool.pop();
        TypesAndInsert i2 = typesAndSelectPool.pop();
        TypesAndInsert i3 = typesAndSelectPool.pop();

        i1.close();
        i2.close();
        i3.close();
    }
}
