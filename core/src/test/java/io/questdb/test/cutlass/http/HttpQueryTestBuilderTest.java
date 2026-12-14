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

import io.questdb.DefaultFactoryProvider;
import io.questdb.FactoryProvider;
import io.questdb.cutlass.http.DefaultHttpContextConfiguration;
import io.questdb.cutlass.http.DefaultHttpHeaderParserFactory;
import io.questdb.cutlass.http.HttpHeaderParserFactory;
import io.questdb.std.Os;
import io.questdb.test.AbstractTest;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class HttpQueryTestBuilderTest extends AbstractTest {

    @Test
    public void testTestCodeStartsAfterWorkersSetUpTheirJobs() throws Exception {
        // A worker fills its pool of connection contexts when it sets its jobs up, and each context
        // asks the factory provider for one header parser. The first request of each worker holds
        // the worker until the test thread either waits for the workers or starts the test code.
        // A builder that does not wait starts the test code with the pools unfilled; the workers
        // then fill them while the test code measures native memory, as assertQuery() does.
        final int workerCount = 2;
        final int expectedParserCount = workerCount * new DefaultHttpContextConfiguration().getConnectionPoolInitialCapacity();
        final Thread testThread = Thread.currentThread();
        final long holdDeadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        final AtomicBoolean isTestCodeStarted = new AtomicBoolean();
        final AtomicInteger workerParserCount = new AtomicInteger();
        final FactoryProvider factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull HttpHeaderParserFactory getHttpHeaderParserFactory() {
                return (bufferLen, pool) -> {
                    if (Thread.currentThread() != testThread) {
                        while (
                                !isTestCodeStarted.get()
                                        && testThread.getState() == Thread.State.RUNNABLE
                                        && System.nanoTime() < holdDeadlineNanos
                        ) {
                            Os.pause();
                        }
                        workerParserCount.incrementAndGet();
                    }
                    return DefaultHttpHeaderParserFactory.INSTANCE.newParser(bufferLen, pool);
                };
            }
        };

        new HttpQueryTestBuilder()
                .withTempFolder(root)
                .withWorkerCount(workerCount)
                .withHttpServerConfigBuilder(new HttpServerConfigurationBuilder())
                .withFactoryProvider(factoryProvider)
                .withTelemetry(false)
                .run((_, _) -> {
                    isTestCodeStarted.set(true);
                    Assert.assertEquals(expectedParserCount, workerParserCount.get());
                });
        // The test code makes no HTTP request, so no context beyond the pools' asks for a parser.
        Assert.assertEquals(expectedParserCount, workerParserCount.get());
    }
}
