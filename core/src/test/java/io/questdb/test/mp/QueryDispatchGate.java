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

package io.questdb.test.mp;

import io.questdb.ServerMain;
import io.questdb.mp.WorkerPoolConfigurationWrapper;
import io.questdb.mp.continuation.FiberDispatchController;
import io.questdb.mp.continuation.FiberDispatchRequest;
import io.questdb.mp.continuation.FiberDispatchRoute;
import io.questdb.mp.continuation.FiberDispatchSession;
import io.questdb.mp.continuation.FiberDispatchTicket;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

public final class QueryDispatchGate implements FiberDispatchSession {
    private static final FiberDispatchTicket TICKET = new FiberDispatchTicket() {
        @Override
        public void onMount(FiberDispatchRequest request) {
        }

        @Override
        public void onUnmount(FiberDispatchRequest request, boolean wasMounted) {
        }
    };
    private final List<Runnable> grants = new ArrayList<>();
    private final Predicate<FiberDispatchRequest> hold;
    private final AtomicInteger unmountedWithoutMount = new AtomicInteger();
    private boolean open;
    private volatile boolean quiesced;

    private QueryDispatchGate(Predicate<FiberDispatchRequest> hold) {
        this.hold = hold;
    }

    public static QueryDispatchGate install(ServerMain server, Predicate<FiberDispatchRequest> hold) {
        final QueryDispatchGate gate = new QueryDispatchGate(hold);
        final WorkerPoolConfigurationWrapper queryPool = (WorkerPoolConfigurationWrapper) server.getConfiguration().getSharedWorkerPoolQueryConfiguration();
        final WorkerPoolConfigurationWrapper config = new WorkerPoolConfigurationWrapper() {
            @Override
            public FiberDispatchController getFiberDispatchController() {
                return runtime -> gate;
            }
        };
        config.setDelegate(queryPool.getDelegate());
        queryPool.setDelegate(config);
        return gate;
    }

    @Override
    public void beginQuiesce() {
        release();
        quiesced = true;
    }

    @Override
    public void completeDispatch(FiberDispatchRequest request, FiberDispatchTicket ticket, long completedEpoch, boolean wasMounted, boolean isRedispatch) {
        if (!wasMounted) {
            unmountedWithoutMount.incrementAndGet();
        }
        FiberDispatchSession.super.completeDispatch(request, ticket, completedEpoch, wasMounted, isRedispatch);
    }

    public int getUnmountedWithoutMountCount() {
        return unmountedWithoutMount.get();
    }

    public synchronized int getHeldCount() {
        return grants.size();
    }

    @Override
    public boolean isQuiesced() {
        return quiesced;
    }

    @Override
    public void progressQuiesce() {
    }

    public void release() {
        final List<Runnable> pending;
        synchronized (this) {
            open = true;
            pending = List.copyOf(grants);
            grants.clear();
        }
        pending.forEach(Runnable::run);
    }

    @Override
    public void requestDispatch(FiberDispatchRequest request) {
        final long epoch = request.getDispatchEpoch();
        synchronized (this) {
            if (!open && request.getRoute() != FiberDispatchRoute.SHUTDOWN_CLEANUP && hold.test(request)) {
                grants.add(() -> request.grant(epoch, TICKET));
                return;
            }
        }
        request.grant(epoch, TICKET);
    }

    @Override
    public FiberDispatchTicket tryDispatchDirect(FiberDispatchRequest request) {
        return null;
    }
}
