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

package io.questdb.std;

import one.profiler.Recording;
import one.profiler.Span;
import org.jetbrains.annotations.Nullable;

/**
 * An async-profiler interval belongs to one OS thread. Callers carry only the
 * immutable tag across a work switch. The start tick stays on the carrier.
 */
public final class ProfilerSpans {
    private static final CarrierLocal<ProfilerSpans> CURRENT = new CarrierLocal<>(ProfilerSpans::new);
    private boolean hasUserEvent;
    private long majorFaults;
    private long minorFaults;
    private int session;
    private long start;
    private long systemMicros;
    private String tag;
    private long userMicros;

    private ProfilerSpans() {
    }

    public static boolean isEnabled() {
        return Recording.state() == Recording.RUNNING || ProfilerEvents.getTestListener() != null;
    }

    /** Return the previous tag so a finally block can resume it, including after a steal. */
    public static @Nullable String switchTo(@Nullable String next) {
        final ProfilerEvents.EventListener listener = ProfilerEvents.getTestListener();
        final int session = Recording.session();
        if (listener == null) {
            if (session == Recording.UNAVAILABLE) {
                return null;
            }
            if (session == Recording.STOPPED) {
                next = null;
            }
        }
        final ProfilerSpans current = next == null ? CURRENT.getIfPresent() : CURRENT.get();
        if (current == null) {
            return null;
        }
        // The entire stop/start cycle may have happened inside one task.
        if (current.session != session) {
            current.session = session;
            current.hasUserEvent = false;
            current.start = 0;
            current.tag = null;
        }
        final String previous = current.tag;
        if (previous != next) {
            if (previous != null) {
                if (listener != null) {
                    listener.onEvent("profiler.Span", previous);
                }
                if (current.start != 0 && session == Recording.session()) {
                    current.emitPageFaults();
                    if (current.hasUserEvent || previous.endsWith(":apply")) {
                        Span.end(current.start, previous);
                    } else {
                        Span.endIfProfiled(current.start, previous);
                    }
                }
            }
            current.hasUserEvent = false;
            current.tag = next;
            current.start = next == null ? 0 : Span.start();
            if (current.start != 0) {
                current.beginPageFaults();
            }
        }
        return previous;
    }

    // async-profiler excludes UserEvent from the sample counter used by endIfProfiled.
    static void onUserEvent() {
        final ProfilerSpans current = CURRENT.getIfPresent();
        if (current != null && current.tag != null) {
            current.hasUserEvent = true;
        }
    }

    // Sample the OS thread at both ends of each interval. Subtracting at
    // cursor close would include stolen work and could cross carriers.
    private void beginPageFaults() {
        final Os.ThreadUsage usage = tag.startsWith("q:") ? Os.getThreadUsage() : null;
        minorFaults = usage != null ? usage.minorFaults() : -1;
        if (usage != null) {
            majorFaults = usage.majorFaults();
            userMicros = usage.userMicros();
            systemMicros = usage.systemMicros();
        }
    }

    private void emitPageFaults() {
        if (minorFaults >= 0) {
            final Os.ThreadUsage usage = Os.getThreadUsage();
            if (usage != null) {
                final long minor = usage.minorFaults() - minorFaults;
                final long major = usage.majorFaults() - majorFaults;
                if (minor != 0 || major != 0) {
                    ProfilerEvents.emitPageFaults(tag, minor, major, usage.userMicros() - userMicros, usage.systemMicros() - systemMicros);
                }
            }
        }
    }
}
