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

package io.questdb.log;

import io.questdb.mp.RingQueue;
import io.questdb.mp.Sequence;
import io.questdb.std.datetime.Clock;
import io.questdb.std.str.Utf8String;

abstract class AbstractLogRecord implements Log {
    protected final RingQueue<LogRecordUtf8Sink> advisoryRing;
    protected final Sequence advisorySeq;
    protected final RingQueue<LogRecordUtf8Sink> criticalRing;
    protected final Sequence criticalSeq;
    protected final RingQueue<LogRecordUtf8Sink> debugRing;
    protected final Sequence debugSeq;
    protected final RingQueue<LogRecordUtf8Sink> errorRing;
    protected final Sequence errorSeq;
    protected final RingQueue<LogRecordUtf8Sink> infoRing;
    protected final Sequence infoSeq;
    private final Clock clock;
    private final Utf8String name;

    AbstractLogRecord(
            Clock clock,
            CharSequence name,
            RingQueue<LogRecordUtf8Sink> debugRing,
            Sequence debugSeq,
            RingQueue<LogRecordUtf8Sink> infoRing,
            Sequence infoSeq,
            RingQueue<LogRecordUtf8Sink> errorRing,
            Sequence errorSeq,
            RingQueue<LogRecordUtf8Sink> criticalRing,
            Sequence criticalSeq,
            RingQueue<LogRecordUtf8Sink> advisoryRing,
            Sequence advisorySeq
    ) {
        this.clock = clock;
        this.name = name != null ? new Utf8String(name) : null;
        this.debugRing = debugRing;
        this.debugSeq = debugSeq;
        this.infoRing = infoRing;
        this.infoSeq = infoSeq;
        this.errorRing = errorRing;
        this.errorSeq = errorSeq;
        this.criticalRing = criticalRing;
        this.criticalSeq = criticalSeq;
        this.advisoryRing = advisoryRing;
        this.advisorySeq = advisorySeq;
    }

    public LogRecord advisory() {
        // Same as advisoryW()
        return addTimestamp(xAdvisoryW(), LogLevel.ADVISORY_HEADER, LogLevel.ADVISORY_HEADER_SOURCE, LogLevel.ADVISORY_HEADER_UTF8);
    }

    public LogRecord advisoryW() {
        return addTimestamp(xAdvisoryW(), LogLevel.ADVISORY_HEADER, LogLevel.ADVISORY_HEADER_SOURCE, LogLevel.ADVISORY_HEADER_UTF8);
    }

    public LogRecord critical() {
        // same as criticalW()
        return addTimestamp(xCriticalW(), LogLevel.CRITICAL_HEADER, LogLevel.CRITICAL_HEADER_SOURCE, LogLevel.CRITICAL_HEADER_UTF8);
    }

    public LogRecord debug() {
        return addTimestamp(xdebug(), LogLevel.DEBUG_HEADER, LogLevel.DEBUG_HEADER_SOURCE, LogLevel.DEBUG_HEADER_UTF8);
    }

    public LogRecord debugW() {
        return addTimestamp(xDebugW(), LogLevel.DEBUG_HEADER, LogLevel.DEBUG_HEADER_SOURCE, LogLevel.DEBUG_HEADER_UTF8);
    }

    public LogRecord error() {
        return addTimestamp(xerror(), LogLevel.ERROR_HEADER, LogLevel.ERROR_HEADER_SOURCE, LogLevel.ERROR_HEADER_UTF8);
    }

    public LogRecord errorW() {
        return addTimestamp(xErrorW(), LogLevel.ERROR_HEADER, LogLevel.ERROR_HEADER_SOURCE, LogLevel.ERROR_HEADER_UTF8);
    }

    public Sequence getCriticalSequence() {
        return criticalSeq;
    }

    public LogRecord info() {
        return addTimestamp(xinfo(), LogLevel.INFO_HEADER, LogLevel.INFO_HEADER_SOURCE, LogLevel.INFO_HEADER_UTF8);
    }

    public LogRecord infoW() {
        return addTimestamp(xInfoW(), LogLevel.INFO_HEADER, LogLevel.INFO_HEADER_SOURCE, LogLevel.INFO_HEADER_UTF8);
    }

    @Override
    public LogRecord xDebugW() {
        return nextWaiting(debugSeq, debugRing, LogLevel.DEBUG);
    }

    public LogRecord xErrorW() {
        return nextWaiting(errorSeq, errorRing, LogLevel.ERROR);
    }

    /**
     * Guaranteed log delivery at INFO level. The calling thread will wait for async logger
     * to become available instead of discarding log message.
     *
     * @return log record API
     */
    public LogRecord xInfoW() {
        return nextWaiting(infoSeq, infoRing, LogLevel.INFO);
    }

    /**
     * Starts a chain on the carrier's shared {@link AsyncLogRecord}. A chain pays
     * exactly one CarrierLocal lookup (one FFI downcall via CarrierIdentity.current());
     * subsequent $(...) and $() calls are direct field reads on the returned record.
     * The chain claims its ring slot only in $(): a waiting chain blocks there until
     * a slot frees up, a non-waiting chain drops its message when the ring is full.
     */
    protected LogRecord begin(Sequence seq, RingQueue<LogRecordUtf8Sink> ring, int level, boolean isWaiting) {
        if (seq == null) {
            return NullLogRecord.INSTANCE;
        }
        return AsyncLogRecord.forCarrier(ring).begin(clock, seq, ring, level, isWaiting);
    }

    protected LogRecord nextWaiting(Sequence seq, RingQueue<LogRecordUtf8Sink> ring, int level) {
        return begin(seq, ring, level, true);
    }

    protected LogRecord xAdvisoryW() {
        return nextWaiting(advisorySeq, advisoryRing, LogLevel.ADVISORY);
    }

    protected LogRecord xCriticalW() {
        return nextWaiting(criticalSeq, criticalRing, LogLevel.CRITICAL);
    }

    private LogRecord addTimestamp(LogRecord rec, String level, String cachedSource, Utf8String cachedUtf8) {
        if (level == cachedSource) {
            return rec.ts().$(cachedUtf8).$(name);
        }
        return rec.ts().$safe(level).$(name);
    }
}
