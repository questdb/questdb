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

package io.questdb.griffin.batch.kernel;

import io.questdb.std.IntObjHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.bytes.DirectByteSink;
import io.questdb.std.datetime.AbstractTimeZoneRules;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.TimeZoneRuleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.datetime.millitime.Dates;

import java.util.IdentityHashMap;
import java.util.function.IntFunction;

/**
 * Hands what the JVM knows about time zones and languages to the Rust expression engine, which has no such data of its
 * own: the rules of every zone once per process, and the names of a {@link DateLocale} the first time a program needs
 * it. Rust keeps both for the life of the process, as the JVM does.
 */
public final class NativeDateLocales {
    private static final IdentityHashMap<DateLocale, Integer> LOCALES = new IdentityHashMap<>();
    private static volatile boolean isRegistered;

    private NativeDateLocales() {
    }

    /**
     * The number the programs of the Rust engine name {@code locale} by.
     */
    public static int idOf(DateLocale locale) {
        register();
        synchronized (LOCALES) {
            return register(locale);
        }
    }

    /**
     * Registers the zones, and as the first locale the English one, which the conversions of text to time read without
     * naming it. Every program needs both, as it may read a text column as a time without any call.
     */
    public static void register() {
        if (isRegistered) {
            return;
        }
        synchronized (LOCALES) {
            if (!isRegistered) {
                try (DirectByteSink sink = new DirectByteSink(64 * 1024, MemoryTag.NATIVE_DEFAULT)) {
                    sink.putInt(DateFormatUtils.adjustYear(0));
                    putUpperCase(sink);
                    putTimeZones(sink);
                    NativeExpressions.registerTimeZones(sink.ptr(), sink.size());
                }
                register(DateLocaleFactory.EN_LOCALE);
                isRegistered = true;
            }
        }
    }

    /**
     * Writes the length of {@code text} and its characters.
     */
    static void putText(DirectByteSink sink, CharSequence text) {
        putText(sink, text, 0);
    }

    private static void putNames(DirectByteSink sink, int count, IntFunction<CharSequence> name) {
        sink.putInt(count);
        for (int i = 0; i < count; i++) {
            putText(sink, name.apply(i));
        }
    }


    private static void putText(DirectByteSink sink, CharSequence text, int from) {
        sink.putInt(text.length() - from);
        for (int i = from, n = text.length(); i < n; i++) {
            sink.putShort((short) text.charAt(i));
        }
    }

    private static void putTimeZones(DirectByteSink sink) {
        final TimeZoneRuleFactory factory = TimeZoneRuleFactory.INSTANCE;
        final int count = factory.getTimeZoneCount();
        sink.putInt(count);
        for (int i = 0; i < count; i++) {
            final TimeZoneRules rules = factory.getTimeZoneRulesQuick(i, TimeZoneRuleFactory.RESOLUTION_MILLIS);
            if (rules instanceof AbstractTimeZoneRules zone) {
                zone.toSink(sink);
            } else {
                AbstractTimeZoneRules.fixedToSink(rules.getStandardOffset() / Dates.SECOND_MILLIS, sink);
            }
        }
    }

    /**
     * Writes the names {@link DateLocale} searches: the letter that selects them, and in order the index and the text of each.
     */
    private static void putTokens(DirectByteSink sink, IntObjHashMap<ObjList<CharSequence>> tokens) {
        final int[] letters = tokens.getKeys();
        int count = 0;
        for (int i = 0; i < letters.length; i++) {
            count += letters[i] == tokens.getNoEntryKey() ? 0 : tokens.get(letters[i]).size();
        }
        sink.putInt(count);
        for (int i = 0; i < letters.length; i++) {
            if (letters[i] == tokens.getNoEntryKey()) {
                continue;
            }
            final ObjList<CharSequence> names = tokens.get(letters[i]);
            for (int j = 0, n = names.size(); j < n; j++) {
                final CharSequence name = names.getQuick(j);
                sink.putShort((short) letters[i]);
                sink.putInt(name.charAt(0));
                putText(sink, name, 1);
            }
        }
    }

    /**
     * Writes the characters beyond ASCII whose upper case differs, as DateLocale maps the characters of a text.
     */
    private static void putUpperCase(DirectByteSink sink) {
        int count = 0;
        for (int c = 0x80; c <= Character.MAX_VALUE; c++) {
            count += Character.toUpperCase((char) c) != c ? 1 : 0;
        }
        sink.putInt(count);
        for (int c = 0x80; c <= Character.MAX_VALUE; c++) {
            final char upper = Character.toUpperCase((char) c);
            if (upper != c) {
                sink.putShort((short) c);
                sink.putShort((short) upper);
            }
        }
    }

    private static int register(DateLocale locale) {
        final Integer known = LOCALES.get(locale);
        if (known != null) {
            return known;
        }
        try (DirectByteSink sink = new DirectByteSink(4 * 1024, MemoryTag.NATIVE_DEFAULT)) {
            putTokens(sink, locale.getZoneTokens());
            putTokens(sink, locale.getMonthTokens());
            putTokens(sink, locale.getWeekdayTokens());
            putTokens(sink, locale.getAMPMTokens());
            putTokens(sink, locale.getEraTokens());
            putNames(sink, 12, locale::getMonth);
            putNames(sink, 12, locale::getShortMonth);
            putNames(sink, 8, locale::getWeekday);
            putNames(sink, 8, locale::getShortWeekday);
            putNames(sink, 2, locale::getAMPM);
            putNames(sink, 2, locale::getEra);
            final int id = NativeExpressions.registerDateLocale(sink.ptr(), sink.size());
            LOCALES.put(locale, id);
            return id;
        }
    }
}
