package io.questdb.preferences;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.file.AppendableBlock;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.ReadableBlock;
import io.questdb.cairo.vm.Vm;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.ObjectPool;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;

public class PreferencesMap {
    private static final Log LOG = LogFactory.getLog(PreferencesMap.class);
    private static final int PREFERENCES_FORMAT_MSG_TYPE = 0;
    private final ObjectPool<StringSink> csPool;
    private final CharSequenceObjHashMap<StringSink> map = new CharSequenceObjHashMap<>();
    private boolean hasDroppedEntries;
    private long keyValueSize;

    PreferencesMap(CairoConfiguration configuration) {
        csPool = new ObjectPool<>(StringSink::new, configuration.getPreferencesStringPoolCapacity());
    }

    public CharSequence get(CharSequence key) {
        return map.get(key);
    }

    // The UTF-8 size of the string, or a size above the limit, without measuring a string that has
    // more characters than the limit has bytes: a character takes at least one byte.
    private static long utf8Size(CharSequence value, int limit) {
        return value.length() > limit ? limit + 1L : Utf8s.utf8Bytes(value);
    }

    /**
     * Returns the size, in bytes, of preferences as the compact UTF-8 JSON document
     * {@code {"key":"value",...}} that {@link SettingsStore#exportPreferences} writes them in:
     * the braces, and each entry with its key and value, their four quotes, the colon and the
     * comma that separates it from the next entry.
     *
     * @param entryCount   the number of entries
     * @param keyValueSize the UTF-8 size of the keys and values of the entries
     */
    static long documentSize(int entryCount, long keyValueSize) {
        return entryCount == 0 ? 2 : 1 + keyValueSize + 6L * entryCount;
    }

    void clear() {
        map.clear();
        csPool.clear();
        keyValueSize = 0;
        hasDroppedEntries = false;
    }

    void copyFrom(PreferencesMap other) {
        clear();
        putAll(other.map);
    }

    /**
     * Tells whether the stored preferences have entries that this map does not, because they did not
     * fit within the limits when it loaded them.
     */
    boolean hasDroppedEntries() {
        return hasDroppedEntries;
    }

    /**
     * Returns the UTF-8 size of the keys and values of the preferences.
     */
    long keyValueSize() {
        return keyValueSize;
    }

    ReadOnlyObjList<CharSequence> keys() {
        return map.keys();
    }

    void put(CharSequence key, CharSequence value) {
        final StringSink valueSink = map.get(key);
        if (valueSink != null) {
            keyValueSize += (long) Utf8s.utf8Bytes(value) - Utf8s.utf8Bytes(valueSink);
            valueSink.clear();
            valueSink.put(value);
            return;
        }

        final StringSink keySink = csPool.next();
        keySink.clear();
        keySink.put(key);

        final StringSink newValueSink = csPool.next();
        newValueSink.clear();
        newValueSink.put(value);

        map.put(keySink, newValueSink);
        keyValueSize += (long) Utf8s.utf8Bytes(key) + Utf8s.utf8Bytes(value);
    }

    void putAll(CharSequenceObjHashMap<? extends CharSequence> map) {
        final ReadOnlyObjList<CharSequence> keys = map.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final CharSequence key = keys.getQuick(i);
            final CharSequence value = map.get(key);
            put(key, value);
        }
    }

    /**
     * Loads the stored preferences, in their stored order, while they fit within the limits. It
     * skips each entry that does not fit, and logs how many it dropped, so that preferences stored
     * beyond the limits, by an earlier version or under higher limits, do not stay in memory. The
     * dropped entries stay on disk until the next save replaces them.
     *
     * @return the version of the stored preferences
     */
    long readFromBlock(BlockFileReader.BlockCursor cursor, int maxEntries, int maxSize) {
        long version = 0L;
        long keyValueSize = this.keyValueSize;
        int droppedCount = 0;

        long offset = 0;
        while (cursor.hasNext()) {
            final ReadableBlock block = cursor.next();
            if (block.type() != PREFERENCES_FORMAT_MSG_TYPE) {
                // ignore unknown block
                continue;
            }

            version = block.getLong(offset);
            offset += Long.BYTES;

            final int size = block.getInt(offset);
            offset += Integer.BYTES;
            for (int i = 0; i < size; i++) {
                // the block returns the same flyweight for every string: measure the key before
                // reading the value, and read both again to copy them
                final long keyOffset = offset;
                final CharSequence key = block.getStr(keyOffset);
                final long keySize = utf8Size(key, maxSize);
                offset += Vm.getStorageLength(key);

                final long valueOffset = offset;
                final CharSequence value = block.getStr(valueOffset);
                final long valueSize = utf8Size(value, maxSize);
                offset += Vm.getStorageLength(value);

                final int entryCount = map.size();
                if (entryCount >= maxEntries || documentSize(entryCount + 1, keyValueSize + keySize + valueSize) > maxSize) {
                    droppedCount++;
                    continue;
                }
                keyValueSize += keySize + valueSize;

                final StringSink keySink = csPool.next();
                keySink.clear();
                keySink.put(block.getStr(keyOffset));

                final StringSink valueSink = csPool.next();
                valueSink.clear();
                valueSink.put(block.getStr(valueOffset));

                map.put(keySink, valueSink);
            }
        }

        this.keyValueSize = keyValueSize;
        hasDroppedEntries = droppedCount > 0;
        if (hasDroppedEntries) {
            LOG.critical()
                    .$("could not load all preferences, they exceed the limits, the next save deletes the rest [loaded=").$(map.size())
                    .$(", dropped=").$(droppedCount)
                    .$(", maxEntries=").$(maxEntries)
                    .$(", maxSize=").$(maxSize)
                    .$("] (raise ").$(PropertyKey.CAIRO_PREFERENCES_MAX_ENTRIES.getPropertyPath())
                    .$(" or ").$(PropertyKey.CAIRO_PREFERENCES_MAX_SIZE.getPropertyPath())
                    .$(" to keep them)").$();
        }
        return version;
    }

    int size() {
        return map.size();
    }

    void writeToBlock(AppendableBlock block, long version) {
        block.putLong(version);
        block.putInt(map.size());
        final ReadOnlyObjList<CharSequence> keys = map.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final CharSequence key = keys.getQuick(i);
            final CharSequence value = map.get(key);
            block.putStr(key);
            block.putStr(value);
        }
        block.commit(PREFERENCES_FORMAT_MSG_TYPE);
    }
}
