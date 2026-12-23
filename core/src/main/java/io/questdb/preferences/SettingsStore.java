package io.questdb.preferences;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.file.AppendableBlock;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cutlass.http.HttpKeywords;
import io.questdb.cutlass.json.JsonException;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;
import java.io.IOException;

import static io.questdb.PropServerConfiguration.JsonPropertyValueFormatter.integer;
import static io.questdb.PropServerConfiguration.JsonPropertyValueFormatter.str;

public class SettingsStore implements Closeable {
    public static final String PREFERENCES_FILE_NAME = "_preferences~store";
    private static final String PREFERENCES_VERSION = "preferences.version";
    private final BlockFileReader blockFileReader;
    private final BlockFileWriter blockFileWriter;
    private final CairoConfiguration configuration;
    private final int maxEntries;
    private final int maxSize;
    private final CharSequenceObjHashMap<CharSequence> parserMap;
    private final Path path = new Path();
    private final PreferencesParser preferencesParser;
    private final int rootLen;
    private PreferencesUpdateListener listener;
    private PreferencesMap preferencesMap;
    // a save builds the new preferences here, and swaps the maps once they are on disk
    private PreferencesMap stagedPreferencesMap;
    private long version = 0L;

    public SettingsStore(CairoConfiguration configuration) {
        this.configuration = configuration;
        maxEntries = configuration.getPreferencesMaxEntries();
        maxSize = configuration.getPreferencesMaxSize();

        preferencesMap = new PreferencesMap(configuration);
        stagedPreferencesMap = new PreferencesMap(configuration);
        parserMap = new CharSequenceObjHashMap<>();
        preferencesParser = new PreferencesParser(configuration, parserMap);

        path.of(configuration.getDbRoot());
        rootLen = path.size();
        blockFileWriter = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode());
        blockFileReader = new BlockFileReader(configuration);
    }

    @Override
    public void close() throws IOException {
        Misc.free(preferencesParser);
        Misc.free(blockFileReader);
        Misc.free(blockFileWriter);
        Misc.free(path);
    }

    public synchronized void exportPreferences(Utf8StringSink settings) {
        settings.putAscii("\"preferences\":{");
        final ReadOnlyObjList<CharSequence> keys = preferencesMap.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final CharSequence key = keys.getQuick(i);
            final CharSequence value = preferencesMap.get(key);
            str(key, value, settings);
        }
        if (keys.size() > 0) {
            settings.clear(settings.size() - 1);
        }
        settings.putAscii('}');
    }

    public synchronized void exportVersionAndPreferences(Utf8StringSink settings) {
        integer(PREFERENCES_VERSION, version, settings);
        exportPreferences(settings);
    }

    public synchronized long getVersion() {
        return version;
    }

    public synchronized void init() {
        final LPSZ preferencesPath = preferencesFilePath();
        if (configuration.getFilesFacade().exists(preferencesPath)) {
            load(preferencesPath, preferencesMap);
        }
    }

    /**
     * Calls the listener with the current preferences state without registering it.
     * For testing purposes only.
     */
    @TestOnly
    public synchronized void observe(@NotNull PreferencesUpdateListener listener) {
        listener.update(preferencesMap);
    }

    /**
     * Writes the current preferences to a specified destination path.
     * Used for checkpoint creation to capture preferences in a consistent state.
     * When startup dropped entries beyond the limits and no save has replaced the store
     * yet, copies the untouched on-disk file so checkpoints do not lose them before a save.
     */
    public synchronized void persistTo(LPSZ destinationPath, FilesFacade ff, int commitMode) {
        if (preferencesMap.hasDroppedEntries()) {
            final LPSZ sourcePath = preferencesFilePath();
            if (ff.copy(sourcePath, destinationPath) < 0) {
                throw CairoException.critical(ff.errno())
                        .put("could not copy preferences store [from=").put(sourcePath)
                        .put(", to=").put(destinationPath)
                        .put(']');
            }
            return;
        }
        try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
            writer.of(destinationPath);
            final AppendableBlock block = writer.append();
            preferencesMap.writeToBlock(block, version);
            writer.commit();
        }
    }

    public synchronized void registerListener(@NotNull PreferencesUpdateListener listener) {
        this.listener = listener;

        // call the listener with current state,
        // it will be called on subsequent updates too
        listener.update(preferencesMap);
    }

    public synchronized void save(DirectUtf8Sink sink, Mode mode, long expectedVersion) {
        if (version != expectedVersion) {
            throw CairoException.preferencesOutOfDate(version, expectedVersion);
        }

        try {
            preferencesParser.clear();
            preferencesParser.parse(sink);
        } catch (JsonException e) {
            throw CairoException.nonCritical()
                    .put("Malformed preferences message [error=").put(e.getFlyweightMessage())
                    .put(", preferences=").put(sink)
                    .put(']');
        }

        checkLimits(mode);
        if (mode == Mode.MERGE) {
            stagedPreferencesMap.copyFrom(preferencesMap);
        } else {
            stagedPreferencesMap.clear();
        }
        stagedPreferencesMap.putAll(parserMap);
        // when this fails, the preferences and their version stay as they were, and the next save
        // replaces whatever reached the file
        persist(stagedPreferencesMap, version + 1);

        final PreferencesMap savedPreferencesMap = stagedPreferencesMap;
        stagedPreferencesMap = preferencesMap;
        preferencesMap = savedPreferencesMap;
        version++;

        if (listener != null) {
            listener.update(preferencesMap);
        }
    }

    // Throws when the parsed preferences, saved in the mode, would make the preferences exceed
    // the limits. It runs before the save changes anything, so that a rejected save leaves the
    // preferences as they were.
    private void checkLimits(Mode mode) {
        final boolean isMerge = mode == Mode.MERGE;
        int entryCount = isMerge ? preferencesMap.size() : 0;
        long keyValueSize = isMerge ? preferencesMap.keyValueSize() : 0;
        final ReadOnlyObjList<CharSequence> keys = parserMap.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final CharSequence key = keys.getQuick(i);
            final CharSequence value = parserMap.get(key);
            final CharSequence oldValue = isMerge ? preferencesMap.get(key) : null;
            if (oldValue == null) {
                entryCount++;
                keyValueSize += (long) Utf8s.utf8Bytes(key) + Utf8s.utf8Bytes(value);
            } else {
                keyValueSize += (long) Utf8s.utf8Bytes(value) - Utf8s.utf8Bytes(oldValue);
            }
        }

        if (entryCount > maxEntries) {
            throw CairoException.nonCritical()
                    .put("too many preferences [entries=").put(entryCount)
                    .put(", maxEntries=").put(maxEntries)
                    .put("] (raise ").put(PropertyKey.CAIRO_PREFERENCES_MAX_ENTRIES.getPropertyPath()).put(')');
        }
        final long size = PreferencesMap.documentSize(entryCount, keyValueSize);
        if (size > maxSize) {
            throw CairoException.nonCritical()
                    .put("preferences are too large [size=").put(size)
                    .put(", maxSize=").put(maxSize)
                    .put("] (raise ").put(PropertyKey.CAIRO_PREFERENCES_MAX_SIZE.getPropertyPath()).put(')');
        }
    }

    private void load(LPSZ preferencesPath, PreferencesMap map) {
        map.clear();
        try (BlockFileReader reader = blockFileReader) {
            reader.of(preferencesPath);
            version = map.readFromBlock(reader.getCursor(), maxEntries, maxSize);
        }
    }

    private void persist(PreferencesMap map, long newVersion) {
        try (BlockFileWriter writer = blockFileWriter) {
            writer.of(preferencesFilePath());
            final AppendableBlock block = writer.append();
            map.writeToBlock(block, newVersion);
            writer.commit();
        }
    }

    private LPSZ preferencesFilePath() {
        return path.trimTo(rootLen).concat(PREFERENCES_FILE_NAME).$();
    }

    public enum Mode {
        MERGE, OVERWRITE;

        public static Mode of(Utf8Sequence method) {
            if (HttpKeywords.isPUT(method)) {
                return OVERWRITE;
            }
            if (HttpKeywords.isPOST(method)) {
                return MERGE;
            }
            throw CairoException.nonCritical().put("Unsupported HTTP method [method=").put(method).put(']');
        }
    }
}
