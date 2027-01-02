package io.questdb.preferences;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cutlass.json.AbstractJsonParser;
import io.questdb.cutlass.json.JsonException;
import io.questdb.cutlass.json.JsonLexer;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Numbers;

public final class PreferencesParser extends AbstractJsonParser {

    private static final int STATE_END = 2;
    private static final int STATE_ROOT = 1;
    private static final int STATE_START = 0;
    private final CharSequenceObjHashMap<CharSequence> parserMap;
    private CharSequence key;
    private int state = STATE_START;

    public PreferencesParser(CairoConfiguration configuration, CharSequenceObjHashMap<CharSequence> parserMap) {
        super(configuration.getPreferencesStringPoolCapacity());
        this.parserMap = parserMap;
    }

    @Override
    public void clear() {
        super.clear();
        parserMap.clear();
        state = STATE_START;
    }

    @Override
    public void onEvent(int code, CharSequence tag, int position) throws JsonException {
        switch (code) {
            case JsonLexer.EVT_OBJ_START:
                if (state == STATE_START) { // expecting the root object
                    state = STATE_ROOT;
                } else {
                    throw CairoException.critical(0).put("unexpected input format [code=").put(code).put(", state=").put(state).put(']');
                }
                break;
            case JsonLexer.EVT_OBJ_END:
                if (state == STATE_ROOT) { // the end
                    state = STATE_END;
                }
                break;
            case JsonLexer.EVT_ARRAY_START:
                throw JsonException.$(position, "Arrays are not supported");
            case JsonLexer.EVT_NAME:
                if (state != STATE_ROOT) {
                    throw JsonException.$(position, "Unexpected attribute after the object");
                }
                checkString(tag, position);
                key = copy(tag);
                break;
            case JsonLexer.EVT_VALUE:
                checkString(tag, position);
                parserMap.put(key, copy(tag));
        }
    }

    /**
     * Ends the document. Throws when it is cut off, or when it has no object, such as an empty one: an update from
     * such a document would delete the preferences it does not name.
     */
    @Override
    public void parseLast() throws JsonException {
        super.parseLast();
        if (state != STATE_END) {
            throw JsonException.$(0, "Object expected");
        }
    }

    // GET /settings returns names and values between quotes, exactly as they came in. JsonLexer accepts text that is not
    // valid there: control characters, undefined escapes, and quotes in an unquoted value.
    private static void checkString(CharSequence str, int position) throws JsonException {
        for (int i = 0, n = str.length(); i < n; i++) {
            final char c = str.charAt(i);
            if (c < ' ') {
                throw JsonException.$(position + i, "Unescaped control character");
            }
            if (c == '"') {
                throw JsonException.$(position + i, "Unexpected quote '\"'");
            }
            if (c == '\\') {
                final int escapeLength = escapeLength(str, i);
                if (escapeLength == 0) {
                    throw JsonException.$(position + i, "Invalid escape sequence");
                }
                i += escapeLength - 1;
            }
        }
    }

    // the length of the escape sequence that starts with the backslash at the index, or 0 when JSON does not define it
    private static int escapeLength(CharSequence str, int index) {
        if (index + 1 == str.length()) {
            return 0;
        }
        return switch (str.charAt(index + 1)) {
            case '"', '\\', '/', 'b', 'f', 'n', 'r', 't' -> 2;
            case 'u' -> isHex4(str, index + 2) ? 6 : 0;
            default -> 0;
        };
    }

    private static boolean isHex4(CharSequence str, int lo) {
        if (lo + 4 > str.length()) {
            return false;
        }
        for (int i = lo; i < lo + 4; i++) {
            final char c = str.charAt(i);
            if (c >= Numbers.hexNumbers.length || Numbers.hexNumbers[c] == -1) {
                return false;
            }
        }
        return true;
    }
}
