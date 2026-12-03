package com.async;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Minimal JSON reader for the flat envelopes this SDK consumes: objects with
 * string, number, boolean or null values and no nesting.
 */
final class SimpleJson {

    /** Parses a flat JSON object into an insertion-ordered map. */
    static Map<String, Object> parseObject(String json) {
        SimpleJson parser = new SimpleJson(json);
        parser.skipWhitespace();
        parser.expect('{');
        Map<String, Object> out = new LinkedHashMap<>();
        parser.skipWhitespace();
        if (parser.peek() == '}') {
            return out;
        }
        while (true) {
            parser.skipWhitespace();
            String key = parser.readString();
            parser.skipWhitespace();
            parser.expect(':');
            parser.skipWhitespace();
            out.put(key, parser.readValue());
            parser.skipWhitespace();
            char c = parser.next();
            if (c == '}') {
                return out;
            }
            if (c != ',') {
                throw parser.error("expected ',' or '}'");
            }
        }
    }

    private final String text;
    private int pos;

    private SimpleJson(String text) {
        this.text = text == null ? "" : text;
    }

    private Object readValue() {
        char c = peek();
        if (c == '"') {
            return readString();
        }
        if (c == '-' || (c >= '0' && c <= '9')) {
            return readNumber();
        }
        if (c == 't') {
            expectWord("true");
            return Boolean.TRUE;
        }
        if (c == 'f') {
            expectWord("false");
            return Boolean.FALSE;
        }
        if (c == 'n') {
            expectWord("null");
            return null;
        }
        throw error("unexpected value");
    }

    private char peek() {
        if (pos >= text.length()) {
            throw error("unexpected end of input");
        }
        return text.charAt(pos);
    }

    private char next() {
        char c = peek();
        pos++;
        return c;
    }

    private void skipWhitespace() {
        while (pos < text.length() && Character.isWhitespace(text.charAt(pos))) {
            pos++;
        }
    }

    private void expect(char c) {
        if (next() != c) {
            throw error("expected '" + c + "'");
        }
    }

    private void expectWord(String word) {
        if (!text.startsWith(word, pos)) {
            throw error("expected \"" + word + "\"");
        }
        pos += word.length();
    }

    private String readString() {
        expect('"');
        StringBuilder sb = new StringBuilder();
        while (true) {
            char c = next();
            if (c == '"') {
                return sb.toString();
            }
            if (c != '\\') {
                sb.append(c);
                continue;
            }
            char escape = next();
            switch (escape) {
                case '"':
                case '\\':
                case '/':
                    sb.append(escape);
                    break;
                case 'b':
                    sb.append('\b');
                    break;
                case 'f':
                    sb.append('\f');
                    break;
                case 'n':
                    sb.append('\n');
                    break;
                case 'r':
                    sb.append('\r');
                    break;
                case 't':
                    sb.append('\t');
                    break;
                case 'u':
                    if (pos + 4 > text.length()) {
                        throw error("truncated \\u escape");
                    }
                    try {
                        sb.append((char) Integer.parseInt(text.substring(pos, pos + 4), 16));
                    } catch (NumberFormatException e) {
                        throw error("bad \\u escape");
                    }
                    pos += 4;
                    break;
                default:
                    throw error("bad escape '\\" + escape + "'");
            }
        }
    }

    private Number readNumber() {
        int start = pos;
        while (pos < text.length() && "+-0123456789.eE".indexOf(text.charAt(pos)) >= 0) {
            pos++;
        }
        String literal = text.substring(start, pos);
        try {
            if (literal.indexOf('.') < 0 && literal.indexOf('e') < 0 && literal.indexOf('E') < 0) {
                return Long.valueOf(literal);
            }
            return Double.valueOf(literal);
        } catch (NumberFormatException e) {
            throw error("bad number \"" + literal + "\"");
        }
    }

    private IllegalArgumentException error(String message) {
        return new IllegalArgumentException(
                "invalid JSON at offset " + pos + ": " + message + " — input: " + text);
    }
}
