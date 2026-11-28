package io.github.thanostsiamis.horae.ops.json;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonTest {

    @Test
    void parsesNestedObjectsArraysEscapesAndNumbers() {
        Object parsed = Json.parse("""
                {"a":[1, -2.5e2, true, false, null, "line\\nquote\\\" \\u03bb"],
                 "nested":{"x":"y"}}
                """);
        assertThat(parsed).isInstanceOf(Map.class);
        Map<?, ?> root = (Map<?, ?>) parsed;
        List<?> array = (List<?>) root.get("a");
        assertThat(array).hasSize(6);
        assertThat(((BigDecimal) array.get(0)).intValueExact()).isEqualTo(1);
        assertThat(((BigDecimal) array.get(1)).intValueExact()).isEqualTo(-250);
        assertThat(array.get(2)).isEqualTo(Boolean.TRUE);
        assertThat(array.get(3)).isEqualTo(Boolean.FALSE);
        assertThat(array.get(4)).isNull();
        assertThat(array.get(5)).isEqualTo("line\nquote\" λ");
        @SuppressWarnings("unchecked") Map<String, Object> nested = (Map<String, Object>) root.get("nested");
        assertThat(nested).containsEntry("x", "y");
    }

    @Test
    void writesAndEscapesValues() {
        Map<String, Object> values = new java.util.LinkedHashMap<>();
        values.put("text", "a\"b\\c\n");
        values.put("count", 3);
        values.put("ok", true);
        values.put("none", null);
        String json = Json.write(values);
        assertThat(json).contains("\"text\":\"a\\\"b\\\\c\\n\"")
                .contains("\"count\":3")
                .contains("\"ok\":true")
                .contains("\"none\":null");
        Map<String, Object> roundTrip = Json.parseObject(json);
        assertThat(roundTrip).containsEntry("text", "a\"b\\c\n");
    }

    @Test
    void rejectsTrailingContentAndBadLiterals() {
        assertThatThrownBy(() -> Json.parse("{} {}")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Json.parse("{\"a\" 1}")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Json.parse("[1,]")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Json.parse("tru")).isInstanceOf(IllegalArgumentException.class);
    }
}
