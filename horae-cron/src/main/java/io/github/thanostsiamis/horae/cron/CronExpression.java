package io.github.thanostsiamis.horae.cron;

import io.github.thanostsiamis.horae.api.HoraeException;

import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.ZonedDateTime;
import java.time.temporal.TemporalAdjusters;
import java.util.BitSet;
import java.util.Locale;
import java.util.Map;

/**
 * Immutable, bounded cron expression. Supports 5, 6 and 7 field Quartz-style
 * expressions with seconds first and an optional year at the end.
 *
 * <p>Every field is a fixed-size {@link BitSet}; no field can expand into an
 * unbounded set of values. Year is capped at {@link #MAX_YEAR}, which closes the
 * heap-exhaustion class of bug present in older parser implementations.</p>
 */
final class CronExpression {

    static final int MIN_YEAR = 1970;
    static final int MAX_YEAR = 2299;

    private static final Map<String, Integer> MONTHS = Map.ofEntries(
            Map.entry("JAN", 1), Map.entry("FEB", 2), Map.entry("MAR", 3),
            Map.entry("APR", 4), Map.entry("MAY", 5), Map.entry("JUN", 6),
            Map.entry("JUL", 7), Map.entry("AUG", 8), Map.entry("SEP", 9),
            Map.entry("OCT", 10), Map.entry("NOV", 11), Map.entry("DEC", 12));

    private static final Map<String, Integer> DAYS = Map.of(
            "SUN", 1, "MON", 2, "TUE", 3, "WED", 4, "THU", 5, "FRI", 6, "SAT", 7);

    private final String expression;
    private final BitSet seconds;
    private final BitSet minutes;
    private final BitSet hours;
    private final BitSet daysOfMonth;
    private final BitSet months;
    private final BitSet daysOfWeek;
    private final BitSet years;
    private final boolean lastDayOfMonth;
    private final int nearestWeekday;
    private final boolean lastWeekday;
    private final int nthWeekday;
    private final int nthOccurrence;
    private final int lastDow;

    CronExpression(String expression) {
        this.expression = expression;
        String expanded = expandMacros(expression);
        String[] fields = expanded.trim().split("\s+");
        if (fields.length < 5 || fields.length > 7) {
            throw invalid("expected 5, 6 or 7 fields but got " + fields.length);
        }

        String secondsField;
        String minutesField;
        String hoursField;
        String domField;
        String monthField;
        String dowField;
        String yearField;
        if (fields.length == 7) {
            secondsField = fields[0];
            minutesField = fields[1];
            hoursField = fields[2];
            domField = fields[3];
            monthField = fields[4];
            dowField = fields[5];
            yearField = fields[6];
        } else if (fields.length == 6) {
            secondsField = fields[0];
            minutesField = fields[1];
            hoursField = fields[2];
            domField = fields[3];
            monthField = fields[4];
            dowField = fields[5];
            yearField = "*";
        } else {
            secondsField = "0";
            minutesField = fields[0];
            hoursField = fields[1];
            domField = fields[2];
            monthField = fields[3];
            dowField = fields[4];
            yearField = "*";
        }

        this.seconds = parseField(secondsField, 0, 59, null, "second");
        this.minutes = parseField(minutesField, 0, 59, null, "minute");
        this.hours = parseField(hoursField, 0, 23, null, "hour");
        this.months = parseField(monthField, 1, 12, MONTHS, "month");
        this.years = parseField(yearField, MIN_YEAR, MAX_YEAR, null, "year");

        // Normalise names before any special-syntax detection: MON#5, FRIL, SATL etc.
        domField = normalizeNames(domField, MONTHS);
        dowField = normalizeNames(dowField, DAYS);
        if ("L".equalsIgnoreCase(dowField)) {
            dowField = "7";
        }

        this.lastDayOfMonth = "L".equalsIgnoreCase(domField) || "LW".equalsIgnoreCase(domField);
        this.lastWeekday = "LW".equalsIgnoreCase(domField);
        this.nearestWeekday = domField.matches("(?i)(\\d{1,2})W")
                ? parseNumber(domField.substring(0, domField.length() - 1), "day-of-month")
                : -1;
        this.daysOfMonth = (!lastDayOfMonth && nearestWeekday < 0) ? parseField(domField, 1, 31, null, "day-of-month") : emptySet();

        String dowSource = "?".equals(domField) && !"?".equals(dowField) ? dowField : dowField;
        this.nthWeekday = dowSource.matches("(?i)[1-7]#[1-5]") ? parseNumber(dowSource.substring(0, 1), "day-of-week") : -1;
        this.nthOccurrence = nthWeekday > 0 ? parseNumber(dowSource.substring(2), "day-of-week occurrence") : -1;
        this.lastDow = dowSource.matches("(?i)[1-7]L") ? parseNumber(dowSource.substring(0, 1), "day-of-week") : -1;
        String dowToParse = "?".equals(dowSource) ? "*" : dowSource;
        this.daysOfWeek = (nthWeekday < 0 && lastDow < 0)
                ? parseField(dowToParse, 1, 7, DAYS, "day-of-week")
                : emptySet();
    }

    private static String expandMacros(String expression) {
        String key = expression.trim().toUpperCase(Locale.ROOT);
        return switch (key) {
            case "@YEARLY", "@ANNUALLY" -> "0 0 0 1 1 ?";
            case "@MONTHLY" -> "0 0 0 1 * ?";
            case "@WEEKLY" -> "0 0 0 ? * MON";
            case "@DAILY" -> "0 0 0 * * ?";
            case "@HOURLY" -> "0 0 * ? * *";
            default -> expression;
        };
    }

    private static BitSet emptySet() {
        return new BitSet();
    }

    private static int parseNumber(String text, String fieldName) {
        try {
            return Integer.parseInt(text);
        } catch (NumberFormatException e) {
            throw invalid("invalid " + fieldName + " value: " + text);
        }
    }

    private static BitSet parseField(String raw, int min, int max, Map<String, Integer> names, String fieldName) {
        if (raw == null || raw.isBlank()) {
            throw invalid(fieldName + " must not be empty");
        }
        String text = raw.toUpperCase(Locale.ROOT);
        if (names != null) {
            for (Map.Entry<String, Integer> entry : names.entrySet()) {
                text = text.replace(entry.getKey(), Integer.toString(entry.getValue()));
            }
        }
        BitSet result = new BitSet(max + 1);
        String[] parts = text.split(",");
        boolean all = false;
        for (String part : parts) {
            String chunk = part.trim();
            if (chunk.isEmpty()) {
                throw invalid("empty " + fieldName + " element");
            }
            if ("?".equals(chunk) || "*".equals(chunk)) {
                all = true;
                continue;
            }
            int step = 1;
            int slash = chunk.indexOf('/');
            String range = chunk;
            if (slash >= 0) {
                range = chunk.substring(0, slash);
                step = parseNumber(chunk.substring(slash + 1), fieldName + " step");
                if (step < 1 || step > (max - min + 1)) {
                    throw invalid("invalid " + fieldName + " step: " + step);
                }
            }
            int start;
            int end;
            if ("*".equals(range) || "?".equals(range)) {
                start = min;
                end = max;
                all = true;
            } else if (range.indexOf('-') > 0) {
                String[] bounds = range.split("-", 2);
                start = parseNumber(bounds[0], fieldName);
                end = parseNumber(bounds[1], fieldName);
            } else {
                start = parseNumber(range, fieldName);
                end = step > 1 ? max : start;
            }
            if (start < min || end > max || start > end) {
                throw invalid(fieldName + " must be between " + min + " and " + max + ": " + raw);
            }
            for (int value = start; value <= end; value += step) {
                result.set(value);
            }
        }
        if (all || result.isEmpty()) {
            result.clear();
            result.set(min, max + 1);
        }
        return result;
    }

    private static String normalizeNames(String field, Map<String, Integer> names) {
        String result = field.toUpperCase(Locale.ROOT);
        for (Map.Entry<String, Integer> entry : names.entrySet()) {
            result = result.replace(entry.getKey(), Integer.toString(entry.getValue()));
        }
        return result;
    }

    private static HoraeException invalid(String message) {
        return HoraeException.invalidArgument("invalid cron expression (" + message + ")");
    }

    String expression() {
        return expression;
    }

    ZonedDateTime nextAfter(ZonedDateTime after) {
        ZonedDateTime current = after.withNano(0).plusSeconds(1);
        LocalDate limit = current.toLocalDate().plusDays(366L * (MAX_YEAR - MIN_YEAR + 1));
        while (!current.toLocalDate().isAfter(limit)) {
            int year = current.getYear();
            if (!years.get(year)) {
                current = skipToNextAllowedYear(current, year);
                continue;
            }
            if (!months.get(current.getMonthValue())) {
                current = current.with(TemporalAdjusters.firstDayOfNextMonth()).toLocalDate().atStartOfDay(current.getZone());
                continue;
            }
            LocalDate date = current.toLocalDate();
            if (!dayMatches(date)) {
                current = date.plusDays(1).atStartOfDay(current.getZone());
                continue;
            }
            boolean sameDay = date.equals(after.toLocalDate());
            int startHour = sameDay ? current.getHour() : 0;
            for (int hour = hours.nextSetBit(startHour); hour >= 0 && hour < 24; hour = hours.nextSetBit(hour + 1)) {
                int startMinute = sameDay && hour == startHour ? current.getMinute() : 0;
                for (int minute = minutes.nextSetBit(startMinute); minute >= 0 && minute < 60;
                     minute = minutes.nextSetBit(minute + 1)) {
                    int startSecond = sameDay && hour == startHour && minute == startMinute
                            ? current.getSecond() : 0;
                    for (int second = seconds.nextSetBit(startSecond); second >= 0 && second < 60;
                         second = seconds.nextSetBit(second + 1)) {
                        ZonedDateTime candidate = ZonedDateTime.of(date,
                                java.time.LocalTime.of(hour, minute, second), current.getZone());
                        if (candidate.isAfter(after)
                                && candidate.getHour() == hour
                                && candidate.getMinute() == minute
                                && candidate.getSecond() == second) {
                            return candidate;
                        }
                    }
                }
            }
            current = date.plusDays(1).atStartOfDay(current.getZone());
        }
        throw HoraeException.scheduling("no fire time found within the supported year range for: " + expression, null);
    }

    private ZonedDateTime skipToNextAllowedYear(ZonedDateTime current, int year) {
        int next = years.nextSetBit(year + 1);
        if (next < 0) {
            return current.toLocalDate().plusYears(1).atStartOfDay(current.getZone());
        }
        return java.time.LocalDate.of(next, 1, 1).atStartOfDay(current.getZone());
    }

    private boolean dayMatches(LocalDate date) {
        boolean monthDayMatches;
        if (lastWeekday) {
            LocalDate last = date.with(TemporalAdjusters.lastDayOfMonth());
            monthDayMatches = nearestWeekdayDate(date, last.getDayOfMonth()).equals(date);
        } else if (nearestWeekday >= 0) {
            monthDayMatches = nearestWeekdayDate(date, nearestWeekday).equals(date);
        } else if (lastDayOfMonth) {
            monthDayMatches = date.getDayOfMonth() == date.lengthOfMonth();
        } else {
            monthDayMatches = daysOfMonth.get(date.getDayOfMonth());
        }

        boolean weekdayMatches;
        if (lastDow > 0) {
            int javaDow = lastDow == 1 ? 7 : lastDow - 1;
            LocalDate target = date.with(TemporalAdjusters.dayOfWeekInMonth(-1, java.time.DayOfWeek.of(javaDow)));
            weekdayMatches = target.equals(date);
        } else if (nthWeekday > 0) {
            int javaDow = nthWeekday == 1 ? 7 : nthWeekday - 1;
            LocalDate target = date.with(TemporalAdjusters.dayOfWeekInMonth(
                    nthOccurrence, java.time.DayOfWeek.of(javaDow)));
            weekdayMatches = target.equals(date);
        } else {
            int quartzDow = (date.getDayOfWeek().getValue() % 7) + 1;
            weekdayMatches = daysOfWeek.get(quartzDow);
        }
        return monthDayMatches && weekdayMatches;
    }

    private static LocalDate nearestWeekdayDate(LocalDate date, int targetDay) {
        LocalDate first = date.withDayOfMonth(1);
        int length = date.lengthOfMonth();
        int day = Math.min(Math.max(targetDay, 1), length);
        LocalDate target = first.plusDays(day - 1);
        DayOfWeek dow = target.getDayOfWeek();
        if (dow == DayOfWeek.SATURDAY) {
            target = target.minusDays(target.getDayOfMonth() == 1 ? 2 : 1);
        } else if (dow == DayOfWeek.SUNDAY) {
            target = target.plusDays(target.getDayOfMonth() == length ? 2 : 1);
        }
        return target;
    }
}
