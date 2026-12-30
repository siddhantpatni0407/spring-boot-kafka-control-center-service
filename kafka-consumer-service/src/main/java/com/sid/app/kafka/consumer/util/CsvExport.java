package com.sid.app.kafka.consumer.util;

import java.util.List;

/** Minimal CSV writer for the export endpoints. */
public final class CsvExport {

    /** Byte order mark, so Excel opens the file as UTF-8. */
    public static final String BOM = "\uFEFF";

    private CsvExport() {
        // utility class
    }

    /** Joins the cells of one row. Text is quoted when needed and protected against spreadsheet formulas. */
    public static String row(List<?> cells) {
        StringBuilder row = new StringBuilder();
        for (int i = 0; i < cells.size(); i++) {
            if (i > 0) {
                row.append(',');
            }
            row.append(cell(cells.get(i)));
        }
        return row.append("\r\n").toString();
    }

    static String cell(Object value) {
        if (value == null) {
            return "";
        }
        if (value instanceof Number) {
            return value.toString();
        }
        String text = value.toString();
        // A cell that starts with = + - @ is run as a formula by spreadsheet programs. A leading quote makes it text.
        if (!text.isEmpty() && "=+-@\t\r".indexOf(text.charAt(0)) >= 0) {
            text = "'" + text;
        }
        boolean needsQuotes = text.indexOf(',') >= 0 || text.indexOf('"') >= 0
                || text.indexOf('\n') >= 0 || text.indexOf('\r') >= 0;
        return needsQuotes ? '"' + text.replace("\"", "\"\"") + '"' : text;
    }
}