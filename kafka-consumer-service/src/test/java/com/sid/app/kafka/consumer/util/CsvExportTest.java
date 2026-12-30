package com.sid.app.kafka.consumer.util;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import org.junit.jupiter.api.Test;

class CsvExportTest {

    @Test
    void quotesCellsThatContainSeparatorsQuotesOrLineBreaks() {
        assertThat(CsvExport.row(Arrays.asList("a,b", "say \"hi\"", "line1\nline2", "plain")))
                .isEqualTo("\"a,b\",\"say \"\"hi\"\"\",\"line1\nline2\",plain\r\n");
    }

    @Test
    void writesNullsAsEmptyAndNumbersAsIs() {
        assertThat(CsvExport.row(Arrays.asList("x", null, 42, 12.50))).isEqualTo("x,,42,12.5\r\n");
    }

    @Test
    void neutralisesSpreadsheetFormulas() {
        assertThat(CsvExport.row(Arrays.asList("=SUM(A1)", "+1", "-2", "@cmd"))).isEqualTo("'=SUM(A1),'+1,'-2,'@cmd\r\n");
    }
}