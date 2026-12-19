package com.dch.tutorial.spark;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CreateOrcFromHdfsExampleTest {

    @TempDir
    Path dir;

    @Test
    void writesTheUsersToOrcAndAppendsOnTheSecondRun() throws Exception {
        Path input = dir.resolve("user.txt");
        Files.writeString(input, "1, Marcel Haddad, marcel@fabrikam.com\n2,Franklin Holtz,franklin@contoso.com\n");
        String output = dir.resolve("user_orc").toUri().toString();

        SparkSession spark = SparkSession.builder().master("local[1]").appName("hdfs-orc-test")
                .config("spark.ui.enabled", "false").getOrCreate();
        try {
            CreateOrcFromHdfsExample.run(spark, input.toUri().toString(), output);

            Dataset<Row> first = spark.read().orc(output);
            assertEquals("email", first.schema().fieldNames()[0]);
            assertEquals("bigint", first.schema().apply("id").dataType().simpleString());
            assertEquals("string", first.schema().apply("name").dataType().simpleString());
            assertEquals(List.of("1|Marcel Haddad|marcel@fabrikam.com", "2|Franklin Holtz|franklin@contoso.com"),
                    rows(first));

            CreateOrcFromHdfsExample.run(spark, input.toUri().toString(), output);
            assertEquals(4, spark.read().orc(output).count());
        } finally {
            spark.stop();
        }
    }

    @Test
    void skipsBlankLines() throws Exception {
        Path input = dir.resolve("user.txt");
        Files.writeString(input, "1,A,a@x.com\n\n   \n2,B,b@x.com\n");
        String output = dir.resolve("user_orc").toUri().toString();

        SparkSession spark = SparkSession.builder().master("local[1]").appName("hdfs-orc-blank")
                .config("spark.ui.enabled", "false").getOrCreate();
        try {
            CreateOrcFromHdfsExample.run(spark, input.toUri().toString(), output);
            assertEquals(List.of("1|A|a@x.com", "2|B|b@x.com"), rows(spark.read().orc(output)));
        } finally {
            spark.stop();
        }
    }

    @Test
    void badLinesSayWhatIsWrong() {
        String missing = assertThrows(IllegalArgumentException.class,
                () -> CreateOrcFromHdfsExample.parseUser("2,Franklin")).getMessage();
        assertTrue(missing.contains("[2,Franklin]") && missing.contains("found 2"), missing);

        String badId = assertThrows(IllegalArgumentException.class,
                () -> CreateOrcFromHdfsExample.parseUser("x1,Franklin,f@x.com")).getMessage();
        assertTrue(badId.contains("[x1,Franklin,f@x.com]") && badId.contains("id [x1] is not a whole number"), badId);

        String tooBig = assertThrows(IllegalArgumentException.class,
                () -> CreateOrcFromHdfsExample.parseUser("9223372036854775808,F,f@x.com")).getMessage();
        assertTrue(tooBig.contains("is not a whole number that fits in a long"), tooBig);

        String noEmail = assertThrows(IllegalArgumentException.class,
                () -> CreateOrcFromHdfsExample.parseUser("2,Franklin,")).getMessage();
        assertTrue(noEmail.contains("[2,Franklin,]") && noEmail.contains("email is empty"), noEmail);

        String noName = assertThrows(IllegalArgumentException.class,
                () -> CreateOrcFromHdfsExample.parseUser("2, ,f@x.com")).getMessage();
        assertTrue(noName.contains("name is empty"), noName);

        String extra = assertThrows(IllegalArgumentException.class,
                () -> CreateOrcFromHdfsExample.parseUser("1,A,a@x.com,extra")).getMessage();
        assertTrue(extra.contains("found 4"), extra);
    }

    @Test
    void aBadLineStopsTheJobWithTheLineInTheMessage() throws Exception {
        Path input = dir.resolve("user.txt");
        Files.writeString(input, "1,A,a@x.com\n2,Franklin\n");
        String output = dir.resolve("user_orc").toUri().toString();

        SparkSession spark = SparkSession.builder().master("local[1]").appName("hdfs-orc-bad")
                .config("spark.ui.enabled", "false").getOrCreate();
        try {
            Exception e = assertThrows(Exception.class,
                    () -> CreateOrcFromHdfsExample.run(spark, input.toUri().toString(), output));
            assertTrue(e.getMessage().contains("Bad line [2,Franklin]"), e.getMessage());
        } finally {
            spark.stop();
        }
    }

    private static List<String> rows(Dataset<Row> orc) {
        return orc.orderBy("id").collectAsList().stream()
                .map(r -> r.getLong(r.fieldIndex("id")) + "|" + r.getString(r.fieldIndex("name")) + "|"
                        + r.getString(r.fieldIndex("email")))
                .toList();
    }
}
