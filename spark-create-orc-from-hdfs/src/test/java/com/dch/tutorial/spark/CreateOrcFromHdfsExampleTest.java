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

    private static List<String> rows(Dataset<Row> orc) {
        return orc.orderBy("id").collectAsList().stream()
                .map(r -> r.getLong(r.fieldIndex("id")) + "|" + r.getString(r.fieldIndex("name")) + "|"
                        + r.getString(r.fieldIndex("email")))
                .toList();
    }
}
