package com.dch.tutorial.spark;

import com.dch.tutorial.spark.model.User;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CreateOrcFromHBaseExampleTest {

    @TempDir
    Path dir;

    @Test
    void writesTheUsersToOrcAndAppends() {
        User first = user(1L, "Marcel Haddad", "marcel@fabrikam.com");
        User second = user(2L, "Franklin Holtz", "franklin@contoso.com");
        String output = dir.resolve("user_orc").toUri().toString();

        SparkSession spark = SparkSession.builder().master("local[1]").appName("hbase-orc-test")
                .config("spark.ui.enabled", "false").getOrCreate();
        try {
            CreateOrcFromHBaseExample.writeOrc(spark, List.of(first, second), output);
            List<Row> rows = spark.read().orc(output).orderBy("id").collectAsList();
            assertEquals(2, rows.size());
            assertEquals("bigint", spark.read().orc(output).schema().apply("id").dataType().simpleString());
            assertEquals(1L, rows.get(0).getLong(rows.get(0).fieldIndex("id")));
            assertEquals("Marcel Haddad", rows.get(0).getString(rows.get(0).fieldIndex("name")));
            assertEquals("franklin@contoso.com", rows.get(1).getString(rows.get(1).fieldIndex("email")));

            CreateOrcFromHBaseExample.writeOrc(spark, List.of(first), output);
            assertEquals(3, spark.read().orc(output).count());
        } finally {
            spark.stop();
        }
    }

    private static User user(long id, String name, String email) {
        User user = new User();
        user.setId(id);
        user.setName(name);
        user.setEmail(email);
        return user;
    }
}
