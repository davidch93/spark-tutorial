package com.dch.tutorial.spark.job.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class SampleSparkStructureStreamerJobTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final long TS = 1_700_000_000_000L;

    @TempDir
    Path dir;

    private static String message(String op, String after, long tsMs) {
        String body = after == null ? "null" : after;
        return "{\"schema\":{\"type\":\"struct\"},\"payload\":{\"op\":\"" + op + "\",\"after\":" + body
                + ",\"ts_ms\":" + tsMs + "}}";
    }

    private static String transaction(long id, long amount) {
        return "{\"id\":" + id + ",\"amount\":" + amount + ",\"paid_at\":5,\"remote_type\":\"x\"}";
    }

    private static String mapper(long id, long invoiceId, long invoiceableId, String type) {
        return "{\"id\":" + id + ",\"invoice_id\":" + invoiceId + ",\"invoiceable_id\":" + invoiceableId
                + ",\"invoiceable_type\":\"" + type + "\"}";
    }

    private static String invoice(long id, long fee) {
        return "{\"id\":" + id + ",\"service_fee\":" + fee + ",\"uniq_code\":" + (id * 10) + "}";
    }

    @Test
    void toRecordsKeepsInsertsAndUpdatesAndSkipsDeletesAndTombstones() {
        assertEquals(1, count(SampleSparkStructureStreamerJob.toRecords(message("c", "{\"id\":1}", TS))));
        assertEquals(1, count(SampleSparkStructureStreamerJob.toRecords(message("r", "{\"id\":1}", TS))));
        Iterator<String> update = SampleSparkStructureStreamerJob.toRecords(message("u", "{\"id\":1}", TS));
        assertEquals("{\"id\":1,\"timestamp\":1700000000}", update.next());
        assertEquals(0, count(SampleSparkStructureStreamerJob.toRecords(message("d", null, TS))));
        assertEquals(0, count(SampleSparkStructureStreamerJob.toRecords(null)));
        assertEquals(0, count(SampleSparkStructureStreamerJob.toRecords("")));
        assertEquals(0, count(SampleSparkStructureStreamerJob.toRecords("{\"schema\":null,\"payload\":null}")));
    }

    @Test
    void toRecordsFailsOnUnknownOperationWithTheRecord() {
        String record = message("x", "{\"id\":1}", TS);
        RuntimeException e = assertThrows(RuntimeException.class,
                () -> SampleSparkStructureStreamerJob.toRecords(record));
        assertTrue(e.getMessage().contains("'x'"));
        assertTrue(e.getMessage().contains(record));
    }

    @Test
    void joinsTheThreeTopicsAndSurvivesDeletesAndTombstones() throws Exception {
        write("t1", message("c", transaction(1, 100), TS), message("u", transaction(2, 200), TS),
                message("d", null, TS), null, message("c", transaction(9, 900), TS));
        write("t2", message("c", mapper(11, 21, 1, "Remote::Transaction"), TS),
                message("c", mapper(12, 22, 2, "Remote::Transaction"), TS),
                message("c", mapper(13, 29, 9, "Other::Type"), TS),
                null, message("d", null, TS));
        write("t3", message("c", invoice(21, 5), TS), message("u", invoice(22, 6), TS),
                "", message("d", null, TS), null);

        SparkSession spark = SparkSession.builder().master("local[2]").appName("streaming-test")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "2")
                .config("spark.sql.session.timeZone", "UTC").getOrCreate();
        try {
            Dataset<Row> result = new SampleSparkStructureStreamerJob()
                    .join(raw(spark, "t1"), raw(spark, "t2"), raw(spark, "t3"));
            assertArrayEquals(new String[]{"id", "amount", "paid_at", "remote_type", "invoice_id", "service_fee",
                    "uniq_code"}, result.columns());

            StreamingQuery query = result.writeStream().format("memory").queryName("joined")
                    .outputMode("append")
                    .option("checkpointLocation", dir.resolve("checkpoint").toString()).start();
            query.processAllAvailable();
            assertTrue(query.exception().isEmpty());
            query.stop();

            List<String> rows = spark.sql("select * from joined order by id").collectAsList().stream()
                    .map(Row::mkString).toList();
            assertEquals(List.of("1100 5x21 5210".replace(" ", ""), "2200 5x22 6220".replace(" ", "")), rows);
        } finally {
            spark.stop();
        }
    }

    private Dataset<Row> raw(SparkSession spark, String name) {
        return spark.readStream().schema("value string").json(dir.resolve(name).toString());
    }

    /** Writes one json line per message; a null message is a tombstone, a line without value. */
    private void write(String name, String... values) throws IOException {
        Path folder = Files.createDirectories(dir.resolve(name));
        List<String> lines = new ArrayList<>();
        for (String value : values) {
            ObjectNode node = MAPPER.createObjectNode();
            if (value != null) {
                node.put("value", value);
            }
            lines.add(node.toString());
        }
        Files.write(folder.resolve("part.json"), lines);
    }

    private static int count(Iterator<String> iterator) {
        int n = 0;
        while (iterator.hasNext()) {
            iterator.next();
            n++;
        }
        return n;
    }
}
