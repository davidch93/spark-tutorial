package com.dch.tutorial.spark.job.impl;

import com.dch.tutorial.spark.job.SparkStructureStreamerJob;
import com.dch.tutorial.spark.util.JsonUtil;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.DataStreamWriter;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.util.Collections;
import java.util.Iterator;

import static org.apache.spark.sql.functions.*;

/**
 * Example structure streaming job uses Spark that will use Debezium format for MySQL to aggregate records.
 * Note that the following Kafka params can't be set
 * https://spark.apache.org/docs/2.3.1/structured-streaming-kafka-integration.html#kafka-specific-configurations.
 *
 * @author david.christianto
 * @see com.dch.tutorial.spark.job.SparkStructureStreamerJob
 */
public class SampleSparkStructureStreamerJob implements SparkStructureStreamerJob {

    private static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String TOPIC_1 = "remote_transactions";
    private static final String TOPIC_2 = "payment_invoiceable_mappers";
    private static final String TOPIC_3 = "payment_invoices";
    private static final StructType SCHEMA_1 = new StructType()
            .add("id", DataTypes.LongType)
            .add("amount", DataTypes.LongType)
            .add("paid_at", DataTypes.LongType)
            .add("remote_type", DataTypes.StringType)
            .add("timestamp", DataTypes.TimestampType);
    private static final StructType SCHEMA_2 = new StructType()
            .add("id", DataTypes.LongType)
            .add("invoice_id", DataTypes.LongType)
            .add("invoiceable_id", DataTypes.LongType)
            .add("invoiceable_type", DataTypes.StringType)
            .add("timestamp", DataTypes.TimestampType);
    private static final StructType SCHEMA_3 = new StructType()
            .add("id", DataTypes.LongType)
            .add("service_fee", DataTypes.LongType)
            .add("uniq_code", DataTypes.LongType)
            .add("timestamp", DataTypes.TimestampType);

    private final String bootstrapServers;
    private final String output;

    public SampleSparkStructureStreamerJob() {
        this(DEFAULT_BOOTSTRAP_SERVERS, null);
    }

    /**
     * @param bootstrapServers Kafka bootstrap servers.
     * @param output           ORC output path, or <code>null</code> to write to the console.
     */
    public SampleSparkStructureStreamerJob(String bootstrapServers, String output) {
        this.bootstrapServers = bootstrapServers;
        this.output = output;
    }

    @Override
    public void execute(SparkSession spark) throws Exception {
        Dataset<Row> result = join(readKafka(spark, TOPIC_1), readKafka(spark, TOPIC_2), readKafka(spark, TOPIC_3));
        DataStreamWriter<Row> writer = result.writeStream().outputMode(OutputMode.Append());
        if (output == null) {
            writer = writer.format("console");
        } else {
            writer = writer.format("orc").option("path", output).option("checkpointLocation", output + "_checkpoint");
        }
        StreamingQuery query = writer.start();
        query.awaitTermination();
    }

    /**
     * Method used to turn the three raw streams (one string column <code>value</code>, like Kafka's value
     * cast to string) into the joined result.
     */
    public Dataset<Row> join(Dataset<Row> raw1, Dataset<Row> raw2, Dataset<Row> raw3) {
        Dataset<Row> dataset1 = parse(raw1, SCHEMA_1).as("rt")
                .withWatermark("timestamp", "10 seconds")
                .dropDuplicates(new String[]{"id", "timestamp"});
        Dataset<Row> dataset2 = parse(raw2, SCHEMA_2).as("pim")
                .withWatermark("timestamp", "10 seconds")
                .dropDuplicates(new String[]{"id", "timestamp"});
        Dataset<Row> dataset3 = parse(raw3, SCHEMA_3).as("pi")
                .withWatermark("timestamp", "10 seconds")
                .dropDuplicates(new String[]{"id", "timestamp"});
        /*
         * select rt.*, pim.invoice_id, pi.service_fee, pi.uniq_code
         * from remote_transactions rt
         * inner join payment_invoiceable_mappers pim
         *   on pim.invoiceable_id = rt.id AND
         *     pim.invoiceable_type = 'Remote::Transaction' AND
         *     rt.timestamp >= pim.timestamp - interval 10 seconds AND
         *     rt.timestamp <= pim.timestamp + interval 3 weeks
         * inner join payment_invoices pi
         *   on pi.id = pim.invoice_id AND
         *     pi.timestamp >= pim.timestamp - interval 10 seconds AND
         *     pi.timestamp <= pim.timestamp + interval 3 weeks
         */
        Dataset<Row> result = dataset1
                .join(dataset2, expr("pim.invoiceable_id = rt.id AND " +
                        "pim.invoiceable_type = 'Remote::Transaction' AND " +
                        "rt.timestamp >= pim.timestamp - interval 10 seconds AND " +
                        "rt.timestamp <= pim.timestamp + interval 3 weeks"))
                .join(dataset3, expr("pi.id = pim.invoice_id AND " +
                        "pi.timestamp >= pim.timestamp - interval 10 seconds AND " +
                        "pi.timestamp <= pim.timestamp + interval 3 weeks"))
                .select(column("rt.*"), column("pim.invoice_id"), column("pi.service_fee"), column("pi.uniq_code"))
                .drop(column("rt.timestamp"));
        return result;
    }

    private Dataset<Row> readKafka(SparkSession spark, String topic) {
        return spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", bootstrapServers)
                .option("subscribe", topic)
                .load()
                .select(column("value").cast(DataTypes.StringType));
    }

    private Dataset<Row> parse(Dataset<Row> raw, StructType schema) {
        return raw
                .flatMap((FlatMapFunction<Row, String>) row -> toRecords(row.getAs("value")), Encoders.STRING())
                .select(from_json(column("value"), schema).as("data"))
                .select(column("data.*"));
    }

    /**
     * Method used to turn one Debezium message into the record to keep: none for a tombstone (no value, or
     * no schema or payload) and for a delete, one for a read, create or update.
     *
     * @param value The message value.
     * @return Iterator with the record as json, or empty.
     * @throws RuntimeException for any other operation, with the record in the message.
     */
    static Iterator<String> toRecords(String value) {
        if (value == null || value.isEmpty()) {
            return Collections.emptyIterator();
        }
        JsonNode message = JsonUtil.toJsonNode(value);
        JsonNode payload = message.get("payload");
        if (isNull(message.get("schema")) || isNull(payload)) {
            return Collections.emptyIterator();
        }
        String operation = payload.path("op").asText();
        if (operation.equalsIgnoreCase("d")) {
            return Collections.emptyIterator();
        }
        if (operation.equalsIgnoreCase("r") || operation.equalsIgnoreCase("c") ||
                operation.equalsIgnoreCase("u")) {
            JsonNode body = payload.get("after");
            ((ObjectNode) body).put("timestamp", payload.get("ts_ms").asLong() / 1000L);
            return Collections.singletonList(body.toString()).iterator();
        }

        throw new RuntimeException(String.format("Unsupported operation type '%s'! Record: %s", operation, value));
    }

    private static boolean isNull(JsonNode node) {
        return node == null || node.isNull();
    }
}
