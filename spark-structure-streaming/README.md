# Spark Structure Streaming
Spark Structure Streaming tutorial that stream data from Kafka, do some transformation, join data stream, and then write the result to output destination. For more detail about [Spark Structure Streaming](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html).

Requires Spark 4 on Java 21. Run it with `spark-submit`, or with the JVM options in the root README.

## Arguments
```bash
$ spark/bin/spark-submit ${name}.jar [kafka-bootstrap-servers [orc-output-path]]
```
Both are optional. Without arguments the job reads from `localhost:9092` and prints to the console. With an output path it writes ORC files there (checkpoint in `<output-path>_checkpoint`).

Deletes (`"op": "d"`) and tombstones (messages without a value) are skipped. Any other unknown operation fails the query, with the record in the message.
