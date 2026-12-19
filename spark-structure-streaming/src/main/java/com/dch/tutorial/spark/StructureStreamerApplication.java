package com.dch.tutorial.spark;

import com.dch.tutorial.spark.job.SparkStructureStreamerJob;
import com.dch.tutorial.spark.job.impl.SampleSparkStructureStreamerJob;
import org.apache.spark.sql.SparkSession;

/**
 * Spark structure streaming application.
 *
 * @author David.Christianto
 */
public class StructureStreamerApplication {

    /**
     * @param args optional: the Kafka bootstrap servers, then an output path for ORC files.
     *             Without arguments the job reads localhost:9092 and writes to the console.
     */
    public static void main(String... args) throws Exception {
        SparkSession.Builder builder = SparkSession.builder().appName("spark_structure_streamer_job");
        // spark-submit --master arrives as the spark.master property; run locally only when none is given.
        if (System.getProperty("spark.master") == null) {
            builder.master("local[1]");
        }
        SparkSession sparkSession = builder.getOrCreate();
        SparkStructureStreamerJob structureStreamerJob = args.length == 0
                ? new SampleSparkStructureStreamerJob()
                : new SampleSparkStructureStreamerJob(args[0], args.length > 1 ? args[1] : null);
        structureStreamerJob.execute(sparkSession);
    }
}
