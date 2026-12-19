package com.dch.tutorial.spark;

import com.dch.tutorial.spark.hbase.HBaseClientOperations;
import com.dch.tutorial.spark.model.User;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

import java.io.IOException;
import java.util.List;

/**
 * Example create ORC from HBase file using Spark.
 *
 * @author David.Christianto
 */
public class CreateOrcFromHBaseExample {

    private static final String HDFS_PATH = "hdfs://localhost:54310";
    private static final String ORC_WAREHOUSE_PATH = HDFS_PATH + "/user/hive/warehouse/";

    /**
     * @param args optional: the ORC output path. Without arguments the HDFS default is used.
     */
    public static void main(String... args) throws IOException {
        String output = args.length > 0 ? args[0] : ORC_WAREHOUSE_PATH + "user_orc";
        // HBase
        HBaseClientOperations clientOperations = new HBaseClientOperations();
        clientOperations.createTable();
        clientOperations.put();
        List<User> users = clientOperations.findAll();
        clientOperations.deleteTable();

        // Spark
        SparkSession.Builder builder = SparkSession.builder().appName("CreateOrcFromHBaseExample");
        // spark-submit --master arrives as the spark.master property; run locally only when none is given.
        if (System.getProperty("spark.master") == null) {
            builder.master("local[1]");
        }
        SparkSession sparkSession = builder.getOrCreate();
        writeOrc(sparkSession, users, output);
    }

    /**
     * Appends the users to the ORC output.
     */
    static void writeOrc(SparkSession sparkSession, List<User> users, String output) {
        Dataset<Row> dataset = sparkSession.createDataFrame(users, User.class);
        dataset.write().mode(SaveMode.Append).format("orc").save(output);
    }
}
