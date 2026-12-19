package com.dch.tutorial.spark;

import com.dch.tutorial.spark.model.User;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.function.Function;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;

/**
 * Example create ORC from HDFS file using Spark.
 *
 * @author David.Christianto
 */
public class CreateOrcFromHdfsExample {

    private static final String HDFS_PATH = "hdfs://localhost:54310";
    private static final String TEXT_FILE_PATH = HDFS_PATH + "/tmp/user.txt";
    private static final String ORC_WAREHOUSE_PATH = HDFS_PATH + "/user/hive/warehouse/";

    /**
     * @param args optional: the text file path, then the ORC output path. Without arguments the HDFS defaults are used.
     */
    public static void main(String... args) {
        String input = args.length > 0 ? args[0] : TEXT_FILE_PATH;
        String output = args.length > 1 ? args[1] : ORC_WAREHOUSE_PATH + "user_orc";
        SparkSession.Builder builder = SparkSession.builder().appName("CreateOrcFromHdfsExample");
        // spark-submit --master arrives as the spark.master property; run locally only when none is given.
        if (System.getProperty("spark.master") == null) {
            builder.master("local");
        }
        SparkSession sparkSession = builder.getOrCreate();
        run(sparkSession, input, output);
    }

    /**
     * Reads the users from the text file and appends them to the ORC output.
     */
    static void run(SparkSession sparkSession, String input, String output) {
        JavaRDD<User> users = sparkSession.read().textFile(input).javaRDD()
                .map((Function<String, User>) line -> {
                    String[] parts = line.split(",");
                    User user = new User();
                    user.setId(Long.parseLong(parts[0].trim()));
                    user.setName(parts[1].trim());
                    user.setEmail(parts[2].trim());
                    return user;
                });

        Dataset<Row> dataset = sparkSession.createDataFrame(users, User.class);
        dataset.write().mode(SaveMode.Append).format("orc").save(output);
    }
}
