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
     * Reads the users from the text file and appends them to the ORC output. Blank lines are skipped; any other
     * line that is not {@code id,name,email} stops the job with a message that shows the line.
     */
    static void run(SparkSession sparkSession, String input, String output) {
        JavaRDD<User> users = sparkSession.read().textFile(input).javaRDD()
                .filter((Function<String, Boolean>) line -> !line.isBlank())
                .map((Function<String, User>) CreateOrcFromHdfsExample::parseUser);

        Dataset<Row> dataset = sparkSession.createDataFrame(users, User.class);
        dataset.write().mode(SaveMode.Append).format("orc").save(output);
    }

    /**
     * Parses an {@code id,name,email} line.
     *
     * @throws IllegalArgumentException with the line and what is wrong with it
     */
    static User parseUser(String line) {
        String[] parts = line.split(",", -1);
        if (parts.length != 3) {
            throw new IllegalArgumentException("Bad line [" + line + "]: expected 3 fields (id,name,email) but found "
                    + parts.length);
        }
        String[] names = {"id", "name", "email"};
        for (int i = 0; i < parts.length; i++) {
            if (parts[i].isBlank()) {
                throw new IllegalArgumentException("Bad line [" + line + "]: " + names[i] + " is empty");
            }
        }
        long id;
        try {
            id = Long.parseLong(parts[0].trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Bad line [" + line + "]: id [" + parts[0].trim()
                    + "] is not a whole number that fits in a long");
        }
        User user = new User();
        user.setId(id);
        user.setName(parts[1].trim());
        user.setEmail(parts[2].trim());
        return user;
    }
}
