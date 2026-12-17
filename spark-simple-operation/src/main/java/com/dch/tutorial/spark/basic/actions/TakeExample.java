package com.dch.tutorial.spark.basic.actions;

import com.dch.tutorial.spark.util.SparkUtil;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Spark with Take actions.
 *
 * @author David.Christianto
 */
public class TakeExample {

    private static final Logger logger = LoggerFactory.getLogger(TakeExample.class);

    /**
     * Take value from {@link JavaRDD} with numberOfTake.
     * <p>
     * Take the first num elements of the RDD. This currently scans the partitions
     * *one by one*, so it will be slow if a lot of partitions are required. In that
     * case, use collect() to get the whole RDD instead.
     * </p>
     *
     * @param numbersRDD   {@link JavaRDD}
     * @param numberOfTake Number of records to be take.
     */
    private String take(JavaRDD<Integer> numbersRDD, int numberOfTake) {
        List<Integer> numbersList = numbersRDD.take(numberOfTake);
        String result = numbersList.stream().map(String::valueOf).collect(Collectors.joining(","));
        logger.info(String.format("================== Result take %d is: %s", numberOfTake, result));
        return result;
    }

    /**
     * Run the example on the given context.
     *
     * @param context {@link JavaSparkContext}
     * @return The result of each take, in order.
     */
    static List<String> run(JavaSparkContext context) {
        JavaRDD<Integer> numbersRDD = context.parallelize(Arrays.asList(8, 0, 5, 3, 10, 6));

        TakeExample takeExample = new TakeExample();
        return List.of(takeExample.take(numbersRDD, 3), takeExample.take(numbersRDD, 5));
    }

    public static void main(String... args) {
        run(SparkUtil.createSparkContext("local", "TakeExample"));
    }
}
