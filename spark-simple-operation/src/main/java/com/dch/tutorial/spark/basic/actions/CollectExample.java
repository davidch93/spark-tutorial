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
 * Spark with Collect action.
 *
 * @author David.Christianto
 */
public class CollectExample {

    private static final Logger logger = LoggerFactory.getLogger(CollectExample.class);

    /**
     * Collect value from {@link JavaRDD} to {@link List}.
     * <p>
     * Return an array that contains all of the elements in this RDD.
     * </p>
     *
     * @param numbersRDD {@link JavaRDD}
     */
    private String collect(JavaRDD<Integer> numbersRDD) {
        List<Integer> numbersList = numbersRDD.collect();
        String result = numbersList.stream().map(String::valueOf).collect(Collectors.joining(","));
        logger.info("================== Result: " + result);
        return result;
    }

    /**
     * Run the example on the given context.
     *
     * @param context {@link JavaSparkContext}
     * @return The collected values.
     */
    static String run(JavaSparkContext context) {
        JavaRDD<Integer> numbersRDD = context.parallelize(Arrays.asList(0, 5, 3));

        CollectExample collectExample = new CollectExample();
        return collectExample.collect(numbersRDD);
    }

    public static void main(String... args) {
        run(SparkUtil.createSparkContext("local", "CollectExample"));
    }
}
