package com.dch.tutorial.spark.basic.rdd;

import com.dch.tutorial.spark.util.SparkUtil;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.api.java.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;

/**
 * Spark with Map, Filter and FlatMap.
 *
 * @author David.Christianto
 */
public class MapAndFilterExample {

    private static final Logger logger = LoggerFactory.getLogger(MapAndFilterExample.class);

    /**
     * Map value with {@link Function} n * n.
     * <p>
     * Return a new RDD by applying a function to all elements of this RDD.
     * </p>
     *
     * @param numbersRDD {@link JavaRDD}
     */
    private String map(JavaRDD<Integer> numbersRDD) {
        JavaRDD<Integer> squaresRDD = numbersRDD.map(n -> n * n);
        String result = squaresRDD.collect().toString();
        logger.info("================== Map Result: " + result);
        return result;
    }

    /**
     * Filter value with {@link Function} n % 2 == 0.
     * <p>
     * Return a new RDD containing only the elements that satisfy a predicate.
     * </p>
     *
     * @param numbersRDD {@link JavaRDD}
     */
    private String filter(JavaRDD<Integer> numbersRDD) {
        JavaRDD<Integer> evenRDD = numbersRDD.filter(n -> n % 2 == 0);
        String result = evenRDD.collect().toString();
        logger.info("================== Filter Result: " + result);
        return result;
    }

    /**
     * Map value with {@link FlatMapFunction} n, n * 2, n * 3.
     * <p>
     * Return a new RDD by first applying a function to all elements of this RDD,
     * and then flattening the results.
     * </p>
     *
     * @param numbersRDD {@link JavaRDD}
     */
    private String flatMap(JavaRDD<Integer> numbersRDD) {
        JavaRDD<Integer> multipliedRDD = numbersRDD.flatMap(n -> Arrays.asList(n, n * 2, n * 3).iterator());
        String result = multipliedRDD.collect().toString();
        logger.info("================== Flat Map Result: " + result);
        return result;
    }

    /**
     * Filter value with {@link Function} n % 2 != 0 then map value with {@link Function} n * n.
     *
     * @param numbersRDD {@link JavaRDD}
     */
    private String filterThenMap(JavaRDD<Integer> numbersRDD) {
        JavaRDD<Integer> resultRDD = numbersRDD.filter(n -> n % 2 != 0).map(n -> n * n);
        String result = resultRDD.collect().toString();
        logger.info("================== Result: " + result);
        return result;
    }

    /**
     * Run the example on the given context.
     *
     * @param context {@link JavaSparkContext}
     * @return The result of map, filter, flatMap and filterThenMap, in order.
     */
    static List<String> run(JavaSparkContext context) {
        JavaRDD<Integer> numbersRDD = context.parallelize(Arrays.asList(1, 2, 3));

        MapAndFilterExample mapAndFilterExample = new MapAndFilterExample();
        return List.of(
                mapAndFilterExample.map(numbersRDD),
                mapAndFilterExample.filter(numbersRDD),
                mapAndFilterExample.flatMap(numbersRDD),
                mapAndFilterExample.filterThenMap(numbersRDD));
    }

    public static void main(String... args) {
        run(SparkUtil.createSparkContext("local", "MapAndFilterExample"));
    }
}
