package com.dch.tutorial.spark;

import com.dch.tutorial.spark.util.SparkUtil;
import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

/**
 * Starts a Spark context on a local master for each test and stops it afterwards.
 */
public abstract class SparkTestBase {

    protected JavaSparkContext context;

    @BeforeEach
    void startSpark() {
        context = SparkUtil.createSparkContext("local", getClass().getSimpleName());
    }

    @AfterEach
    void stopSpark() {
        context.stop();
    }
}
