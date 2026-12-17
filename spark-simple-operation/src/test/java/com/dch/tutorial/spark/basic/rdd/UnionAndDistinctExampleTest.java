package com.dch.tutorial.spark.basic.rdd;

import com.dch.tutorial.spark.SparkTestBase;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class UnionAndDistinctExampleTest extends SparkTestBase {

    @Test
    void runsExample() {
        assertEquals(List.of("[0, 5, 3, 0, 8, 9, 3]", "[0, 3, 5]"), UnionAndDistinctExample.run(context));
    }
}
