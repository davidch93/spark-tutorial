package com.dch.tutorial.spark.basic.rdd;

import com.dch.tutorial.spark.SparkTestBase;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class MapAndFilterExampleTest extends SparkTestBase {

    @Test
    void runsExample() {
        assertEquals(List.of("[1, 4, 9]", "[2]", "[1, 2, 3, 2, 4, 6, 3, 6, 9]", "[1, 9]"), MapAndFilterExample.run(context));
    }
}
