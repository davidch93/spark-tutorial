package com.dch.tutorial.spark.basic.rdd;

import com.dch.tutorial.spark.SparkTestBase;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ReduceAndGroupByKeyExampleTest extends SparkTestBase {

    @Test
    void runsExample() {
        assertEquals(List.of("[(dog,5), (cat,3)]", "[(dog,[5]), (cat,[1, 3])]"), ReduceAndGroupByKeyExample.run(context));
    }
}
