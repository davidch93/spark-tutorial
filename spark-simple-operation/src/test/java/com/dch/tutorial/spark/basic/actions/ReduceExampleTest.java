package com.dch.tutorial.spark.basic.actions;

import com.dch.tutorial.spark.SparkTestBase;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ReduceExampleTest extends SparkTestBase {

    @Test
    void runsExample() {
        assertEquals(32L, ReduceExample.run(context));
    }
}
