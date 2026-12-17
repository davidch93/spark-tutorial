package com.dch.tutorial.spark.basic.actions;

import com.dch.tutorial.spark.SparkTestBase;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CountExampleTest extends SparkTestBase {

    @Test
    void runsExample() {
        assertEquals(6L, CountExample.run(context));
    }
}
