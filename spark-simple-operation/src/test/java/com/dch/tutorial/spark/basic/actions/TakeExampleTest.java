package com.dch.tutorial.spark.basic.actions;

import com.dch.tutorial.spark.SparkTestBase;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TakeExampleTest extends SparkTestBase {

    @Test
    void runsExample() {
        assertEquals(List.of("8,0,5", "8,0,5,3,10"), TakeExample.run(context));
    }
}
