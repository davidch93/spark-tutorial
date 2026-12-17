package com.dch.tutorial.spark.basic.actions;

import com.dch.tutorial.spark.SparkTestBase;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CollectExampleTest extends SparkTestBase {

    @Test
    void runsExample() {
        assertEquals("0,5,3", CollectExample.run(context));
    }
}
