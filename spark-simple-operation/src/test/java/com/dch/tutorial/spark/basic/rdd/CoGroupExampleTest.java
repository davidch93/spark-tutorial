package com.dch.tutorial.spark.basic.rdd;

import com.dch.tutorial.spark.SparkTestBase;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CoGroupExampleTest extends SparkTestBase {

    @Test
    void runsExample() {
        assertEquals("[(index.html,([1.2.3.4, 1.3.3.1],[Home, Welcome])), (about.html,([3.4.5.6],[About, About2]))]", CoGroupExample.run(context));
    }
}
