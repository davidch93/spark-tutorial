# Spark Tutorial
Tutorial project for Spark 4 (Scala 2.13) with Java 21. Apache Spark is a fast and general engine for large-scale data processing. Apache Spark has as its architectural foundation the resilient distributed dataset (RDD), a read-only multiset of data items distributed over a cluster of machines, that is maintained in a fault-tolerant way.

## Example Case
1. [Simple Operation](https://github.com/davidch93/spark-tutorial/tree/master/spark-simple-operation#simple-operation)<br/>
   Spark simple operation RDD Transformation and Action tutorial.
2. [Create ORC File from HDFS](https://github.com/davidch93/spark-tutorial/tree/master/spark-create-orc-from-hdfs#create-orc-file-from-hdfs)<br/>
   Spark create ORC file from HDFS tutorial. This tutorial using `spark-submit` command to execute project, so I build plugins executable jar and all depedendecies into one jar.
3. [Create ORC File from HBase](https://github.com/davidch93/spark-tutorial/tree/master/spark-create-orc-from-hbase#create-orc-file-from-hbase)<br/>
   Spark create ORC file from HBase tutorial. This tutorial using `spark-submit` command to execute project, so I build plugins executable jar and all depedendecies into one jar.
4. [Spark Structure Streaming](https://github.com/davidch93/spark-tutorial/tree/master/spark-structure-streaming#spark-structure-streaming)<br/>
   Spark Structure Streaming tutorial that stream data from Kafka, do some transformation, join data stream, and then write the result to output destination. For more detail about [Spark Structure Streaming](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html).

## Requirements
Java 21 and Maven. The versions of Java, Spark, Scala and HBase are set once, in the root `pom.xml`.

## Run an Example
Spark needs a few JVM options on Java 17+ when it is not started by `spark-submit`. Add them to the `java` command (they are the `spark.jvm.options` in the root `pom.xml`, which the tests use too):
```bash
$ mvn -q -pl spark-simple-operation -am package -DskipTests
$ mvn -q -pl spark-simple-operation dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt
$ java \
    --add-opens=java.base/java.lang=ALL-UNNAMED \
    --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
    --add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
    --add-opens=java.base/java.io=ALL-UNNAMED \
    --add-opens=java.base/java.net=ALL-UNNAMED \
    --add-opens=java.base/java.nio=ALL-UNNAMED \
    --add-opens=java.base/java.util=ALL-UNNAMED \
    --add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
    --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED \
    --add-opens=java.base/jdk.internal.ref=ALL-UNNAMED \
    --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
    --add-opens=java.base/sun.nio.cs=ALL-UNNAMED \
    --add-opens=java.base/sun.security.action=ALL-UNNAMED \
    --add-opens=java.base/sun.util.calendar=ALL-UNNAMED \
    -cp "spark-simple-operation/target/classes:$(cat /tmp/cp.txt)" \
    com.dch.tutorial.spark.basic.rdd.JoinExample
```
The two ORC modules build a jar with all dependencies except Spark (`provided`), so run them with `spark-submit`.

## Check
```bash
$ ./check
```
Builds all four modules and runs the tests in a Maven container on Java 21 (image pinned by digest, dependencies cached in the `tutorial-cache` volume). Needs Docker. The tests of `spark-simple-operation` run every example on a local Spark master and check its result. GitHub Actions runs the same command on pushes to `master` and on pull requests.
