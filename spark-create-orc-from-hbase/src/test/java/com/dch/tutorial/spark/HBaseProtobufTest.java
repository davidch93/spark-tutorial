package com.dch.tutorial.spark;

import org.apache.hadoop.hbase.protobuf.generated.ClusterIdProtos;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * hbase-protocol is generated against protobuf 2.5, and Spark does not ship protobuf-java, so the HBase ORC jar has
 * to. hbase-client's own code uses HBase's shaded protobuf; it is the unshaded hbase-protocol classes and the
 * RPC interfaces behind Admin that need com.google.protobuf at runtime. Without protobuf-java these tests fail.
 */
class HBaseProtobufTest {

    @Test
    void protobufRpcClassesAreOnTheClasspath() {
        assertDoesNotThrow(() -> Class.forName("com.google.protobuf.RpcChannel"));
        assertDoesNotThrow(() -> Class.forName("com.google.protobuf.BlockingRpcChannel"));
    }

    @Test
    void generatedProtobuf25MessageSurvivesARoundTrip() throws Exception {
        String id = UUID.randomUUID().toString();
        ClusterIdProtos.ClusterId message = ClusterIdProtos.ClusterId.newBuilder().setClusterId(id).build();

        ClusterIdProtos.ClusterId back = ClusterIdProtos.ClusterId.parseFrom(message.toByteArray());

        assertEquals(id, back.getClusterId());
    }
}
