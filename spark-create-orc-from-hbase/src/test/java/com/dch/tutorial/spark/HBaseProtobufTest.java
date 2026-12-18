package com.dch.tutorial.spark;

import org.apache.hadoop.hbase.ClusterId;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * hbase-protocol is generated against protobuf 2.5. The client reads the cluster id from ZooKeeper with it
 * when it connects, so this checks the protobuf-java we ship still runs that generated code.
 */
class HBaseProtobufTest {

    @Test
    void clusterIdSurvivesAProtobufRoundTrip() throws org.apache.hadoop.hbase.exceptions.DeserializationException {
        String id = UUID.randomUUID().toString();

        ClusterId back = ClusterId.parseFrom(new ClusterId(id).toByteArray());

        assertEquals(id, back.toString());
    }
}
