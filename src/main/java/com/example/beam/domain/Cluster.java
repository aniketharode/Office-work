package com.example.beam.domain;

import java.io.Serializable;

public record Cluster(
        String indexInCluster,
        String columnName,
        String columnValue
) implements Serializable {
}
