package com.example.beam.domain;

import java.io.Serializable;

public record Partition(
        String indexInPartition,
        String columnName,
        String columnValue
) implements Serializable {
}
