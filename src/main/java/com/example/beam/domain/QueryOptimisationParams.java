package com.example.beam.domain;

import java.io.Serializable;
import java.util.List;

public record QueryOptimisationParams(
        List<Partition> partitions,
        List<Cluster> clusters
) implements Serializable {
}
