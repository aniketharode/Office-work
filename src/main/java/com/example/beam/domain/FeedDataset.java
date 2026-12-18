package com.example.beam.domain;

import java.io.Serializable;

public record FeedDataset(
        String id,
        String valueDate,
        String postingDate,
        Dataset dataset,
        String datasetId,
        String status,
        String legalEntity
) implements Serializable {
}
