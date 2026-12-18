package com.example.beam.domain;

import java.io.Serializable;
import java.util.List;

public record Dataset(
        DatasetIdentityKey datasetIdentityKey,
        List<PublisherGateway> publisherGateways,
        List<Block> blocks,
        String eventDateTime,
        String eventId
) implements Serializable {
}
