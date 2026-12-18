package com.example.beam.domain;

import java.io.Serializable;
import java.util.List;

/**
 * Root value object for a single reconstructed_eod_ds_books.json document.
 */
public record EodDsBooksFeed(
        String id,
        String feedId,
        String legalEntity,
        List<FeedDataset> feedDatasets
) implements Serializable {
}
