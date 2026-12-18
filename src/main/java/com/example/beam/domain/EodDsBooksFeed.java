package com.example.beam.domain;

import java.io.Serializable;
import java.util.List;

/**
 * Root value object for a feed document - shared envelope shape for every
 * feedId we've seen (EOD_DS_BOOKS, PALACE_PNL_BOOKS, ...).
 */
public record EodDsBooksFeed(
        String id,
        String feedId,
        String legalEntity,
        List<FeedDataset> feedDatasets
) implements Serializable {
}
