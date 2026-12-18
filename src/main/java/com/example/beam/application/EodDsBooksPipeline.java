package com.example.beam.application;

import com.example.beam.domain.EodDsBooksFeed;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PDone;

/**
 * Composes the full eod_ds_books flow: read + parse, then (for now) print.
 * This is the one place new steps get chained in as requirements grow;
 * infra's main() stays a fixed bootstrap regardless of how this grows.
 */
public class EodDsBooksPipeline extends PTransform<PBegin, PDone> {

    private final String inputPath;

    public EodDsBooksPipeline(String inputPath) {
        this.inputPath = inputPath;
    }

    @Override
    public PDone expand(PBegin input) {
        PCollection<EodDsBooksFeed> feeds = input.apply(
                "ReadEodDsBooks", new ReadEodDsBooksFromGcs(inputPath));

        feeds.apply("PrintFeed", ParDo.of(new PrintFeedFn()));

        return PDone.in(feeds.getPipeline());
    }

    private static class PrintFeedFn extends DoFn<EodDsBooksFeed, Void> {
        @ProcessElement
        public void processElement(@Element EodDsBooksFeed feed) {
            System.out.println(feed);
        }
    }
}
