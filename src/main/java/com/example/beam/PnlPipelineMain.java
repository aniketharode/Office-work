package com.example.beam;

import com.example.beam.application.ReadDmPnlFromGcs;
import com.example.beam.domain.EodDsBooksFeed;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;

/**
 * Entry point: parses options, builds the Pipeline, delegates all flow
 * composition to the application layer, then runs it. Stays this small
 * no matter how many steps get added downstream of the parsed feed.
 */
public class PnlPipelineMain {

    public static void main(String[] args) {
        PnlPipelineOptions options = PipelineOptionsFactory
                .fromArgs(args)
                .withValidation()
                .as(PnlPipelineOptions.class);

        Pipeline pipeline = Pipeline.create(options);

        PCollection<EodDsBooksFeed> feeds = pipeline.apply(new ReadDmPnlFromGcs(options.getInputPath()));
        feeds.apply("PrintFeed", ParDo.of(new PrintFeedFn()));


        pipeline.run().waitUntilFinish();
    }

    private static class PrintFeedFn extends DoFn<EodDsBooksFeed, Void> {
        @ProcessElement
        public void processElement(@Element EodDsBooksFeed feed) {
            System.out.println(feed);
        }
    }
}
