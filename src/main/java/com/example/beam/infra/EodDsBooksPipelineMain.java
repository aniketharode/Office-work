package com.example.beam.infra;

import com.example.beam.application.EodDsBooksPipeline;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptionsFactory;

/**
 * Entry point: parses options, builds the Pipeline, delegates all flow
 * composition to the application layer, then runs it. Stays this small
 * no matter how many steps get added to EodDsBooksPipeline.
 */
public class EodDsBooksPipelineMain {

    public static void main(String[] args) {
        EodDsBooksPipelineOptions options = PipelineOptionsFactory
                .fromArgs(args)
                .withValidation()
                .as(EodDsBooksPipelineOptions.class);

        Pipeline pipeline = Pipeline.create(options);
        pipeline.apply("RunEodDsBooksPipeline", new EodDsBooksPipeline(options.getInputPath()));
        pipeline.run().waitUntilFinish();
    }
}
