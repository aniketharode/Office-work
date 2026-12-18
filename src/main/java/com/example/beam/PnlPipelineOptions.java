package com.example.beam;

import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.Validation;

public interface PnlPipelineOptions extends PipelineOptions {

    @Description("Path to the PNL feed JSON file (top-level JSON array), e.g. gs://bucket/dm_pnl.json")
    @Validation.Required
    String getInputPath();

    void setInputPath(String inputPath);
}
