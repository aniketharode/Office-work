package com.example.beam.infra;

import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.Validation;

public interface EodDsBooksPipelineOptions extends PipelineOptions {

    @Description("Path to the eod_ds_books feed JSON file, e.g. gs://bucket/reconstructed_eod_ds_books.json")
    @Validation.Required
    String getInputPath();

    void setInputPath(String inputPath);
}
