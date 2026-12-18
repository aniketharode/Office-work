package com.example.beam.application;

import com.example.beam.domain.EodDsBooksFeed;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;

/**
 * Reads the file(s) matching filePattern and parses each file's whole content
 * (a top-level JSON array of feeds, as dm_pnl.json is shaped) into one
 * EodDsBooksFeed value object per array element.
 */
public class ReadDmPnlFromGcs extends PTransform<PBegin, PCollection<EodDsBooksFeed>> {

    private final String filePattern;

    public ReadDmPnlFromGcs(String filePattern) {
        this.filePattern = filePattern;
    }

    @Override
    public PCollection<EodDsBooksFeed> expand(PBegin input) {
        return input
                .apply("ReadFileContents", new ReadFileContentsAsString(filePattern))
                .apply("ParseJsonArrayToFeeds", ParDo.of(new JsonArrayToEodDsBooksFeedFn()));
    }
}
