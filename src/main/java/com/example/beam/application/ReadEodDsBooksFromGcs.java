package com.example.beam.application;

import com.example.beam.domain.EodDsBooksFeed;
import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptor;

import java.io.IOException;

/**
 * Reads the file(s) matching filePattern (a gs:// path in production, but any
 * Beam-supported filesystem works, including a plain local path for testing)
 * and parses each into an EodDsBooksFeed value object.
 */
public class ReadEodDsBooksFromGcs extends PTransform<PBegin, PCollection<EodDsBooksFeed>> {

    private final String filePattern;

    public ReadEodDsBooksFromGcs(String filePattern) {
        this.filePattern = filePattern;
    }

    @Override
    public PCollection<EodDsBooksFeed> expand(PBegin input) {
        return input
                .apply("MatchFile", FileIO.match().filepattern(filePattern))
                .apply("ReadMatches", FileIO.readMatches())
                .apply("ReadFileContents", MapElements
                        .into(TypeDescriptor.of(String.class))
                        .via(ReadEodDsBooksFromGcs::readContents))
                .apply("ParseJsonToFeed", ParDo.of(new JsonToEodDsBooksFeedFn()));
    }

    private static String readContents(FileIO.ReadableFile file) {
        try {
            return file.readFullyAsUTF8String();
        } catch (IOException e) {
            throw new RuntimeException("Failed to read file: " + file.getMetadata().resourceId(), e);
        }
    }
}
