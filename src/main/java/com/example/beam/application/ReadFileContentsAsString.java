package com.example.beam.application;

import org.apache.beam.sdk.io.FileIO;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptor;

import java.io.IOException;

/**
 * Matches filePattern (a gs:// path in production, but any Beam-supported
 * filesystem works, including a plain local path for testing) and reads each
 * matched file fully into one String element. Shared by every feed-specific
 * reader so the file I/O concern stays in one place regardless of how many
 * JSON shapes end up needing their own parser.
 */
public class ReadFileContentsAsString extends PTransform<PBegin, PCollection<String>> {

    private final String filePattern;

    public ReadFileContentsAsString(String filePattern) {
        this.filePattern = filePattern;
    }

    @Override
    public PCollection<String> expand(PBegin input) {
        return input
                .apply("MatchFile", FileIO.match().filepattern(filePattern))
                .apply("ReadMatches", FileIO.readMatches())
                .apply("ReadFileContents", MapElements
                        .into(TypeDescriptor.of(String.class))
                        .via(ReadFileContentsAsString::readContents));
    }

    private static String readContents(FileIO.ReadableFile file) {
        try {
            return file.readFullyAsUTF8String();
        } catch (IOException e) {
            throw new RuntimeException("Failed to read file: " + file.getMetadata().resourceId(), e);
        }
    }
}
