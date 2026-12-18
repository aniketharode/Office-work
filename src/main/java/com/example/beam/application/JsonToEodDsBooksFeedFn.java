package com.example.beam.application;

import com.example.beam.domain.EodDsBooksFeed;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.beam.sdk.transforms.DoFn;

import java.io.IOException;

/**
 * Parses one raw JSON document into the EodDsBooksFeed value object.
 * ObjectMapper is not serializable, so each worker builds its own in @Setup
 * rather than it being a constructor-injected field.
 */
public class JsonToEodDsBooksFeedFn extends DoFn<String, EodDsBooksFeed> {

    private transient ObjectMapper objectMapper;

    @Setup
    public void setup() {
        objectMapper = new ObjectMapper();
    }

    @ProcessElement
    public void processElement(@Element String json, OutputReceiver<EodDsBooksFeed> out) throws IOException {
        out.output(objectMapper.readValue(json, EodDsBooksFeed.class));
    }
}
