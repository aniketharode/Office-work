package com.example.beam.application;

import com.example.beam.domain.EodDsBooksFeed;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.beam.sdk.transforms.DoFn;

import java.io.IOException;

/**
 * Parses one raw JSON document containing a top-level array of feeds (as
 * dm_pnl.json is shaped) and emits one EodDsBooksFeed per array element.
 * ObjectMapper is not serializable, so each worker builds its own in @Setup
 * rather than it being a constructor-injected field.
 */
public class JsonArrayToEodDsBooksFeedFn extends DoFn<String, EodDsBooksFeed> {

    private transient ObjectMapper objectMapper;

    @Setup
    public void setup() {
        objectMapper = new ObjectMapper();
    }

    @ProcessElement
    public void processElement(@Element String json, OutputReceiver<EodDsBooksFeed> out) throws IOException {
        EodDsBooksFeed[] feeds = objectMapper.readValue(json, EodDsBooksFeed[].class);
        for (EodDsBooksFeed feed : feeds) {
            out.output(feed);
        }
    }
}
