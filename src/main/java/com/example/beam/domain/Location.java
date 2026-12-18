package com.example.beam.domain;

import com.fasterxml.jackson.annotation.JsonAlias;

import java.io.Serializable;
import java.util.Map;

public record Location(
        String uri,
        String blockUri,
        String gateway,
        String address,
        @JsonAlias("checksum") Map<String, Object> checksums,
        String checksumAddress,
        String dataVenueUri,
        String format,
        String transport,
        String modelType,
        String gcpProjectId,
        DataIdentification dataIdentification
) implements Serializable {
}
