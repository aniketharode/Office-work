package com.example.beam.domain;

import java.io.Serializable;
import java.util.Map;

public record Location(
        String uri,
        String blockUri,
        String gateway,
        String address,
        Map<String, Object> checksum,
        String checksumAddress,
        String dataVenueUri,
        String format,
        String transport,
        String modelType,
        String gcpProjectId,
        String dataIdentification
) implements Serializable {
}
