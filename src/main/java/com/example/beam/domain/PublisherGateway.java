package com.example.beam.domain;

import java.io.Serializable;

public record PublisherGateway(
        String activeDirectoryGroupName,
        String publisherGatewayCode,
        String publisherGatewayUri,
        String applicationCode,
        String publisherGatewayDescription,
        String gatewayUri,
        String dataFormat,
        String publisherGatewayType,
        String publisherGatewayStatus
) implements Serializable {
}
