package com.example.beam.domain;

import java.io.Serializable;
import java.util.List;

public record BlockAttribute(
        String attributeNamespace,
        String code,
        List<String> values
) implements Serializable {
}
