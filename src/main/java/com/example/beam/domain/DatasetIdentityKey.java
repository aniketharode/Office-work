package com.example.beam.domain;

import java.io.Serializable;

public record DatasetIdentityKey(
        String valueDate,
        String postingDate,
        String id
) implements Serializable {
}
