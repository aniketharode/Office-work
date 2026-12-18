package com.example.beam.domain;

import java.io.Serializable;

public record DataIdentification(
        DataIdentificationColumns dataIdentificationColumns,
        QueryOptimisationParams queryOptimisationParams
) implements Serializable {
}
