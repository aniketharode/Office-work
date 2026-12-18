package com.example.beam.domain;

import java.io.Serializable;

public record DataIdentificationColumns(
        String snapshotContextColumnName,
        String datasetVersionColumnName,
        Object blockInformation // only ever observed as null; shape unknown
) implements Serializable {
}
