package com.example.beam.domain;

import java.io.Serializable;
import java.util.List;

public record Block(
        String uri,
        String label,
        Integer version,
        List<Location> locations,
        List<BlockAttribute> blockAttributes,
        Object blockAnnotations, // only ever observed as null; shape unknown
        String blockType
) implements Serializable {
}
