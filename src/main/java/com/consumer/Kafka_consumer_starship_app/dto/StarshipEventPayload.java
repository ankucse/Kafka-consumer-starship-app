package com.consumer.Kafka_consumer_starship_app.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * Data Transfer Object representing the payload of a Starship creation event.
 * Contains both top-level identity fields and a complex map for procedural generation data.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class StarshipEventPayload {

    private String id;
    private String registryNumber;
    private String name;
    private String faction;
    private String shipClass;

    /**
     * A flexible map to hold the 100+ procedurally generated nested fields 
     * (e.g., Engine Specs, Weaponry, Life Support).
     */
    private Map<String, Object> starshipData;
}
