package com.consumer.Kafka_consumer_starship_app.listener;

import com.consumer.Kafka_consumer_starship_app.dto.StarshipEventPayload;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

/**
 * Service listening to incoming Kafka events related to Starship creation.
 * Processes the StarshipEventPayload messages from the Nexus Galactic Fleet API.
 */
@Slf4j
@Service
public class StarshipEventListener {

    /**
     * Consumes the starship events and processes them.
     * Includes error handling for messages that couldn't be correctly parsed by the ErrorHandlingDeserializer.
     * 
     * @param payload The StarshipEventPayload published by the producer.
     */
    @KafkaListener(
            topics = "starship-events",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeStarshipEvent(StarshipEventPayload payload) {
        if (payload == null) {
            log.warn("Received a null payload. This is likely a message that failed deserialization due to poison pill.");
            return;
        }

        log.info("Incoming Starship Event Received -> Registry Number: {}, Name: {}",
                payload.getRegistryNumber(),
                payload.getName()
        );
        
        // Example logic on how to process the nested dynamic map
        // log.debug("Full starship specs: {}", payload.getStarshipData());
    }
}
