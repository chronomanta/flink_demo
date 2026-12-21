package pl.demo.flink.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;

public record ProcessedSensorEvent(
        @JsonProperty("sensor_id") String sensorId,
        @JsonProperty("building_id") String buildingId,
        @JsonProperty("room_id") String roomId,
        @JsonProperty("timestamp") String timestamp,
        @JsonProperty("temperature") double temperature,
        @JsonProperty("humidity") double humidity,
        @JsonProperty("pressure") double pressure,
        @JsonProperty("average_temperature") double averageTemperature,
        @JsonProperty("anomaly") boolean anomaly,
        @JsonProperty("anomaly_description") String anomalyDescription
) implements Serializable {}
