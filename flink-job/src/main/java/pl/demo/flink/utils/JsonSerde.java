package pl.demo.flink.utils;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.SneakyThrows;import lombok.experimental.UtilityClass;

@UtilityClass
public class JsonSerde {
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);


    @SneakyThrows
    public static byte[] toBytes(final Object value) {
        return MAPPER.writeValueAsBytes(value);
    }

    @SneakyThrows
    public static <T> T fromString(final String rawJson, final Class<T> targetType) {
        return MAPPER.readValue(rawJson, targetType);
    }
}

