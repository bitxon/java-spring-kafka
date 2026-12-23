package bitxon.spring.kafka.utils;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

class JsonSerializer<T> implements Serializer<T> {
    private final ObjectMapper jsonMapper;

    public JsonSerializer() {
        jsonMapper = JsonMapper.builder().build();
    }

    @Override
    public byte[] serialize(String topic, T data) {
        if (data == null) {
            return null;
        }
        if (data instanceof String string) { // assume String is already a Json
            return string.getBytes();
        }
        try {
            return jsonMapper.writeValueAsBytes(data);
        } catch (JacksonException exception) {
            throw new SerializationException(
                "Can't serialize data [%s] for topic [%s]".formatted(data, topic), exception);
        }

    }
}
