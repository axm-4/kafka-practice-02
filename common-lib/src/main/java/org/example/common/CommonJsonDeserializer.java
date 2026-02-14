package org.example.common;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;

import java.io.IOException;

public class CommonJsonDeserializer<T> implements Deserializer<T> {
    private final ObjectMapper objectMapper = new ObjectMapper();
    private Class<T> targetClass;
    private TypeReference<T> typeReference;

    public CommonJsonDeserializer(Class<T> targetClass) {
        this.targetClass = targetClass;
    }

    public CommonJsonDeserializer(TypeReference<T> typeReference) {
        this.typeReference = typeReference;
    }

    @Override
    public T deserialize(String topic, byte[] data) {
        if (data == null || data.length == 0) {
            return null;
        }
        try {
            if (typeReference != null) {
                return objectMapper.readValue(data, typeReference);
            }
            return objectMapper.readValue(data, targetClass);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
