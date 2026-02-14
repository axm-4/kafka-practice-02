package org.example.common;

import com.fasterxml.jackson.core.type.TypeReference;

import java.util.Set;

public class StringSetDeserializer extends CommonJsonDeserializer<Set<String>> {
    public StringSetDeserializer() {
        super(new TypeReference<>() {});
    }
}
