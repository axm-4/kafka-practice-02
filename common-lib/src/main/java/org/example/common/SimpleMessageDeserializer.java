package org.example.common;

public class SimpleMessageDeserializer extends CommonJsonDeserializer<SimpleMessage> {
    public SimpleMessageDeserializer() {
        super(SimpleMessage.class);
    }
}
