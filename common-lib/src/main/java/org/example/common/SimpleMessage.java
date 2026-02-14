package org.example.common;

import java.io.Serializable;

/**
 * Модель сообщения.
 */
public final class SimpleMessage implements Serializable {
    private String sender;
    private String text;

    public SimpleMessage() {}

    public SimpleMessage(String sender, String text) {
        this.sender = sender;
        this.text = text;
    }

    public String getSender() {
        return sender;
    }

    public void setSender(String sender) {
        this.sender = sender;
    }

    public String getText() {
        return text;
    }

    public void setText(String text) {
        this.text = text;
    }

    @Override
    public String toString() {
        return "[%s]: %s".formatted(this.getSender(), this.getText());
    }
}
