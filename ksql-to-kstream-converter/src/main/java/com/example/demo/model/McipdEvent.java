package com.example.demo.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class McipdEvent {
    @JsonProperty("payload")
    private Payload payload;

    public Payload getPayload() {
        return payload;
    }

    public void setPayload(Payload payload) {
        this.payload = payload;
    }
}
