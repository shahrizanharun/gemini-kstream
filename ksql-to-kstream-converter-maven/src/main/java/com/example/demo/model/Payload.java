package com.example.demo.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class Payload {
    @JsonProperty("ID")
    private long id;
    @JsonProperty("INSERTTS")
    private long insertTs;
    @JsonProperty("USERID")
    private String userId;
    @JsonProperty("SOURCE")
    private String source;
    @JsonProperty("HTTPCODE")
    private int httpCode;
    @JsonProperty("EXTERNALIP")
    private String externalIp;
    @JsonProperty("MODULE")
    private String module;

    public long getId() {
        return id;
    }

    public void setId(long id) {
        this.id = id;
    }

    public long getInsertTs() {
        return insertTs;
    }

    public void setInsertTs(long insertTs) {
        this.insertTs = insertTs;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public int getHttpCode() {
        return httpCode;
    }

    public void setHttpCode(int httpCode) {
        this.httpCode = httpCode;
    }

    public String getExternalIp() {
        return externalIp;
    }

    public void setExternalIp(String externalIp) {
        this.externalIp = externalIp;
    }

    public String getModule() {
        return module;
    }

    public void setModule(String module) {
        this.module = module;
    }
}
