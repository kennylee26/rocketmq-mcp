package com.kennylee.rocketmqmcp;

public record ConnectionConfig(
        String name,
        String namesrvAddr,
        boolean readOnly,
        String accessKey,
        String secretKey
) {
    public boolean hasAcl() {
        return accessKey != null && !accessKey.isBlank()
                && secretKey != null && !secretKey.isBlank();
    }
}
