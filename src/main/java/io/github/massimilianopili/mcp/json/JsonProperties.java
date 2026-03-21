package io.github.massimilianopili.mcp.json;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "mcp.json")
public class JsonProperties {

    private boolean enabled = false;
    private long maxSize = 10 * 1024 * 1024; // 10 MB

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }

    public long getMaxSize() { return maxSize; }
    public void setMaxSize(long maxSize) { this.maxSize = maxSize; }
}
