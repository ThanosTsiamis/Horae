package io.github.thanostsiamis.horae.ops.spring;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Configuration for the optional embedded ops dashboard. */
@ConfigurationProperties(prefix = "horae.ops")
public class HoraeOpsProperties {
    private boolean enabled = true;
    private String host = "127.0.0.1";
    private int port = 8088;
    private String token;

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }
    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }
    public int getPort() { return port; }
    public void setPort(int port) { this.port = port; }
    public String getToken() { return token; }
    public void setToken(String token) { this.token = token; }
}
