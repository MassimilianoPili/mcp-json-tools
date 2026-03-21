package io.github.massimilianopili.mcp.json;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Import;

@AutoConfiguration
@ConditionalOnProperty(name = "mcp.json.enabled", havingValue = "true")
@EnableConfigurationProperties(JsonProperties.class)
@Import(JsonTools.class)
public class JsonToolsAutoConfiguration {
}
