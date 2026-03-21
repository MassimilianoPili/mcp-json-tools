package io.github.massimilianopili.mcp.json;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.PathNotFoundException;
import io.github.massimilianopili.ai.reactive.annotation.ReactiveTool;
import org.springframework.ai.tool.annotation.ToolParam;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.*;

@Service
@ConditionalOnProperty(name = "mcp.json.enabled", havingValue = "true")
public class JsonTools {

    private final ObjectMapper mapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    private final YAMLMapper yamlMapper = new YAMLMapper();

    @ReactiveTool(name = "json_query",
          description = "Executes a JSONPath query against JSON data. Supports expressions like '$.store.book[?(@.price < 10)]', '$.data[*].name', '$..author'")
    public Mono<Map<String, Object>> query(
            @ToolParam(description = "JSON string to query") String json,
            @ToolParam(description = "JSONPath expression (e.g. '$.data[0].name', '$..id')") String path) {
        return Mono.fromCallable(() -> {
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("path", path);
            try {
                Object match = JsonPath.read(json, path);
                result.put("result", match);
                if (match instanceof List<?> list) {
                    result.put("matchCount", list.size());
                } else {
                    result.put("matchCount", 1);
                }
            } catch (PathNotFoundException e) {
                result.put("result", null);
                result.put("matchCount", 0);
                result.put("info", "Path not found: " + path);
            }
            return result;
        }).subscribeOn(Schedulers.boundedElastic())
                .onErrorResume(e -> errorMono("JSONPath query failed: " + e.getMessage()));
    }

    @ReactiveTool(name = "json_validate",
          description = "Validates if a string is valid JSON and returns structure info (type, key count, array length)")
    public Mono<Map<String, Object>> validate(
            @ToolParam(description = "String to validate as JSON") String json) {
        return Mono.fromCallable(() -> {
            Map<String, Object> result = new LinkedHashMap<>();
            try {
                JsonNode node = mapper.readTree(json);
                result.put("valid", true);
                result.put("type", node.getNodeType().name().toLowerCase());
                if (node.isObject()) {
                    result.put("keyCount", node.size());
                    List<String> keys = new ArrayList<>();
                    node.fieldNames().forEachRemaining(keys::add);
                    result.put("keys", keys);
                } else if (node.isArray()) {
                    result.put("elementCount", node.size());
                }
                result.put("prettySize", mapper.writeValueAsString(node).length());
            } catch (Exception e) {
                result.put("valid", false);
                result.put("error", e.getMessage());
            }
            return result;
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @ReactiveTool(name = "json_diff",
          description = "Compares two JSON documents and returns the differences (added, removed, changed keys)")
    public Mono<Map<String, Object>> diff(
            @ToolParam(description = "First JSON document") String json1,
            @ToolParam(description = "Second JSON document") String json2) {
        return Mono.fromCallable(() -> {
            JsonNode node1 = mapper.readTree(json1);
            JsonNode node2 = mapper.readTree(json2);
            List<Map<String, Object>> diffs = new ArrayList<>();
            computeDiff("$", node1, node2, diffs);

            Map<String, Object> result = new LinkedHashMap<>();
            result.put("identical", diffs.isEmpty());
            result.put("diffCount", diffs.size());
            result.put("diffs", diffs);
            return result;
        }).subscribeOn(Schedulers.boundedElastic())
                .onErrorResume(e -> errorMono("JSON diff failed: " + e.getMessage()));
    }

    @ReactiveTool(name = "json_merge",
          description = "Deep-merges two JSON objects. Keys from the second document override the first where they conflict.")
    public Mono<Map<String, Object>> merge(
            @ToolParam(description = "Base JSON object") String base,
            @ToolParam(description = "JSON object to merge into base") String overlay) {
        return Mono.fromCallable(() -> {
            JsonNode baseNode = mapper.readTree(base);
            JsonNode overlayNode = mapper.readTree(overlay);

            if (!baseNode.isObject() || !overlayNode.isObject()) {
                Map<String, Object> err = new LinkedHashMap<>();
                err.put("error", "Both inputs must be JSON objects for merge");
                return err;
            }

            JsonNode merged = deepMerge((ObjectNode) baseNode.deepCopy(), (ObjectNode) overlayNode);
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("merged", mapper.convertValue(merged, Map.class));
            return result;
        }).subscribeOn(Schedulers.boundedElastic())
                .onErrorResume(e -> errorMono("JSON merge failed: " + e.getMessage()));
    }

    @ReactiveTool(name = "json_to_yaml",
          description = "Converts a JSON document to YAML format")
    public Mono<Map<String, Object>> toYaml(
            @ToolParam(description = "JSON string to convert") String json) {
        return Mono.fromCallable(() -> {
            Object obj = mapper.readValue(json, Object.class);
            String yaml = yamlMapper.writeValueAsString(obj);
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("yaml", yaml);
            result.put("lines", yaml.split("\n").length);
            return result;
        }).subscribeOn(Schedulers.boundedElastic())
                .onErrorResume(e -> errorMono("JSON to YAML failed: " + e.getMessage()));
    }

    @ReactiveTool(name = "yaml_to_json",
          description = "Converts a YAML document to JSON format")
    public Mono<Map<String, Object>> fromYaml(
            @ToolParam(description = "YAML string to convert") String yaml) {
        return Mono.fromCallable(() -> {
            Object obj = yamlMapper.readValue(yaml, Object.class);
            String json = mapper.writeValueAsString(obj);
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("json", json);
            result.put("size", json.length());
            return result;
        }).subscribeOn(Schedulers.boundedElastic())
                .onErrorResume(e -> errorMono("YAML to JSON failed: " + e.getMessage()));
    }

    @ReactiveTool(name = "json_flatten",
          description = "Flattens a nested JSON object into dot-notation keys (e.g. {'a': {'b': 1}} becomes {'a.b': 1})")
    public Mono<Map<String, Object>> flatten(
            @ToolParam(description = "JSON string to flatten") String json) {
        return Mono.fromCallable(() -> {
            JsonNode node = mapper.readTree(json);
            Map<String, Object> flat = new LinkedHashMap<>();
            flattenNode("", node, flat);

            Map<String, Object> result = new LinkedHashMap<>();
            result.put("keyCount", flat.size());
            result.put("flattened", flat);
            return result;
        }).subscribeOn(Schedulers.boundedElastic())
                .onErrorResume(e -> errorMono("JSON flatten failed: " + e.getMessage()));
    }

    @ReactiveTool(name = "json_format",
          description = "Pretty-prints or minifies a JSON document")
    public Mono<Map<String, Object>> format(
            @ToolParam(description = "JSON string to format") String json,
            @ToolParam(description = "Format mode: pretty or minify (default: pretty)", required = false) String mode) {
        return Mono.fromCallable(() -> {
            JsonNode node = mapper.readTree(json);
            boolean minify = "minify".equalsIgnoreCase(mode) || "compact".equalsIgnoreCase(mode);
            String formatted = minify ?
                    mapper.writer().withoutFeatures(SerializationFeature.INDENT_OUTPUT).writeValueAsString(node) :
                    mapper.writerWithDefaultPrettyPrinter().writeValueAsString(node);

            Map<String, Object> result = new LinkedHashMap<>();
            result.put("formatted", formatted);
            result.put("mode", minify ? "minified" : "pretty");
            result.put("size", formatted.length());
            return result;
        }).subscribeOn(Schedulers.boundedElastic())
                .onErrorResume(e -> errorMono("JSON format failed: " + e.getMessage()));
    }

    // --- helpers ---

    private void computeDiff(String path, JsonNode n1, JsonNode n2, List<Map<String, Object>> diffs) {
        if (n1.equals(n2)) return;

        if (n1.isObject() && n2.isObject()) {
            Set<String> allKeys = new LinkedHashSet<>();
            n1.fieldNames().forEachRemaining(allKeys::add);
            n2.fieldNames().forEachRemaining(allKeys::add);
            for (String key : allKeys) {
                String childPath = path + "." + key;
                if (!n1.has(key)) {
                    diffs.add(Map.of("path", childPath, "type", "added", "value", n2.get(key).toString()));
                } else if (!n2.has(key)) {
                    diffs.add(Map.of("path", childPath, "type", "removed", "value", n1.get(key).toString()));
                } else {
                    computeDiff(childPath, n1.get(key), n2.get(key), diffs);
                }
            }
        } else if (n1.isArray() && n2.isArray()) {
            int maxLen = Math.max(n1.size(), n2.size());
            for (int i = 0; i < maxLen; i++) {
                String childPath = path + "[" + i + "]";
                if (i >= n1.size()) {
                    diffs.add(Map.of("path", childPath, "type", "added", "value", n2.get(i).toString()));
                } else if (i >= n2.size()) {
                    diffs.add(Map.of("path", childPath, "type", "removed", "value", n1.get(i).toString()));
                } else {
                    computeDiff(childPath, n1.get(i), n2.get(i), diffs);
                }
            }
        } else {
            diffs.add(Map.of("path", path, "type", "changed", "from", n1.toString(), "to", n2.toString()));
        }
    }

    @SuppressWarnings("unchecked")
    private JsonNode deepMerge(ObjectNode base, ObjectNode overlay) {
        Iterator<String> fieldNames = overlay.fieldNames();
        while (fieldNames.hasNext()) {
            String key = fieldNames.next();
            JsonNode overlayValue = overlay.get(key);
            if (base.has(key) && base.get(key).isObject() && overlayValue.isObject()) {
                deepMerge((ObjectNode) base.get(key), (ObjectNode) overlayValue);
            } else {
                base.set(key, overlayValue);
            }
        }
        return base;
    }

    private void flattenNode(String prefix, JsonNode node, Map<String, Object> result) {
        if (node.isObject()) {
            node.fields().forEachRemaining(entry -> {
                String key = prefix.isEmpty() ? entry.getKey() : prefix + "." + entry.getKey();
                flattenNode(key, entry.getValue(), result);
            });
        } else if (node.isArray()) {
            for (int i = 0; i < node.size(); i++) {
                flattenNode(prefix + "[" + i + "]", node.get(i), result);
            }
        } else if (node.isTextual()) {
            result.put(prefix, node.asText());
        } else if (node.isNumber()) {
            result.put(prefix, node.numberValue());
        } else if (node.isBoolean()) {
            result.put(prefix, node.asBoolean());
        } else if (node.isNull()) {
            result.put(prefix, null);
        }
    }

    private Mono<Map<String, Object>> errorMono(String message) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("error", message);
        return Mono.just(m);
    }
}
