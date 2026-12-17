package com.gojek.mc2pinot.pinot;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

public class DefaultPinotClient implements PinotClient {

    private static final Set<String> RESERVED_UPLOAD_HEADERS = Set.of("content-type");
    private static final Set<String> RESERVED_UPLOAD_FROM_URI_HEADERS = Set.of("content-type", "upload_type", "download_uri");
    private static final Set<String> RESERVED_UPLOAD_BY_METADATA_HEADERS =
            Set.of("content-type", "upload_type", "download_uri", "copy_segment_to_deep_store");

    private final String host;
    private final HttpClient httpClient;
    private final Map<String, String> customHeaders;

    public DefaultPinotClient(String host, HttpClient httpClient) {
        this(host, httpClient, Collections.emptyMap());
    }

    public DefaultPinotClient(String host, HttpClient httpClient, Map<String, String> customHeaders) {
        this.host = host;
        this.httpClient = httpClient;
        this.customHeaders = customHeaders == null ? Collections.emptyMap() : customHeaders;
    }

    @Override
    public String triggerUpload(Path segmentFile, String tableName) throws IOException {
        String tableType = extractTableType(tableName);
        String baseTableName = extractBaseTableName(tableName, tableType);

        String url = String.format("%s/v2/segments?tableName=%s&tableType=%s",
                host,
                URLEncoder.encode(baseTableName, StandardCharsets.UTF_8),
                URLEncoder.encode(tableType, StandardCharsets.UTF_8));

        String boundary = UUID.randomUUID().toString();
        String fileName = segmentFile.getFileName().toString();
        byte[] fileBytes = Files.readAllBytes(segmentFile);
        byte[] body = buildMultipartBody(boundary, fileName, fileBytes, null);

        HttpRequest.Builder requestBuilder = HttpRequest.newBuilder().uri(URI.create(url));
        applyCustomHeaders(requestBuilder, RESERVED_UPLOAD_HEADERS);
        HttpRequest request = requestBuilder
                .header("Content-Type", "multipart/form-data; boundary=" + boundary)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();

        try {
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new IOException("Pinot upload failed with status " + response.statusCode()
                        + ": " + response.body());
            }
            return response.body();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Pinot upload interrupted", e);
        }
    }

    /**
     * Builds a multipart body with the segment tarball in the "file" part and, when
     * {@code metricsJson} is non-blank, the rendered payload in a "metrics" part. The
     * adapter reads that part to emit record-count metrics.
     */
    static byte[] buildMultipartBody(String boundary, String fileName, byte[] fileBytes, String metricsJson)
            throws IOException {
        String header = "--" + boundary + "\r\n"
                + "Content-Disposition: form-data; name=\"file\"; filename=\"" + fileName + "\"\r\n"
                + "Content-Type: application/octet-stream\r\n\r\n";

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(header.getBytes(StandardCharsets.UTF_8));
        out.write(fileBytes);

        if (metricsJson != null && !metricsJson.isBlank()) {
            String metricsPart = "\r\n--" + boundary + "\r\n"
                    + "Content-Disposition: form-data; name=\"metrics\"\r\n"
                    + "Content-Type: application/json\r\n\r\n"
                    + metricsJson;
            out.write(metricsPart.getBytes(StandardCharsets.UTF_8));
        }

        out.write(("\r\n--" + boundary + "--\r\n").getBytes(StandardCharsets.UTF_8));
        return out.toByteArray();
    }

    @Override
    public String triggerUploadFromUri(String uri, String tableName, String customPayload) throws IOException {
        String tableType = extractTableType(tableName);
        String baseTableName = extractBaseTableName(tableName, tableType);

        String url = String.format("%s/v2/segments?tableName=%s&tableType=%s",
                host,
                URLEncoder.encode(baseTableName, StandardCharsets.UTF_8),
                URLEncoder.encode(tableType, StandardCharsets.UTF_8));

        String body = (customPayload == null || customPayload.isBlank()) ? "{}" : customPayload;

        HttpRequest.Builder requestBuilder = HttpRequest.newBuilder().uri(URI.create(url));
        applyCustomHeaders(requestBuilder, RESERVED_UPLOAD_FROM_URI_HEADERS);
        HttpRequest request = requestBuilder
                .header("Content-Type", "application/json")
                .header("UPLOAD_TYPE", "URI")
                .header("DOWNLOAD_URI", uri)
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();

        try {
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new IOException("Pinot upload failed with status " + response.statusCode()
                        + ": " + response.body());
            }
            return response.body();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Pinot upload interrupted", e);
        }
    }

    @Override
    public String triggerUploadByMetadata(Path metadataFile, String uri, String tableName, String customPayload) throws IOException {
        String tableType = extractTableType(tableName);
        String baseTableName = extractBaseTableName(tableName, tableType);

        String url = String.format("%s/v2/segments?tableName=%s&tableType=%s",
                host,
                URLEncoder.encode(baseTableName, StandardCharsets.UTF_8),
                URLEncoder.encode(tableType, StandardCharsets.UTF_8));

        String boundary = UUID.randomUUID().toString();
        String fileName = metadataFile.getFileName().toString();
        byte[] fileBytes = Files.readAllBytes(metadataFile);
        byte[] body = buildMultipartBody(boundary, fileName, fileBytes, customPayload);

        HttpRequest.Builder requestBuilder = HttpRequest.newBuilder().uri(URI.create(url));
        applyCustomHeaders(requestBuilder, RESERVED_UPLOAD_BY_METADATA_HEADERS);
        HttpRequest request = requestBuilder
                .header("Content-Type", "multipart/form-data; boundary=" + boundary)
                .header("UPLOAD_TYPE", "METADATA")
                .header("DOWNLOAD_URI", uri)
                .header("COPY_SEGMENT_TO_DEEP_STORE", "false")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();

        try {
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new IOException("Pinot upload failed with status " + response.statusCode()
                        + ": " + response.body());
            }
            return response.body();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Pinot upload interrupted", e);
        }
    }

    @Override
    public String getSchema(String schemaName) throws IOException {
        String url = String.format("%s/schemas/%s",
                host, URLEncoder.encode(schemaName, StandardCharsets.UTF_8));
        return get(url, "schema fetch");
    }

    @Override
    public String getTableConfig(String tableName) throws IOException {
        String url = String.format("%s/tableConfigs/%s",
                host, URLEncoder.encode(tableName, StandardCharsets.UTF_8));
        return get(url, "table config fetch");
    }

    private String get(String url, String action) throws IOException {
        HttpRequest.Builder requestBuilder = HttpRequest.newBuilder().uri(URI.create(url));
        applyCustomHeaders(requestBuilder, Collections.emptySet());
        HttpRequest request = requestBuilder
                .header("Accept", "application/json")
                .GET()
                .build();

        try {
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new IOException("Pinot " + action + " failed with status " + response.statusCode()
                        + ": " + response.body());
            }
            return response.body();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Pinot " + action + " interrupted", e);
        }
    }

    private String extractTableType(String tableName) {
        if (tableName.endsWith("_OFFLINE")) {
            return "OFFLINE";
        }
        if (tableName.endsWith("_REALTIME")) {
            return "REALTIME";
        }
        return "OFFLINE";
    }

    private String extractBaseTableName(String tableName, String tableType) {
        String suffix = "_" + tableType;
        if (tableName.endsWith(suffix)) {
            return tableName.substring(0, tableName.length() - suffix.length());
        }
        return tableName;
    }

    private void applyCustomHeaders(HttpRequest.Builder builder, Set<String> reserved) {
        customHeaders.forEach((name, value) -> {
            if (!reserved.contains(name.toLowerCase())) {
                builder.header(name, value);
            }
        });
    }
}

