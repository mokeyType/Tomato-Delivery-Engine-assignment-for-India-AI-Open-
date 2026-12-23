package org.example.tomato;

import org.example.tomato.common.config.TomatoProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.TimeZone;

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(TomatoProperties.class)
public class TomatoApplication {

    public static void main(String[] args) {
        // Ensure local runs (e.g. Windows IST) match Docker/Render and TiDB UTC_TIMESTAMP(6)
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        configureKafkaSslFromEnv();
        SpringApplication.run(TomatoApplication.class, args);
    }

    /**
     * Maps single-line cloud env vars (e.g. Render) directly to Kafka's exact dotted properties
     * and writes an inline PEM CA certificate (with literal "\n" line breaks) to a temp file so
     * Kafka's native SslFactory trusts managed brokers (like Aiven) without mounting files.
     */
    private static void configureKafkaSslFromEnv() {
        setIfPresent("KAFKA_SECURITY_PROTOCOL", "spring.kafka.security.protocol");
        setIfPresent("KAFKA_SASL_MECHANISM", "spring.kafka.properties.sasl.mechanism");
        setIfPresent("KAFKA_SASL_JAAS_CONFIG", "spring.kafka.properties.sasl.jaas.config");

        String caPem = System.getenv("KAFKA_CA_CERT");
        if (caPem == null || caPem.isBlank()) {
            caPem = System.getenv("SPRING_KAFKA_PROPERTIES_SSL_TRUSTSTORE_CERTIFICATES");
        }
        if (caPem != null && !caPem.isBlank()) {
            String normalized = caPem.trim()
                    .replace("\\r\\n", "\n")
                    .replace("\\n", "\n")
                    .replace("\r\n", "\n");
            if (normalized.startsWith("\"") && normalized.endsWith("\"") && normalized.length() > 1) {
                normalized = normalized.substring(1, normalized.length() - 1);
            }
            try {
                Path caFile = Path.of(System.getProperty("java.io.tmpdir"), "tomato-kafka-ca.pem");
                Files.writeString(caFile, normalized, StandardCharsets.UTF_8);
                System.setProperty("spring.kafka.properties.ssl.truststore.type", "PEM");
                System.setProperty("spring.kafka.properties.ssl.truststore.location", caFile.toAbsolutePath().toString());
            } catch (IOException ex) {
                throw new IllegalStateException("Failed to materialize KAFKA_CA_CERT to temp file", ex);
            }
        }
    }

    private static void setIfPresent(String envName, String propName) {
        String val = System.getenv(envName);
        if (val != null && !val.isBlank()) {
            System.setProperty(propName, val);
        }
    }
}
