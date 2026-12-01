package cl.duoc.pedidos360_backend.messaging.kafka.config;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import cl.duoc.pedidos360_backend.messaging.kafka.dto.PedidoKafkaEvent;

/** Configuracion explicita del cliente productor Kafka (todo parametrizado en application.yml). */
@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${app.kafka.producer.acks:all}")
    private String acks;

    @Value("${app.kafka.producer.retries:5}")
    private int retries;

    @Value("${app.kafka.producer.linger-ms:10}")
    private int lingerMs;

    @Value("${app.kafka.producer.compression-type:snappy}")
    private String compressionType;

    @Value("${app.kafka.producer.max-block-ms:1500}")
    private int maxBlockMs;

    @Value("${app.kafka.producer.request-timeout-ms:5000}")
    private int requestTimeoutMs;

    @Value("${app.kafka.producer.delivery-timeout-ms:15000}")
    private int deliveryTimeoutMs;

    @Bean
    public ProducerFactory<String, PedidoKafkaEvent> pedidoProducerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "pedidos360-producer");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
        // El consumer usa su propio DTO: no se envia el nombre de clase en cabeceras.
        props.put(JacksonJsonSerializer.ADD_TYPE_INFO_HEADERS, false);

        // Garantias de entrega
        props.put(ProducerConfig.ACKS_CONFIG, acks);
        props.put(ProducerConfig.RETRIES_CONFIG, retries);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        // Rendimiento
        props.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, compressionType);

        // Timeouts: delivery.timeout.ms debe ser >= linger.ms + request.timeout.ms
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, maxBlockMs);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, requestTimeoutMs);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, deliveryTimeoutMs);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, PedidoKafkaEvent> pedidoKafkaTemplate(
            ProducerFactory<String, PedidoKafkaEvent> pedidoProducerFactory) {
        return new KafkaTemplate<>(pedidoProducerFactory);
    }
}
