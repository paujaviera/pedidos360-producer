package cl.duoc.pedidos360_backend.messaging.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/** Declara los topicos con sus particiones, replicas y politicas (KafkaAdmin los crea al iniciar). */
@Configuration
public class KafkaTopicsConfig {

    /** Flujo completo de eventos: cleanup.policy=delete con retencion de 7 dias. */
    @Bean
    public NewTopic pedidosEventosTopic(
            @Value("${app.kafka.topics.eventos.name}") String name,
            @Value("${app.kafka.topics.eventos.partitions:3}") int partitions,
            @Value("${app.kafka.topics.eventos.replicas:3}") int replicas,
            @Value("${app.kafka.topics.eventos.retention-ms:604800000}") long retentionMs) {
        return TopicBuilder.name(name)
                .partitions(partitions)
                .replicas(replicas)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(retentionMs))
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")
                .build();
    }

    /** Ultimo estado por pedido (key = id): cleanup.policy=compact. */
    @Bean
    public NewTopic pedidosEstadoTopic(
            @Value("${app.kafka.topics.estado.name}") String name,
            @Value("${app.kafka.topics.estado.partitions:3}") int partitions,
            @Value("${app.kafka.topics.estado.replicas:3}") int replicas) {
        return TopicBuilder.name(name)
                .partitions(partitions)
                .replicas(replicas)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)
                .config(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.1")
                .config(TopicConfig.SEGMENT_MS_CONFIG, "60000")
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")
                .build();
    }
}
