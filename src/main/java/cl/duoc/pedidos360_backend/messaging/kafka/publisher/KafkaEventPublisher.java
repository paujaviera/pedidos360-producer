package cl.duoc.pedidos360_backend.messaging.kafka.publisher;

import java.time.Instant;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import cl.duoc.pedidos360_backend.messaging.kafka.dto.PedidoKafkaEvent;

/**
 * Publica los eventos de pedidos en Kafka.
 * Es "mejor esfuerzo": cualquier falla se registra pero NUNCA se propaga, de modo que
 * la creacion del pedido y el flujo RabbitMQ existente no se ven afectados.
 */
@Component
public class KafkaEventPublisher {

    public static final String PEDIDO_CREADO = "PEDIDO_CREADO";
    public static final String PEDIDO_ESTADO_CAMBIADO = "PEDIDO_ESTADO_CAMBIADO";

    private static final Logger log = LoggerFactory.getLogger(KafkaEventPublisher.class);

    private final KafkaTemplate<String, PedidoKafkaEvent> template;
    private final String topicEventos;
    private final String topicEstado;

    public KafkaEventPublisher(
            KafkaTemplate<String, PedidoKafkaEvent> template,
            @Value("${app.kafka.topics.eventos.name}") String topicEventos,
            @Value("${app.kafka.topics.estado.name}") String topicEstado) {
        this.template = template;
        this.topicEventos = topicEventos;
        this.topicEstado = topicEstado;
    }

    public void publicarCreado(Long id, String producto, String estado) {
        publicar(PEDIDO_CREADO, id, producto, estado);
    }

    public void publicarCambioEstado(Long id, String producto, String estado) {
        publicar(PEDIDO_ESTADO_CAMBIADO, id, producto, estado);
    }

    private void publicar(String tipoEvento, Long id, String producto, String estado) {
        try {
            PedidoKafkaEvent evento = new PedidoKafkaEvent(id, producto, estado, Instant.now(), tipoEvento);
            enviar(topicEventos, evento);
            enviar(topicEstado, evento);
        } catch (Exception e) {
            log.error("[KAFKA] No se pudo publicar {} del pedido {}: {} (el flujo principal continua)",
                    tipoEvento, id, e.getMessage());
        }
    }

    private void enviar(String topic, PedidoKafkaEvent evento) {
        // La key es el id del pedido: todos los eventos de un pedido caen en la misma particion
        // y por lo tanto se consumen en orden.
        String key = String.valueOf(evento.id());
        template.send(topic, key, evento).whenComplete((resultado, error) -> {
            if (error != null) {
                log.error("[KAFKA] Error al publicar en {} (pedido {}): {}", topic, evento.id(),
                        error.getMessage());
            } else if (resultado != null && resultado.getRecordMetadata() != null) {
                log.info("[KAFKA] {} publicado en {} (pedido {}, particion {}, offset {})",
                        evento.tipoEvento(), topic, evento.id(),
                        resultado.getRecordMetadata().partition(), resultado.getRecordMetadata().offset());
            } else {
                log.info("[KAFKA] {} publicado en {} (pedido {})", evento.tipoEvento(), topic, evento.id());
            }
        });
    }
}
