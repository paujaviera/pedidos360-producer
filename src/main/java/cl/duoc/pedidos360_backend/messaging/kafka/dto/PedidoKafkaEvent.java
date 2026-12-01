package cl.duoc.pedidos360_backend.messaging.kafka.dto;

import java.time.Instant;

import com.fasterxml.jackson.annotation.JsonFormat;

/**
 * Evento de pedido publicado en Kafka (analitica y auditoria).
 * tipoEvento: PEDIDO_CREADO | PEDIDO_ESTADO_CAMBIADO
 */
public record PedidoKafkaEvent(
        Long id,
        String producto,
        String estado,
        @JsonFormat(shape = JsonFormat.Shape.STRING) Instant fecha,
        String tipoEvento) {
}
