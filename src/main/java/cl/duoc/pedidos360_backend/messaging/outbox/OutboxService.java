package cl.duoc.pedidos360_backend.messaging.outbox;

import java.time.Instant;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import cl.duoc.pedidos360_backend.messaging.kafka.dto.PedidoKafkaEvent;
import cl.duoc.pedidos360_backend.messaging.kafka.publisher.KafkaEventPublisher;

/**
 * Outbox de eventos Kafka.
 * 1) registrar(): guarda el evento como PENDIENTE dentro de la transaccion del pedido.
 * 2) Tras el commit se intenta publicar de inmediato (mantiene la reaccion en tiempo real).
 * 3) Si Kafka no responde, el evento queda PENDIENTE y reenviarPendientes() lo reintenta.
 * Garantia: al menos una vez (un consumer puede ver un evento repetido; el id del pedido sirve para detectarlo).
 */
@Service
public class OutboxService {

    private static final Logger log = LoggerFactory.getLogger(OutboxService.class);

    private final OutboxRepository repository;
    private final KafkaEventPublisher publisher;

    @Value("${app.outbox.max-intentos:100}")
    private int maxIntentos = 100;

    /** Los eventos recien creados no los toma el reenvio: los publica el envio inmediato. */
    @Value("${app.outbox.gracia-ms:5000}")
    private long graciaMs = 5000;

    @Value("${app.outbox.lote:50}")
    private int lote = 50;

    public OutboxService(OutboxRepository repository, KafkaEventPublisher publisher) {
        this.repository = repository;
        this.publisher = publisher;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void registrarCreado(Long pedidoId, String producto, String estado) {
        registrar(KafkaEventPublisher.PEDIDO_CREADO, pedidoId, producto, estado);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void registrarCambioEstado(Long pedidoId, String producto, String estado) {
        registrar(KafkaEventPublisher.PEDIDO_ESTADO_CAMBIADO, pedidoId, producto, estado);
    }

    private void registrar(String tipoEvento, Long pedidoId, String producto, String estado) {
        OutboxEvento evento = repository.save(new OutboxEvento(pedidoId, tipoEvento, producto, estado, Instant.now()));
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            Long id = evento.getId();
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    enviarInmediato(id);
                }
            });
        }
    }

    /** Intento inmediato despues del commit. Nunca propaga errores: la peticion ya se confirmo. */
    void enviarInmediato(Long id) {
        try {
            repository.findById(id).ifPresent(evento -> {
                // Si hay un evento anterior del mismo pedido sin publicar, se deja al reenvio para no romper el orden.
                if (repository.existsByPedidoIdAndEstadoEnvioAndIdLessThan(
                        evento.getPedidoId(), OutboxEvento.PENDIENTE, evento.getId())) {
                    return;
                }
                intentarEnviar(evento);
            });
        } catch (Exception e) {
            log.warn("[OUTBOX] Envio inmediato del evento {} no concretado, queda pendiente: {}", id, e.getMessage());
        }
    }

    /** Reenvia los pendientes en orden. Al primer fallo se detiene (Kafka caido: no tiene sentido seguir). */
    @Scheduled(fixedDelayString = "${app.outbox.intervalo-ms:5000}",
               initialDelayString = "${app.outbox.retraso-inicial-ms:10000}")
    public void reenviarPendientes() {
        Instant limite = Instant.now().minusMillis(graciaMs);
        List<OutboxEvento> pendientes = repository.findByEstadoEnvioAndCreadoEnBeforeOrderByIdAsc(
                OutboxEvento.PENDIENTE, limite, PageRequest.of(0, lote));
        if (pendientes.isEmpty()) {
            return;
        }
        log.info("[OUTBOX] Reenviando {} evento(s) pendiente(s) a Kafka", pendientes.size());
        for (OutboxEvento evento : pendientes) {
            if (!intentarEnviar(evento)) {
                break;
            }
        }
    }

    boolean intentarEnviar(OutboxEvento evento) {
        try {
            publisher.publicarOrThrow(new PedidoKafkaEvent(evento.getPedidoId(), evento.getProducto(),
                    evento.getEstado(), evento.getFecha(), evento.getTipoEvento()));
            evento.marcarEnviado();
            repository.save(evento);
            log.info("[OUTBOX] {} del pedido {} publicado en Kafka", evento.getTipoEvento(), evento.getPedidoId());
            return true;
        } catch (Exception e) {
            evento.registrarFallo(e.getMessage(), maxIntentos);
            repository.save(evento);
            if (OutboxEvento.FALLIDO.equals(evento.getEstadoEnvio())) {
                log.error("[OUTBOX] {} del pedido {} descartado tras {} intentos: {}",
                        evento.getTipoEvento(), evento.getPedidoId(), evento.getIntentos(), e.getMessage());
            } else {
                log.warn("[OUTBOX] No se pudo publicar {} del pedido {} (intento {}), queda pendiente: {}",
                        evento.getTipoEvento(), evento.getPedidoId(), evento.getIntentos(), e.getMessage());
            }
            return false;
        }
    }
}
