package cl.duoc.pedidos360_backend.messaging.outbox;

import java.time.Instant;
import java.util.List;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OutboxRepository extends JpaRepository<OutboxEvento, Long> {

    /** Pendientes mas antiguos que el limite, en orden de creacion (conserva el orden por pedido). */
    List<OutboxEvento> findByEstadoEnvioAndCreadoEnBeforeOrderByIdAsc(String estadoEnvio, Instant limite, Pageable page);

    /** Hay un evento anterior del mismo pedido que aun no se publica. */
    boolean existsByPedidoIdAndEstadoEnvioAndIdLessThan(Long pedidoId, String estadoEnvio, Long id);

    long countByEstadoEnvio(String estadoEnvio);
}
