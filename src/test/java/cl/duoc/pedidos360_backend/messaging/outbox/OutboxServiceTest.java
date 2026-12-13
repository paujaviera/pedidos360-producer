package cl.duoc.pedidos360_backend.messaging.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Pageable;
import org.springframework.test.util.ReflectionTestUtils;

import cl.duoc.pedidos360_backend.messaging.kafka.dto.PedidoKafkaEvent;
import cl.duoc.pedidos360_backend.messaging.kafka.publisher.KafkaEventPublisher;

@ExtendWith(MockitoExtension.class)
class OutboxServiceTest {

    @Mock
    private OutboxRepository repository;

    @Mock
    private KafkaEventPublisher publisher;

    private OutboxService service;

    @BeforeEach
    void setUp() {
        service = new OutboxService(repository, publisher);
    }

    private OutboxEvento evento(long id, long pedidoId) {
        OutboxEvento e = new OutboxEvento(pedidoId, KafkaEventPublisher.PEDIDO_CREADO, "Notebook", "CREADO", Instant.now());
        ReflectionTestUtils.setField(e, "id", id);
        return e;
    }

    @Test
    void registrarGuardaElEventoComoPendiente() throws Exception {
        when(repository.save(any(OutboxEvento.class))).thenAnswer(inv -> inv.getArgument(0));

        service.registrarCreado(7L, "Notebook", "CREADO");

        ArgumentCaptor<OutboxEvento> captor = ArgumentCaptor.forClass(OutboxEvento.class);
        verify(repository).save(captor.capture());
        OutboxEvento guardado = captor.getValue();
        assertEquals(OutboxEvento.PENDIENTE, guardado.getEstadoEnvio());
        assertEquals(KafkaEventPublisher.PEDIDO_CREADO, guardado.getTipoEvento());
        assertEquals(7L, guardado.getPedidoId());
        assertEquals(0, guardado.getIntentos());
        assertNotNull(guardado.getFecha());
        // no se publica en Kafka dentro de la transaccion del pedido
        verify(publisher, never()).publicarOrThrow(any());
    }

    @Test
    void cambioDeEstadoUsaElTipoDeEventoCorrecto() {
        when(repository.save(any(OutboxEvento.class))).thenAnswer(inv -> inv.getArgument(0));

        service.registrarCambioEstado(3L, "Notebook", "EN_PREPARACION");

        ArgumentCaptor<OutboxEvento> captor = ArgumentCaptor.forClass(OutboxEvento.class);
        verify(repository).save(captor.capture());
        assertEquals(KafkaEventPublisher.PEDIDO_ESTADO_CAMBIADO, captor.getValue().getTipoEvento());
        assertEquals("EN_PREPARACION", captor.getValue().getEstado());
    }

    @Test
    void reenvioPublicaLosPendientesYLosMarcaEnviados() throws Exception {
        OutboxEvento e1 = evento(1, 10);
        OutboxEvento e2 = evento(2, 11);
        when(repository.findByEstadoEnvioAndCreadoEnBeforeOrderByIdAsc(eq(OutboxEvento.PENDIENTE), any(Instant.class), any(Pageable.class)))
                .thenReturn(List.of(e1, e2));

        service.reenviarPendientes();

        verify(publisher, times(2)).publicarOrThrow(any(PedidoKafkaEvent.class));
        assertEquals(OutboxEvento.ENVIADO, e1.getEstadoEnvio());
        assertEquals(OutboxEvento.ENVIADO, e2.getEstadoEnvio());
        assertNotNull(e1.getEnviadoEn());
        verify(repository, times(2)).save(any(OutboxEvento.class));
    }

    @Test
    void siKafkaFallaElEventoQuedaPendienteYSeDetieneElLote() throws Exception {
        OutboxEvento e1 = evento(1, 10);
        OutboxEvento e2 = evento(2, 11);
        when(repository.findByEstadoEnvioAndCreadoEnBeforeOrderByIdAsc(eq(OutboxEvento.PENDIENTE), any(Instant.class), any(Pageable.class)))
                .thenReturn(List.of(e1, e2));
        doThrow(new RuntimeException("broker caido")).when(publisher).publicarOrThrow(any(PedidoKafkaEvent.class));

        service.reenviarPendientes();

        assertEquals(OutboxEvento.PENDIENTE, e1.getEstadoEnvio());
        assertEquals(1, e1.getIntentos());
        assertEquals("broker caido", e1.getUltimoError());
        assertNull(e1.getEnviadoEn());
        // se detiene al primer fallo: el segundo no se intenta (conserva el orden)
        verify(publisher, times(1)).publicarOrThrow(any(PedidoKafkaEvent.class));
        assertEquals(0, e2.getIntentos());
    }

    @Test
    void alSuperarLosIntentosMaximosElEventoPasaAFallido() throws Exception {
        ReflectionTestUtils.setField(service, "maxIntentos", 2);
        OutboxEvento e = evento(1, 10);
        doThrow(new RuntimeException("timeout")).when(publisher).publicarOrThrow(any(PedidoKafkaEvent.class));

        service.intentarEnviar(e);
        assertEquals(OutboxEvento.PENDIENTE, e.getEstadoEnvio());
        service.intentarEnviar(e);

        assertEquals(OutboxEvento.FALLIDO, e.getEstadoEnvio());
        assertEquals(2, e.getIntentos());
    }

    @Test
    void elEventoReenviadoConservaLosDatosOriginales() throws Exception {
        OutboxEvento e = evento(1, 10);
        when(repository.findByEstadoEnvioAndCreadoEnBeforeOrderByIdAsc(eq(OutboxEvento.PENDIENTE), any(Instant.class), any(Pageable.class)))
                .thenReturn(List.of(e));

        service.reenviarPendientes();

        ArgumentCaptor<PedidoKafkaEvent> captor = ArgumentCaptor.forClass(PedidoKafkaEvent.class);
        verify(publisher).publicarOrThrow(captor.capture());
        assertEquals(10L, captor.getValue().id());
        assertEquals("Notebook", captor.getValue().producto());
        assertEquals(e.getFecha(), captor.getValue().fecha());
        assertEquals(KafkaEventPublisher.PEDIDO_CREADO, captor.getValue().tipoEvento());
    }

    @Test
    void envioInmediatoSeOmiteSiHayUnEventoAnteriorPendienteDelMismoPedido() throws Exception {
        OutboxEvento e = evento(5, 10);
        when(repository.findById(5L)).thenReturn(Optional.of(e));
        when(repository.existsByPedidoIdAndEstadoEnvioAndIdLessThan(10L, OutboxEvento.PENDIENTE, 5L)).thenReturn(true);

        service.enviarInmediato(5L);

        verify(publisher, never()).publicarOrThrow(any());
        assertEquals(OutboxEvento.PENDIENTE, e.getEstadoEnvio());
    }

    @Test
    void envioInmediatoPublicaCuandoNoHayAnterioresPendientes() throws Exception {
        OutboxEvento e = evento(5, 10);
        when(repository.findById(5L)).thenReturn(Optional.of(e));
        when(repository.existsByPedidoIdAndEstadoEnvioAndIdLessThan(anyLong(), eq(OutboxEvento.PENDIENTE), anyLong())).thenReturn(false);

        service.enviarInmediato(5L);

        verify(publisher).publicarOrThrow(any(PedidoKafkaEvent.class));
        assertEquals(OutboxEvento.ENVIADO, e.getEstadoEnvio());
    }
}
