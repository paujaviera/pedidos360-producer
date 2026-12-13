package cl.duoc.pedidos360_backend.messaging.kafka.publisher;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import cl.duoc.pedidos360_backend.messaging.kafka.dto.PedidoKafkaEvent;

@ExtendWith(MockitoExtension.class)
class KafkaEventPublisherTest {

    @Mock
    private KafkaTemplate<String, PedidoKafkaEvent> template;

    private KafkaEventPublisher publisher;

    @BeforeEach
    void setUp() {
        publisher = new KafkaEventPublisher(template, "pedidos.eventos", "pedidos.estado");
    }

    @Test
    void publicarCreadoEnviaAmbosTopicosConElIdComoKey() {
        when(template.send(anyString(), anyString(), any(PedidoKafkaEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        publisher.publicarCreado(7L, "Notebook", "CREADO");

        ArgumentCaptor<PedidoKafkaEvent> captor = ArgumentCaptor.forClass(PedidoKafkaEvent.class);
        verify(template).send(eq("pedidos.eventos"), eq("7"), captor.capture());
        verify(template).send(eq("pedidos.estado"), eq("7"), any(PedidoKafkaEvent.class));
        assertEquals("PEDIDO_CREADO", captor.getValue().tipoEvento());
        assertEquals("Notebook", captor.getValue().producto());
    }

    @Test
    void cambioDeEstadoUsaElTipoDeEventoCorrecto() {
        when(template.send(anyString(), anyString(), any(PedidoKafkaEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        publisher.publicarCambioEstado(3L, "Notebook", "EN_PREPARACION");

        ArgumentCaptor<PedidoKafkaEvent> captor = ArgumentCaptor.forClass(PedidoKafkaEvent.class);
        verify(template, times(2)).send(anyString(), eq("3"), captor.capture());
        assertEquals("PEDIDO_ESTADO_CAMBIADO", captor.getValue().tipoEvento());
        assertEquals("EN_PREPARACION", captor.getValue().estado());
    }

    @Test
    void siKafkaFallaNoSePropagaLaExcepcion() {
        when(template.send(anyString(), anyString(), any(PedidoKafkaEvent.class)))
                .thenThrow(new RuntimeException("broker caido"));

        assertDoesNotThrow(() -> publisher.publicarCreado(1L, "Notebook", "CREADO"));
    }

    @Test
    void publicarOrThrowEnviaAmbosTopicosYEsperaConfirmacion() throws Exception {
        when(template.send(anyString(), anyString(), any(PedidoKafkaEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(null));
        PedidoKafkaEvent evento = new PedidoKafkaEvent(9L, "Notebook", "CREADO", java.time.Instant.now(), "PEDIDO_CREADO");

        publisher.publicarOrThrow(evento);

        verify(template).send(eq("pedidos.eventos"), eq("9"), eq(evento));
        verify(template).send(eq("pedidos.estado"), eq("9"), eq(evento));
    }

    @Test
    void publicarOrThrowSiPropagaElErrorParaQueElOutboxReintente() {
        when(template.send(anyString(), anyString(), any(PedidoKafkaEvent.class)))
                .thenThrow(new RuntimeException("broker caido"));
        PedidoKafkaEvent evento = new PedidoKafkaEvent(9L, "Notebook", "CREADO", java.time.Instant.now(), "PEDIDO_CREADO");

        assertThrows(RuntimeException.class, () -> publisher.publicarOrThrow(evento));
    }
}
