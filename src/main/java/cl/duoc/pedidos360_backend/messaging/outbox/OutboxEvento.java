package cl.duoc.pedidos360_backend.messaging.outbox;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

/**
 * Evento de pedido pendiente de publicar en Kafka (patron transactional outbox).
 * Se guarda en la misma transaccion que el pedido, asi nunca queda un pedido en MySQL
 * sin su evento. Un proceso aparte lo publica y lo marca ENVIADO; si Kafka falla, queda
 * PENDIENTE y se reintenta.
 */
@Entity
@Table(name = "outbox_eventos", indexes = @Index(name = "idx_outbox_estado_creado", columnList = "estado_envio, creado_en"))
public class OutboxEvento {

    public static final String PENDIENTE = "PENDIENTE";
    public static final String ENVIADO = "ENVIADO";
    public static final String FALLIDO = "FALLIDO";

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private Long pedidoId;

    @Column(nullable = false)
    private String tipoEvento;

    @Column(nullable = false)
    private String producto;

    @Column(nullable = false)
    private String estado;

    /** Fecha original del evento (se conserva aunque se publique despues). */
    @Column(nullable = false)
    private Instant fecha;

    @Column(name = "estado_envio", nullable = false, length = 20)
    private String estadoEnvio = PENDIENTE;

    @Column(nullable = false)
    private int intentos;

    @Column(name = "creado_en", nullable = false)
    private Instant creadoEn;

    private Instant enviadoEn;

    @Column(length = 500)
    private String ultimoError;

    protected OutboxEvento() {}

    public OutboxEvento(Long pedidoId, String tipoEvento, String producto, String estado, Instant fecha) {
        this.pedidoId = pedidoId;
        this.tipoEvento = tipoEvento;
        this.producto = producto;
        this.estado = estado;
        this.fecha = fecha;
        this.creadoEn = Instant.now();
    }

    public void marcarEnviado() {
        this.estadoEnvio = ENVIADO;
        this.enviadoEn = Instant.now();
        this.ultimoError = null;
    }

    /** Registra un intento fallido; al superar maxIntentos pasa a FALLIDO y deja de reintentarse. */
    public void registrarFallo(String error, int maxIntentos) {
        this.intentos++;
        this.ultimoError = error == null ? null : error.substring(0, Math.min(error.length(), 500));
        if (this.intentos >= maxIntentos) {
            this.estadoEnvio = FALLIDO;
        }
    }

    public Long getId() { return id; }
    public Long getPedidoId() { return pedidoId; }
    public String getTipoEvento() { return tipoEvento; }
    public String getProducto() { return producto; }
    public String getEstado() { return estado; }
    public Instant getFecha() { return fecha; }
    public String getEstadoEnvio() { return estadoEnvio; }
    public int getIntentos() { return intentos; }
    public Instant getCreadoEn() { return creadoEn; }
    public Instant getEnviadoEn() { return enviadoEn; }
    public String getUltimoError() { return ultimoError; }
}
