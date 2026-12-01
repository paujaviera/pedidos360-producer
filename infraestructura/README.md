# Infraestructura Pedidos360

Archivos para levantar la infraestructura de mensajería del proyecto con Docker: clúster de RabbitMQ, MySQL, Kafka (3 nodos Zookeeper + 3 brokers) y Kafka-UI.

## Contenido

| Archivo | Qué levanta |
|---|---|
| `docker-compose.yml` | Clúster RabbitMQ (`rabbit1` + `rabbit2`) y MySQL |
| `docker-compose.kafka.yml` | Ensemble de 3 nodos Zookeeper (`zookeeper1`–`zookeeper3`) y 3 brokers Kafka (`kafka1`–`kafka3`) |
| `docker-compose.kafka-ui.yml` | Kafka-UI para administrar brokers, tópicos y consumer groups |
| `crear-topicos.sh` | Crea los tópicos del proyecto de forma replicable |

## Requisitos

- Docker y Docker Compose
- Bash para ejecutar `crear-topicos.sh` (Git Bash o WSL en Windows)

## Orden de arranque

Ejecutar todo desde esta carpeta (`pedidos360-producer/infraestructura/`).

### 1. Crear la red compartida

Los tres compose usan la red externa `pedidos-net`, por lo que debe existir antes de levantarlos. Se crea una sola vez:

```bash
docker network create pedidos-net
```

### 2. RabbitMQ (clúster) y MySQL

```bash
docker compose -f docker-compose.yml up -d
```

`rabbit2` espera unos segundos y se une automáticamente al clúster de `rabbit1`.

### 3. Kafka (Zookeeper + brokers)

```bash
docker compose -f docker-compose.kafka.yml up -d
```

Espera a que `kafka1`, `kafka2` y `kafka3` estén arriba antes del siguiente paso (`docker ps`).

### 4. Kafka-UI

```bash
docker compose -f docker-compose.kafka-ui.yml up -d
```

### 5. Crear los tópicos

```bash
chmod +x crear-topicos.sh
./crear-topicos.sh
```

El script crea (con `--if-not-exists`, así que se puede repetir sin problema) y al final muestra el `--describe`:

| Tópico | Particiones | Replicación | Política | Retención |
|---|---|---|---|---|
| `pedidos.eventos` | 3 | 3 | `delete` | 7 días |
| `pedidos.estado` | 3 | 3 | `compact` | n/a (último estado por pedido) |
| `pedidos.dlt` | 3 | 3 | `delete` | 30 días |

Los tópicos también pueden gestionarse con el microservicio `kafka-admin-service`.

## Puertos y accesos

| Servicio | Puerto | URL / uso |
|---|---|---|
| RabbitMQ `rabbit1` (AMQP / UI) | 5672 / 15672 | http://localhost:15672 (guest / guest) |
| RabbitMQ `rabbit2` (AMQP / UI) | 5673 / 15673 | http://localhost:15673 (guest / guest) |
| MySQL | 3306 | base `pedidos360`, usuario `root` sin contraseña |
| Kafka `kafka1` (externo) | 9092 | `localhost:9092` |
| Kafka `kafka2` (externo) | 9093 | `localhost:9093` |
| Kafka `kafka3` (externo) | 9094 | `localhost:9094` |
| Kafka-UI | 8085 | http://localhost:8085 |

Dentro de la red Docker los brokers se alcanzan como `kafka1:29092`, `kafka2:29093` y `kafka3:29094`.

## Microservicios

Una vez arriba la infraestructura, se inician los microservicios Spring Boot:

| Microservicio | Puerto |
|---|---|
| `pedidos360-producer` | 8888 |
| `rabbit-admin-service` | 8889 |
| `kafka-admin-service` | 8890 |
| `pedidos360-consumer` | ver `application.yml` |

Los servicios leen la conexión a Kafka desde la variable `KAFKA_BOOTSTRAP_SERVERS` (por defecto `localhost:9092,localhost:9093,localhost:9094`) y la de RabbitMQ desde `RABBIT_PORT` (por defecto `5672`).

## Notas

- Si los servicios no corren en la misma máquina que Docker (por ejemplo en una EC2), definir `KAFKA_EXTERNAL_HOST` con la IP o el host antes de levantar Kafka:
  ```bash
  KAFKA_EXTERNAL_HOST=<ip-o-host> docker compose -f docker-compose.kafka.yml up -d
  ```
- Kafka-UI no tiene autenticación: si se despliega en un servidor, restringir el puerto 8085 en el Security Group.
- La auto-creación de tópicos está desactivada (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`); los tópicos se crean con `crear-topicos.sh` o con `kafka-admin-service`.
- Con 3 brokers el factor de replicación máximo es 3. Los tópicos usan `min.insync.replicas=2`, por lo que el sistema tolera la caída de 1 broker sin perder escrituras (`acks=all`).
- Los 3 Zookeeper forman un ensemble con quórum de 2: tolera la caída de 1 nodo.
- Memoria: 3 Zookeeper + 3 brokers necesitan ~4 GB libres como mínimo (recomendado 8 GB), algo a considerar al dimensionar la EC2.

## Detener y limpiar

```bash
docker compose -f docker-compose.kafka-ui.yml down
docker compose -f docker-compose.kafka.yml down
docker compose -f docker-compose.yml down
```
