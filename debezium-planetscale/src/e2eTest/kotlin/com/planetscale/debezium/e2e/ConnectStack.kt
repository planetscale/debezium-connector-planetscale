package com.planetscale.debezium.e2e

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.planetscale.debezium.mtls.TestCertificateAuthority
import com.planetscale.debezium.vitess.VitessTestContainer
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.Network
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.images.builder.Transferable
import org.testcontainers.utility.DockerImageName
import org.testcontainers.utility.MountableFile
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.security.KeyStore
import java.time.Duration
import java.util.Base64

/**
 * Everything that the packaged connector needs to run as it does in production: a Kafka broker, a
 * Kafka Connect worker that loads the connector from its plugin path, and a vtgate to stream from.
 *
 * The connector only opens TLS channels, and the vtgate of the Vitess test server speaks plaintext
 * gRPC, so nginx terminates TLS in front of it with a certificate of the test certificate authority.
 * The connector trusts that authority through its `planetscale.tls.*` settings.
 *
 * The connector is pointed at a vtgate by [sourceSettings] only, so the same scenarios can be run
 * against another target, such as a PlanetScale branch, by supplying other settings there.
 *
 * @param pluginDir the Kafka Connect package of the connector (`build/connect/pkg`)
 */
internal class ConnectStack(pluginDir: Path) : AutoCloseable {
  private val network = Network.newNetwork()
  private val certs = TestCertificateAuthority.generate(serverNames = listOf(VTGATE_TLS))
  private val json = ObjectMapper()
  private val http = HttpClient.newHttpClient()

  val vitess: VitessTestContainer = VitessTestContainer()
    .withNetwork(network)
    .withNetworkAliases(VITESS)

  private val vtgateTls = GenericContainer(DockerImageName.parse(NGINX_IMAGE))
    .withNetwork(network)
    .withNetworkAliases(VTGATE_TLS)
    .withCopyToContainer(Transferable.of(NGINX_CONF), "/etc/nginx/nginx.conf")
    .withCopyToContainer(Transferable.of(serverCertificatePem()), "/etc/nginx/tls/server.pem")
    .withCopyToContainer(Transferable.of(serverKeyPem()), "/etc/nginx/tls/server.key")
    .waitingFor(Wait.forListeningPort())
    .withExposedPorts(443)

  private val kafka = GenericContainer(DockerImageName.parse(KAFKA_IMAGE))
    .withNetwork(network)
    .withNetworkAliases(KAFKA)
    // the listeners are bound to the hostname, which has to resolve inside the container
    .withCreateContainerCmdModifier { it.withHostName(KAFKA) }
    .withEnv(
      mapOf(
        "KAFKA_NODE_ID" to "1",
        "KAFKA_PROCESS_ROLES" to "broker,controller",
        "KAFKA_LISTENERS" to "PLAINTEXT://$KAFKA:9092,CONTROLLER://$KAFKA:9093",
        "KAFKA_ADVERTISED_LISTENERS" to "PLAINTEXT://$KAFKA:9092",
        "KAFKA_CONTROLLER_LISTENER_NAMES" to "CONTROLLER",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP" to "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
        "KAFKA_INTER_BROKER_LISTENER_NAME" to "PLAINTEXT",
        "KAFKA_CONTROLLER_QUORUM_VOTERS" to "1@$KAFKA:9093",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR" to "1",
        "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR" to "1",
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR" to "1",
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS" to "0",
        "KAFKA_HEAP_OPTS" to "-Xmx512m",
      ),
    )
    .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1).withStartupTimeout(Duration.ofMinutes(3)))

  // The Kafka image ships the Connect runtime, so the worker needs no other image.
  private val connect = GenericContainer(DockerImageName.parse(KAFKA_IMAGE))
    .withNetwork(network)
    .withNetworkAliases(CONNECT)
    .withCreateContainerCmdModifier {
      it.withEntrypoint("/opt/kafka/bin/connect-distributed.sh", "/opt/connect/connect-distributed.properties")
    }
    .withEnv(
      mapOf(
        "KAFKA_HEAP_OPTS" to "-Xmx768m",
        // The OpenSSL binding that netty bundles crashes the JVM on arm64 Docker, use the SSL of the JDK
        "KAFKA_OPTS" to "-Dio.grpc.netty.shaded.io.netty.handler.ssl.noOpenSsl=true -Dio.netty.handler.ssl.noOpenSsl=true",
      ),
    )
    .withCopyToContainer(Transferable.of(CONNECT_PROPERTIES), "/opt/connect/connect-distributed.properties")
    .withCopyFileToContainer(MountableFile.forHostPath(pluginDir), "$PLUGIN_PATH/planetscale-debezium")
    .withCopyFileToContainer(MountableFile.forHostPath(certs.clientKeystore, 0b100_100_100), CLIENT_KEYSTORE)
    .withCopyFileToContainer(MountableFile.forHostPath(certs.trustStore, 0b100_100_100), TRUST_STORE)
    .withExposedPorts(8083)
    .waitingFor(Wait.forHttp("/connectors").forPort(8083).forStatusCode(200).withStartupTimeout(Duration.ofMinutes(3)))

  private val connectUrl: String get() = "http://${connect.host}:${connect.getMappedPort(8083)}"

  /** The settings that point the connector at the vtgate of this stack. */
  val sourceSettings: Map<String, String>
    get() = mapOf(
      "database.hostname" to VTGATE_TLS,
      "database.port" to "443",
      // The test vtgate does not authenticate, but the connector does not start without credentials
      "database.user" to "e2e-user",
      "database.password" to "e2e-password",
      "vitess.keyspace" to KEYSPACE,
      "planetscale.tls.certificate.file" to CLIENT_KEYSTORE,
      "planetscale.tls.certificate.password" to certs.password,
      "planetscale.tls.truststore.file" to TRUST_STORE,
    )

  fun start() {
    vitess.start()
    vtgateTls.start()
    kafka.start()
    connect.start()
  }

  override fun close() {
    listOf(connect, kafka, vtgateTls, vitess).forEach { runCatching { it.stop() } }
    runCatching { network.close() }
    runCatching {
      Files.walk(certs.dir).use { paths -> paths.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) } }
    }
  }

  /** Run a statement through the MySQL port of vtgate. */
  fun sql(statement: String) {
    vitess.jdbcConnection().use { connection -> connection.createStatement().use { it.execute(statement) } }
  }

  /** Create a connector through the REST API of the worker. */
  fun createConnector(name: String, settings: Map<String, String>) {
    val config = mapOf(
      "connector.class" to "com.planetscale.debezium.PlanetscaleConnector",
      "tasks.max" to "1",
      "tombstones.on.delete" to "false",
    ) + sourceSettings + settings
    val response = send("POST", "/connectors", json.writeValueAsString(mapOf("name" to name, "config" to config)))
    check(response.statusCode() == 201) { "Creating connector $name failed with HTTP ${response.statusCode()}: ${response.body()}" }
  }

  fun restartConnector(name: String) {
    val response = send("POST", "/connectors/$name/restart?includeTasks=true&onlyFailed=false", "")
    check(response.statusCode() in 200..299) { "Restarting connector $name failed with HTTP ${response.statusCode()}: ${response.body()}" }
  }

  /** The state of the only task of a connector, and its stack trace if it failed. */
  fun taskStatus(name: String): Pair<String, String?> {
    val response = send("GET", "/connectors/$name/status", null)
    if (response.statusCode() != 200) return "UNKNOWN" to null
    val task = json.readTree(response.body()).path("tasks").path(0)
    return task.path("state").asText("UNASSIGNED") to task.path("trace").asText(null)
  }

  /** All the change events that the worker has written to a topic so far. */
  fun records(topic: String): List<JsonNode> {
    val result = kafka.execInContainer(
      "/opt/kafka/bin/kafka-console-consumer.sh",
      "--bootstrap-server", "$KAFKA:9092",
      "--topic", topic,
      "--from-beginning",
      "--timeout-ms", "3000",
    )
    return result.stdout.lineSequence().filter { it.startsWith("{") }.map { json.readTree(it) }.toList()
  }

  /** The end of the log of the worker, for the message of a failed assertion. */
  fun workerLogTail(lines: Int = 60): String = connect.logs.lines().takeLast(lines).joinToString("\n")

  private fun send(method: String, path: String, body: String?): HttpResponse<String> {
    val publisher = if (body == null) HttpRequest.BodyPublishers.noBody() else HttpRequest.BodyPublishers.ofString(body)
    val request = HttpRequest.newBuilder(URI.create(connectUrl + path))
      .header("Content-Type", "application/json")
      .method(method, publisher)
      .build()
    return http.send(request, HttpResponse.BodyHandlers.ofString())
  }

  private fun serverKeystore(): KeyStore =
    KeyStore.getInstance("PKCS12").apply {
      Files.newInputStream(certs.serverKeystore).use { load(it, certs.password.toCharArray()) }
    }

  private fun pem(type: String, der: ByteArray): String =
    "-----BEGIN $type-----\n" + Base64.getMimeEncoder(64, "\n".toByteArray()).encodeToString(der) + "\n-----END $type-----\n"

  /** The certificate of the server followed by the certificate of the authority that signed it. */
  private fun serverCertificatePem(): String =
    serverKeystore().getCertificateChain("server").joinToString("") { pem("CERTIFICATE", it.encoded) }

  private fun serverKeyPem(): String =
    pem("PRIVATE KEY", serverKeystore().getKey("server", certs.password.toCharArray()).encoded)

  companion object {
    private const val KAFKA_IMAGE = "apache/kafka:3.9.0"
    private const val NGINX_IMAGE = "nginx:1.27-alpine"
    private const val KAFKA = "kafka"
    private const val CONNECT = "connect"
    private const val VITESS = "vitess"
    private const val VTGATE_TLS = "vtgate-tls"
    const val KEYSPACE = VitessTestContainer.DEFAULT_KEYSPACE
    private const val PLUGIN_PATH = "/opt/connectors"
    private const val CLIENT_KEYSTORE = "/opt/tls/client.p12"
    private const val TRUST_STORE = "/opt/tls/truststore.jks"

    private val NGINX_CONF = """
      events {}
      http {
        server {
          listen 443 ssl;
          http2 on;
          ssl_certificate /etc/nginx/tls/server.pem;
          ssl_certificate_key /etc/nginx/tls/server.key;
          client_max_body_size 0;
          location / {
            grpc_pass grpc://$VITESS:${VitessTestContainer.GRPC_PORT};
            # a VStream stays open for as long as the connector runs
            grpc_read_timeout 1h;
            grpc_send_timeout 1h;
          }
        }
      }
    """.trimIndent()

    private val CONNECT_PROPERTIES = """
      bootstrap.servers=$KAFKA:9092
      group.id=e2e
      key.converter=org.apache.kafka.connect.json.JsonConverter
      value.converter=org.apache.kafka.connect.json.JsonConverter
      key.converter.schemas.enable=false
      value.converter.schemas.enable=false
      offset.storage.topic=_e2e_connect_offsets
      offset.storage.replication.factor=1
      config.storage.topic=_e2e_connect_configs
      config.storage.replication.factor=1
      status.storage.topic=_e2e_connect_status
      status.storage.replication.factor=1
      offset.flush.interval.ms=1000
      listeners=HTTP://0.0.0.0:8083
      rest.advertised.host.name=$CONNECT
      plugin.path=$PLUGIN_PATH
      plugin.discovery=hybrid_warn
    """.trimIndent()
  }
}
