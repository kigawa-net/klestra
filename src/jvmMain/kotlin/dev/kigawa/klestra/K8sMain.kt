package dev.kigawa.klestra

import com.sun.net.httpserver.HttpServer
import kotlinx.serialization.Serializable
import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.io.File
import java.io.IOException
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock
import jdk.net.ExtendedSocketOptions
import kotlin.concurrent.thread
import kotlin.concurrent.withLock

// Overridable for local runs; the StatefulSet uses the defaults.
private val listenPort = System.getenv("KLESTRA_LISTEN_PORT")?.toIntOrNull() ?: 8080
private val healthPort = System.getenv("KLESTRA_HEALTH_PORT")?.toIntOrNull() ?: 8081
private const val TICK_INTERVAL_MILLIS = 10L
private const val RETRY_DELAY_MILLIS = 1_000L
private const val RECONNECT_DELAY_MILLIS = 100L
private const val CONNECT_TIMEOUT_MILLIS = 1_000
private const val OUTBOUND_QUEUE_CAPACITY = 1_024
private const val POLL_MILLIS = 250L
// Idle keepalive probing (Linux tcp_keepalive_*): notice a peer that vanished without a FIN.
private const val KEEP_IDLE_SECONDS = 5
private const val KEEP_INTERVAL_SECONDS = 2
private const val KEEP_COUNT = 3
private const val STATE_FILE_NAME = "raft-state.json"

internal val json = Json { ignoreUnknownKeys = true }

/** Missing file means a fresh node; an unreadable file must fail loudly instead of resetting state. */
private fun loadPersistentState(file: File): PersistentState {
    if (!file.exists()) return PersistentState()
    return try {
        json.decodeFromString<PersistentState>(file.readText())
    } catch (e: Exception) {
        error("cannot read Raft state from $file: ${e.message}")
    }
}

/**
 * Write to a temp file, then atomically rename so a crash never leaves a partial state.
 * We intentionally do not fsync here: this cluster's RBD fsync takes seconds and would block the
 * Raft tick loop far beyond the election timeout. Safe against process restarts; a power loss may
 * lose the last update.
 */
private fun savePersistentState(file: File, state: PersistentState) {
    val tmp = File(file.parentFile, "${file.name}.tmp")
    tmp.writeText(json.encodeToString(state))
    Files.move(tmp.toPath(), file.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
}

/** One newline-delimited JSON line on the wire: sender node ID plus the Raft message. */
@Serializable
internal data class Envelope(val from: String, val message: ConsensusMessage)

private data class ElectionState(val mode: AgentMode, val term: Long, val leaderId: String?)

private fun log(text: String) = System.err.println("[klestra] $text")

/** Accepts "host:port", "tcp://host:port" or "host" (port defaults to [listenPort]). */
private fun parseEndpoint(endpoint: String): Pair<String, Int> {
    val value = endpoint.substringAfter("://").substringBefore('/')
    val index = value.lastIndexOf(':')
    if (index < 0) return value to listenPort
    return value.substring(0, index) to value.substring(index + 1).toInt()
}

/** Best effort: platforms without these options keep the operating system defaults. */
private fun Socket.useFastKeepAlive() {
    keepAlive = true
    runCatching { setOption(ExtendedSocketOptions.TCP_KEEPIDLE, KEEP_IDLE_SECONDS) }
    runCatching { setOption(ExtendedSocketOptions.TCP_KEEPINTERVAL, KEEP_INTERVAL_SECONDS) }
    runCatching { setOption(ExtendedSocketOptions.TCP_KEEPCOUNT, KEEP_COUNT) }
}

/**
 * Owns one outbound connection to a peer; reconnects forever, dropping messages while down.
 *
 * The peer never writes back, so a dead connection is invisible to a thread that only writes:
 * after a pod replacement the old address may vanish without ever answering, and the kernel
 * retransmits for about fifteen minutes. A watchdog therefore reads the socket to see the peer's
 * end go away, and [reconnectUnlessConnectedTo] retires a connection that no longer reaches the
 * address the peer writes from.
 */
internal class PeerSender(private val peerId: String, endpoint: String, private val nodeId: String) {
    private val host: String
    private val port: Int
    private val queue = LinkedBlockingQueue<String>(OUTBOUND_QUEUE_CAPACITY)

    @Volatile
    private var running = true

    /** The live connection; null while connecting. */
    @Volatile
    private var connection: Socket? = null

    /** Whether the outbound connection to this peer is live, reported by /metrics. */
    val connected: Boolean get() = connection != null

    /** Why the live connection was closed on this side; such an end reconnects without the retry delay. */
    @Volatile
    private var ended: String? = null

    /** Address a replaced peer writes from; it is tried before the name, whose resolution lags behind. */
    @Volatile
    private var direct: InetAddress? = null

    /** Address that refused a direct connection, e.g. because the network translates the peer's address. */
    @Volatile
    private var unusable: InetAddress? = null

    init {
        val parsed = parseEndpoint(endpoint)
        host = parsed.first
        port = parsed.second
    }

    private val worker = thread(name = "klestra-send-$peerId", isDaemon = true) { loop() }

    fun send(message: ConsensusMessage) {
        // Raft tolerates message loss, so a full queue (peer down) simply drops the message.
        queue.offer(json.encodeToString(Envelope(nodeId, message)))
    }

    /**
     * Reconnects unless the live connection reaches [remote], the address the peer writes from now.
     * After a pod replacement the name keeps resolving to the old address for a while (the JVM
     * caches successful lookups for thirty seconds), so [remote] is tried first.
     */
    fun reconnectUnlessConnectedTo(remote: InetAddress) {
        if (remote == unusable) return
        val socket = connection
        if (socket != null && socket.inetAddress == remote) return
        // Remembered even while no connection is live: the next attempt then skips the stale name.
        direct = remote
        if (socket != null) retire(socket, "peer moved to $remote")
    }

    fun stop() {
        running = false
        worker.interrupt()
    }

    /** Closes the live connection [socket] unless a newer one already replaced it. */
    private fun retire(socket: Socket, reason: String) {
        if (connection !== socket) return
        if (ended == null) ended = reason
        runCatching { socket.close() }
    }

    private fun loop() {
        while (running) {
            val failure = try {
                serve()
                return // stopped on purpose
            } catch (e: InterruptedException) {
                return
            } catch (e: Exception) {
                e.message ?: e.toString()
            }
            val detected = ended
            if (!running) return
            queue.clear() // stale RPCs from the outage are useless; the next heartbeat or vote is fresh
            log("peer $peerId ($host:$port) unavailable: ${detected ?: failure}; " +
                (if (detected != null) "reconnecting" else "retrying"))
            try {
                Thread.sleep(if (detected != null) RECONNECT_DELAY_MILLIS else RETRY_DELAY_MILLIS)
            } catch (_: InterruptedException) {
                return
            }
        }
    }

    /** Serves one connection until it ends or the sender is stopped. */
    private fun serve() {
        // A failed attempt reports its own cause and keeps the retry delay instead of the last end's.
        ended = null
        val (socket, address) = connect()
        socket.use {
            socket.tcpNoDelay = true
            socket.useFastKeepAlive()
            log("peer $peerId ($address) connected")
            connection = socket
            thread(isDaemon = true, name = "klestra-watch-$peerId") {
                try {
                    while (socket.getInputStream().read() != -1) { // nothing but the end is expected
                    }
                    retire(socket, "connection closed by peer")
                } catch (e: Exception) {
                    retire(socket, "connection lost: ${e.message}")
                }
            }
            val writer = socket.getOutputStream().bufferedWriter()
            try {
                while (running && ended == null) {
                    val line = queue.poll(POLL_MILLIS, TimeUnit.MILLISECONDS) ?: continue
                    writer.write(line)
                    writer.write("\n")
                    writer.flush()
                }
            } finally {
                connection = null
            }
            // A blocked write fails by itself; an idle connection is ended by the watchdog or a retirement.
            ended?.let { throw SocketException(it) }
        }
    }

    /** Connects to the peer's last known address first, then to its name; each attempt uses a fresh socket. */
    private fun connect(): Pair<Socket, InetSocketAddress> {
        val known = direct
        if (known != null) {
            try {
                return open(InetSocketAddress(known, port))
            } catch (e: IOException) {
                unusable = known
                direct = null
                log("peer $peerId ($known) refused a direct connection; using $host instead")
            }
        }
        return open(InetSocketAddress(host, port))
    }

    private fun open(address: InetSocketAddress): Pair<Socket, InetSocketAddress> {
        val socket = Socket()
        try {
            socket.connect(address, CONNECT_TIMEOUT_MILLIS)
        } catch (e: IOException) {
            socket.close()
            // hostString also covers an unresolved name, which happens while a pod is being replaced.
            throw IOException("${address.address?.hostAddress ?: address.hostString}: ${e.message}", e)
        }
        return socket to address
    }
}

/** Runs one node lifetime. Returns only by throwing; the caller restarts it. */
private fun runNode(nodeId: String, configPath: String, dataDir: String) {
    val loaded = json.decodeFromString<KlestraConfig>(File(configPath).readText())
    val config = loaded.copy(spec = loaded.spec.copy(nodeId = nodeId))
    File(dataDir).mkdirs()
    val stateFile = File(dataDir, STATE_FILE_NAME)
    val initialState = loadPersistentState(stateFile)
    log("starting node $nodeId with ${config.spec.members.size} members, dataDir=$dataDir")
    log("loaded raft state from $stateFile: term=${initialState.currentTerm} logSize=${initialState.log.size} " +
        "commitIndex=${initialState.commitIndex} snapshotIndex=${initialState.snapshotIndex}")

    val engine = ConsensusEngine(config, initialState = initialState)
    val health = NodeHealth(
        nodeId,
        voters = config.spec.members.filter { it.voting }.map { it.id }.toSet(),
        quorumSize = engine.quorumSize,
    )
    val senders = config.spec.members.filter { it.id != nodeId }
        .associate { it.id to PeerSender(it.id, it.endpoint, nodeId) }
    val server = ServerSocket()
    val failure = LinkedBlockingQueue<Throwable>()

    // ConsensusEngine is single-threaded; every engine call uses synchronized(engine).
    var lastState: ElectionState? = null
    var lastSnapshotIndex = engine.snapshotIndex

    // Disk I/O on this cluster can take seconds (RBD under recovery), so persistence runs on a
    // dedicated thread and only the latest snapshot is written. The engine loop never waits for disk.
    val persistLock = ReentrantLock()
    val persistChanged = persistLock.newCondition()
    var pendingPersistedState: PersistentState = initialState
    var writtenPersistedState: PersistentState = initialState
    thread(name = "klestra-persist", isDaemon = true) {
        while (true) {
            val toWrite = persistLock.withLock {
                while (pendingPersistedState == writtenPersistedState) persistChanged.await()
                pendingPersistedState
            }
            try {
                savePersistentState(stateFile, toWrite)
            } catch (e: Exception) {
                log("persist failed: ${e.message}")
                failure.offer(e)
                return@thread
            }
            persistLock.withLock { writtenPersistedState = toWrite }
        }
    }

    // Called inside synchronized(engine) after every state-changing call; hands the snapshot off.
    fun persistIfChanged() {
        val state = engine.persistentState()
        persistLock.withLock {
            if (state != pendingPersistedState) {
                pendingPersistedState = state
                persistChanged.signalAll()
            }
        }
    }

    // Observe each engine operation before another thread can change the state.
    fun logStateChange() {
        val state = ElectionState(engine.mode, engine.currentTerm, engine.leaderId)
        if (state == lastState) return
        lastState = state
        log("state mode=${state.mode} term=${state.term} leader=${state.leaderId}")
    }

    fun logCompaction() {
        if (engine.snapshotIndex == lastSnapshotIndex) return
        lastSnapshotIndex = engine.snapshotIndex
        log("compacted log: snapshotIndex=${engine.snapshotIndex} " +
            "logSize=${engine.lastLogIndex - engine.snapshotIndex} commitIndex=${engine.commitIndex}")
    }

    fun dispatch(messages: List<OutboundMessage>) {
        messages.forEach { senders[it.to]?.send(it.message) }
    }

    fun handleConnection(socket: Socket) = socket.use {
        socket.useFastKeepAlive()
        socket.getInputStream().bufferedReader().forEachLine { line ->
            if (line.isBlank()) return@forEachLine
            val envelope = try {
                json.decodeFromString<Envelope>(line)
            } catch (e: Exception) {
                log("dropping bad message: ${e.message}")
                return@forEachLine
            }
            // The peer may have been replaced since our outbound connection to it was opened.
            senders[envelope.from]?.reconnectUnlessConnectedTo(socket.inetAddress)
            val out = try {
                synchronized(engine) {
                    engine.receive(envelope.from, envelope.message).also {
                        health.record(envelope.from, envelope.message, engine.mode, engine.currentTerm, System.nanoTime())
                        logStateChange()
                        logCompaction()
                        persistIfChanged()
                    }
                }
            } catch (e: Exception) {
                log("engine failure: ${e.message}; restarting")
                failure.offer(e)
                return@forEachLine
            }
            dispatch(out)
        }
    }

    var healthServer: HttpServer? = null
    try {
        server.reuseAddress = true
        server.bind(InetSocketAddress(listenPort)) // wildcard address (InetAddress.ANY)
        log("listening on 0.0.0.0:$listenPort")
        healthServer = HttpServer.create(InetSocketAddress(healthPort), 0).also { http ->
            http.createContext("/readyz") { exchange ->
                // Local view of the cluster: a leader heartbeat or, as leader, a quorum of answers.
                val ready = synchronized(engine) { health.ready(engine.mode, System.nanoTime()) }
                val body = (if (ready) "ready\n" else "not ready\n").toByteArray()
                exchange.responseHeaders.add("Content-Type", "text/plain; charset=utf-8")
                exchange.sendResponseHeaders(if (ready) 200 else 503, body.size.toLong())
                exchange.responseBody.use { it.write(body) }
            }
            http.createContext("/healthz") { exchange ->
                val body = "ok\n".toByteArray()
                exchange.responseHeaders.add("Content-Type", "text/plain; charset=utf-8")
                exchange.sendResponseHeaders(200, body.size.toLong())
                exchange.responseBody.use { it.write(body) }
            }
            http.createContext("/metrics") { exchange ->
                val text = synchronized(engine) {
                    NodeMetrics(
                        ready = health.ready(engine.mode, System.nanoTime()),
                        leader = engine.mode == AgentMode.LEADER,
                        term = engine.currentTerm,
                        commitIndex = engine.commitIndex,
                        snapshotIndex = engine.snapshotIndex,
                        logEntries = engine.lastLogIndex - engine.snapshotIndex,
                        committedCommands = engine.committedCommands.size,
                        peerConnected = senders.mapValues { it.value.connected },
                    ).render()
                }
                val body = text.toByteArray()
                exchange.responseHeaders.add("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                exchange.sendResponseHeaders(200, body.size.toLong())
                exchange.responseBody.use { it.write(body) }
            }
            http.start()
        }
        log("health on 0.0.0.0:$healthPort (/readyz, /healthz, /metrics)")
        synchronized(engine) { logStateChange() }
        thread(name = "klestra-accept", isDaemon = true) {
            try {
                while (!server.isClosed) {
                    val socket = server.accept()
                    thread(name = "klestra-recv", isDaemon = true) {
                        try {
                            handleConnection(socket)
                        } catch (e: Exception) {
                            log("connection closed: ${e.message}")
                        }
                    }
                }
            } catch (e: Throwable) {
                if (!server.isClosed) failure.offer(e)
            }
        }

        var last = System.nanoTime()
        while (true) {
            failure.poll()?.let { throw it }
            Thread.sleep(TICK_INTERVAL_MILLIS)
            val now = System.nanoTime()
            val elapsed = (now - last) / 1_000_000
            last = now
            val out = synchronized(engine) {
                engine.tick(elapsed).also {
                    logStateChange()
                    logCompaction()
                    persistIfChanged()
                }
            }
            dispatch(out)
        }
    } finally {
        runCatching { healthServer?.stop(0) }
        senders.values.forEach { it.stop() }
        runCatching { server.close() }
    }
}

/** Entry point: dev.kigawa.klestra.K8sMainKt. Takes args to avoid clashing with Main.kt's main(). */
fun main(args: Array<String>) {
    val nodeId = System.getenv("NODE_ID")?.takeIf { it.isNotBlank() }
        ?: error("NODE_ID environment variable is required")
    val configPath = System.getenv("KLESTRA_CONFIG_PATH") ?: "/etc/klestra/klestra-config.json"
    val dataDir = System.getenv("KLESTRA_DATA_DIR") ?: "/var/lib/klestra"

    while (true) {
        try {
            runNode(nodeId, configPath, dataDir)
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            return
        } catch (e: Throwable) {
            log("node failed: $e; restarting in ${RETRY_DELAY_MILLIS}ms")
        }
        Thread.sleep(RETRY_DELAY_MILLIS)
    }
}
