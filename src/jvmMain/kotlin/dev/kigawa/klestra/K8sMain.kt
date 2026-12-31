package dev.kigawa.klestra

import kotlinx.serialization.Serializable
import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.io.File
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.thread
import kotlin.concurrent.withLock

private const val LISTEN_PORT = 8080
private const val TICK_INTERVAL_MILLIS = 10L
private const val RETRY_DELAY_MILLIS = 1_000L
private const val CONNECT_TIMEOUT_MILLIS = 1_000
private const val OUTBOUND_QUEUE_CAPACITY = 1_024
private const val STATE_FILE_NAME = "raft-state.json"

private val json = Json { ignoreUnknownKeys = true }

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
private data class Envelope(val from: String, val message: ConsensusMessage)

private data class ElectionState(val mode: AgentMode, val term: Long, val leaderId: String?)

private fun log(text: String) = System.err.println("[klestra] $text")

/** Accepts "host:port", "tcp://host:port" or "host" (port defaults to [LISTEN_PORT]). */
private fun parseEndpoint(endpoint: String): Pair<String, Int> {
    val value = endpoint.substringAfter("://").substringBefore('/')
    val index = value.lastIndexOf(':')
    if (index < 0) return value to LISTEN_PORT
    return value.substring(0, index) to value.substring(index + 1).toInt()
}

/** Owns one outbound connection to a peer; reconnects forever, dropping messages while down. */
private class PeerSender(private val peerId: String, endpoint: String, private val nodeId: String) {
    private val host: String
    private val port: Int
    private val queue = LinkedBlockingQueue<String>(OUTBOUND_QUEUE_CAPACITY)

    @Volatile
    private var running = true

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

    fun stop() {
        running = false
        worker.interrupt()
    }

    private fun loop() {
        while (running) {
            try {
                Socket().use { socket ->
                    socket.connect(InetSocketAddress(host, port), CONNECT_TIMEOUT_MILLIS)
                    log("peer $peerId ($host:$port) connected")
                    socket.tcpNoDelay = true
                    queue.clear() // stale RPCs from the outage are useless
                    val writer = socket.getOutputStream().bufferedWriter()
                    while (running) {
                        val line = queue.poll(1, TimeUnit.SECONDS) ?: continue
                        writer.write(line)
                        writer.write("\n")
                        writer.flush()
                    }
                }
            } catch (e: InterruptedException) {
                return
            } catch (e: Exception) {
                if (!running) return
                log("peer $peerId ($host:$port) unavailable: ${e.message}; retrying")
                try {
                    Thread.sleep(RETRY_DELAY_MILLIS)
                } catch (_: InterruptedException) {
                    return
                }
            }
        }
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
        socket.getInputStream().bufferedReader().forEachLine { line ->
            if (line.isBlank()) return@forEachLine
            val envelope = try {
                json.decodeFromString<Envelope>(line)
            } catch (e: Exception) {
                log("dropping bad message: ${e.message}")
                return@forEachLine
            }
            val out = try {
                synchronized(engine) {
                    engine.receive(envelope.from, envelope.message).also {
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

    try {
        server.reuseAddress = true
        server.bind(InetSocketAddress(LISTEN_PORT)) // wildcard address (InetAddress.ANY)
        log("listening on 0.0.0.0:$LISTEN_PORT")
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
