package dev.kigawa.klestra

import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

/** The transport must notice a peer that went away even though the peer never writes back. */
class PeerSenderTest {
    private val vote = ConsensusMessage.VoteResponse(1, true)
    private val line = json.encodeToString(Envelope("me", vote))

    /** Stands in for a peer: accepts connections in turn and keeps the first line of each. */
    private class Peer : AutoCloseable {
        private val server = ServerSocket(0)
        val port: Int get() = server.localPort
        private val connections = LinkedBlockingQueue<Socket>()
        private val lines = LinkedBlockingQueue<String>()
        private val worker = thread(isDaemon = true) {
            while (true) {
                val socket = runCatching { server.accept() }.getOrNull() ?: return@thread
                connections.add(socket)
                thread(isDaemon = true) {
                    runCatching { socket.getInputStream().bufferedReader().use { it.readLine() } }
                        .getOrNull()?.let(lines::add)
                }
            }
        }

        fun connection(): Socket = connections.poll(5, TimeUnit.SECONDS) ?: error("the sender did not connect")

        fun connectionWithin(millis: Long): Socket? = connections.poll(millis, TimeUnit.MILLISECONDS)

        fun received(): String = lines.poll(5, TimeUnit.SECONDS) ?: error("nothing arrived")

        override fun close() = server.close()
    }

    @Test
    fun reconnectsAsSoonAsThePeerEndsTheConnection() {
        Peer().use { peer ->
            val sender = PeerSender("peer", "127.0.0.1:${peer.port}", "me")
            try {
                peer.connection().close() // the peer's end goes away while nothing is written
                peer.connection() // noticed without any write
                sender.send(vote)
                assertEquals(line, peer.received())
            } finally {
                sender.stop()
            }
        }
    }

    @Test
    fun followsAPeerThatMovedToAnotherAddress() {
        Peer().use { peer ->
            val sender = PeerSender("peer", "127.0.0.1:${peer.port}", "me")
            try {
                peer.connection()
                sender.reconnectUnlessConnectedTo(InetAddress.getByName("127.0.0.1"))
                assertNull(peer.connectionWithin(1_000)) // the peer still writes from the same address

                sender.reconnectUnlessConnectedTo(InetAddress.getByName("127.0.0.2")) // the peer was replaced
                peer.connection()
                sender.send(vote)
                assertEquals(line, peer.received())
            } finally {
                sender.stop()
            }
        }
    }

    @Test
    fun deliversWhileConnected() {
        Peer().use { peer ->
            val sender = PeerSender("peer", "127.0.0.1:${peer.port}", "me")
            try {
                peer.connection()
                sender.send(vote)
                assertEquals(line, peer.received())
            } finally {
                sender.stop()
            }
        }
    }
}
