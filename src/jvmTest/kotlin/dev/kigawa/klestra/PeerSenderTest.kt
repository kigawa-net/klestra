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

    /** Stands in for a peer on [address]: accepts connections in turn and keeps the first line of each. */
    private class Peer(address: String = "127.0.0.1", listenPort: Int = 0) : AutoCloseable {
        private val server = ServerSocket(listenPort, 50, InetAddress.getByName(address))
        val port: Int get() = server.localPort
        private val connections = LinkedBlockingQueue<Socket>()
        private val lines = LinkedBlockingQueue<String>()
        private val worker = thread(isDaemon = true) {
            while (true) {
                val socket = runCatching { server.accept() }.getOrNull() ?: return@thread
                connections.add(socket)
                thread(isDaemon = true) {
                    runCatching { socket.getInputStream().bufferedReader().useLines { it.forEach(lines::add) } }
                }
            }
        }

        fun connection(): Socket = connections.poll(5, TimeUnit.SECONDS) ?: error("the sender did not connect")

        fun connectionWithin(millis: Long): Socket? = connections.poll(millis, TimeUnit.MILLISECONDS)

        fun received(): String = lines.poll(5, TimeUnit.SECONDS) ?: error("nothing arrived")

        override fun close() = server.close()
    }

    /** The server accepts before the sender records its connection; one delivered message makes the connection live. */
    private fun settle(sender: PeerSender, peer: Peer) {
        peer.connection()
        sender.send(vote)
        assertEquals(line, peer.received())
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
                settle(sender, peer)
                sender.reconnectUnlessConnectedTo(InetAddress.getByName("127.0.0.1"))
                assertNull(peer.connectionWithin(1_000)) // the peer still writes from the same address

                sender.reconnectUnlessConnectedTo(InetAddress.getByName("127.0.0.2")) // nothing listens there yet
                peer.connection() // falls back to the name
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

    @Test
    fun reachesAReplacedPeerAtOnceInsteadOfWaitingForItsName() {
        Peer().use { old ->
            val sender = PeerSender("peer", "127.0.0.1:${old.port}", "me")
            try {
                settle(sender, old)
                // The peer now runs behind another address while its name still resolves to the old one.
                Peer("127.0.0.2", old.port).use { moved ->
                    sender.reconnectUnlessConnectedTo(InetAddress.getByName("127.0.0.2"))
                    moved.connection()
                    sender.send(vote)
                    assertEquals(line, moved.received())
                }
            } finally {
                sender.stop()
            }
        }
    }

    @Test
    fun aimsAtTheObservedAddressWhileTheNameStillFails() {
        Peer("127.0.0.2").use { moved ->
            // The name points at an address nobody listens on, so no connection is ever live.
            val sender = PeerSender("peer", "127.0.0.3:${moved.port}", "me")
            try {
                sender.reconnectUnlessConnectedTo(InetAddress.getByName("127.0.0.2"))
                moved.connection()
                sender.send(vote)
                assertEquals(line, moved.received())
            } finally {
                sender.stop()
            }
        }
    }

    @Test
    fun fallsBackToTheNameWhenTheObservedAddressRefusesAndDoesNotChurn() {
        Peer().use { peer ->
            val sender = PeerSender("peer", "127.0.0.1:${peer.port}", "me")
            try {
                settle(sender, peer)
                val nowhere = InetAddress.getByName("127.0.0.3") // nothing listens there
                sender.reconnectUnlessConnectedTo(nowhere)
                peer.connection() // the name still works
                sender.reconnectUnlessConnectedTo(nowhere)
                assertNull(peer.connectionWithin(500)) // an address that refused is not tried again
                sender.send(vote)
                assertEquals(line, peer.received())
            } finally {
                sender.stop()
            }
        }
    }
}
