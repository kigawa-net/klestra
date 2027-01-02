package dev.kigawa.klestra

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class NodeMetricsTest {
    private fun sample(peers: Map<String, Boolean> = mapOf("klestra-2" to true, "klestra-1" to false)) = NodeMetrics(
        ready = true,
        leader = false,
        term = 4407,
        commitIndex = 237,
        snapshotIndex = 203,
        logEntries = 34,
        committedCommands = 2,
        peerConnected = peers,
    )

    @Test
    fun rendersEachGaugeWithHelpAndTypeAndSortedPeerLabels() {
        val text = sample().render()
        assertEquals(
            """
            # HELP klestra_ready 1 when this node is in touch with a leader (or, as leader, with a quorum)
            # TYPE klestra_ready gauge
            klestra_ready 1
            # HELP klestra_leader 1 when this node is the leader
            # TYPE klestra_leader gauge
            klestra_leader 0
            # HELP klestra_term Current term
            # TYPE klestra_term gauge
            klestra_term 4407
            # HELP klestra_commit_index Last committed log index
            # TYPE klestra_commit_index gauge
            klestra_commit_index 237
            # HELP klestra_snapshot_index Last log index folded into the snapshot
            # TYPE klestra_snapshot_index gauge
            klestra_snapshot_index 203
            # HELP klestra_log_entries Log entries kept after the snapshot
            # TYPE klestra_log_entries gauge
            klestra_log_entries 34
            # HELP klestra_committed_commands Committed commands in the history
            # TYPE klestra_committed_commands gauge
            klestra_committed_commands 2
            # HELP klestra_peer_connected 1 while the outbound connection to the peer is live
            # TYPE klestra_peer_connected gauge
            klestra_peer_connected{peer="klestra-1"} 0
            klestra_peer_connected{peer="klestra-2"} 1
            """.trimIndent() + "\n",
            text,
        )
    }

    @Test
    fun escapesLabelValues() {
        val text = sample(mapOf("a\"b\\c\nd" to true)).render()
        assertTrue(text.endsWith("klestra_peer_connected{peer=\"a\\\"b\\\\c\\nd\"} 1\n"), text)
    }

    @Test
    fun noPeersRendersOnlyTheHelpAndType() {
        val text = sample(emptyMap()).render()
        assertTrue(text.endsWith("# HELP klestra_peer_connected 1 while the outbound connection to the peer is live\n" +
            "# TYPE klestra_peer_connected gauge\n"), text)
    }
}
