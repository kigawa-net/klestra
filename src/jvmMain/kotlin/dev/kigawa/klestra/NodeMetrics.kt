package dev.kigawa.klestra

/** Prometheus text exposition of one node's Raft view, served on `/metrics`. */
internal data class NodeMetrics(
    val ready: Boolean,
    val leader: Boolean,
    val term: Long,
    val commitIndex: Int,
    val snapshotIndex: Int,
    val logEntries: Int,
    val committedCommands: Int,
    val peerConnected: Map<String, Boolean>,
) {
    fun render(): String = buildString {
        gauge("klestra_ready", "1 when this node is in touch with a leader (or, as leader, with a quorum)", ready)
        gauge("klestra_leader", "1 when this node is the leader", leader)
        gauge("klestra_term", "Current term", term)
        gauge("klestra_commit_index", "Last committed log index", commitIndex)
        gauge("klestra_snapshot_index", "Last log index folded into the snapshot", snapshotIndex)
        gauge("klestra_log_entries", "Log entries kept after the snapshot", logEntries)
        gauge("klestra_committed_commands", "Committed commands in the history", committedCommands)
        header("klestra_peer_connected", "1 while the outbound connection to the peer is live")
        // Sorted so scrapes stay stable from one collection to the next.
        peerConnected.toSortedMap().forEach { (peer, up) ->
            append("klestra_peer_connected{peer=\"").append(escapeLabel(peer)).append("\"} ")
            append(if (up) 1 else 0).append('\n')
        }
    }

    private fun StringBuilder.gauge(name: String, help: String, value: Boolean) =
        gauge(name, help, if (value) 1 else 0)

    private fun StringBuilder.gauge(name: String, help: String, value: Number) {
        header(name, help)
        append(name).append(' ').append(value).append('\n')
    }

    private fun StringBuilder.header(name: String, help: String) {
        append("# HELP ").append(name).append(' ').append(help).append('\n')
        append("# TYPE ").append(name).append(" gauge\n")
    }

    private fun escapeLabel(value: String) = value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n")
}
