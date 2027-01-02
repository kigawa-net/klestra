package dev.kigawa.klestra

/** How recent a leader heartbeat or a quorum answer must be for a node to report ready. */
internal const val READINESS_WINDOW_NANOS = 5_000_000_000L

/**
 * Readiness judged by the node itself, so that a cluster without a leader (or a node cut off
 * from it) turns its pods not ready instead of looking healthy to Kubernetes.
 *
 * A follower or observer is ready while the leader's heartbeats reached it recently. A leader is
 * ready while a quorum of voters (itself included) answered it recently, so a partitioned old
 * leader stops being ready. On clusters larger than three nodes a follower of a leader that lost
 * its own quorum cannot tell locally and still reports ready.
 */
internal class NodeHealth(
    private val nodeId: String,
    private val voters: Set<String>,
    private val quorumSize: Int,
    private val windowNanos: Long = READINESS_WINDOW_NANOS,
) {
    private var leaderHeartbeatAt: Long? = null
    private val answeredAt = mutableMapOf<String, Long>()

    /** Records a message the engine accepted, with the engine state right after processing it. */
    fun record(from: String, message: ConsensusMessage, mode: AgentMode, currentTerm: Long, now: Long) {
        if (from !in voters) return
        when (message) {
            is ConsensusMessage.AppendEntries, is ConsensusMessage.InstallSnapshot -> {
                if (mode != AgentMode.LEADER && message.term == currentTerm) leaderHeartbeatAt = now
            }
            is ConsensusMessage.AppendResponse, is ConsensusMessage.VoteResponse -> {
                if (mode == AgentMode.LEADER && message.term == currentTerm) answeredAt[from] = now
            }
            is ConsensusMessage.RequestVote,
            is ConsensusMessage.PreVote,
            is ConsensusMessage.PreVoteResponse -> Unit
        }
    }

    fun ready(mode: AgentMode, now: Long): Boolean = when (mode) {
        AgentMode.LEADER -> voters.count { it == nodeId || recently(answeredAt[it], now) } >= quorumSize
        else -> recently(leaderHeartbeatAt, now)
    }

    private fun recently(at: Long?, now: Long): Boolean = at != null && now >= at && now - at <= windowNanos
}
