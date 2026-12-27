package dev.kigawa.klestra

import kotlinx.serialization.Serializable

/**
 * Durable Raft state that must survive restarts: current term, vote, log, and commit index.
 * The embedding application owns the storage; the engine itself stays in memory.
 */
@Serializable
data class PersistentState(
    val currentTerm: Long = 0,
    val votedFor: String? = null,
    val log: List<LogEntry> = emptyList(),
    val commitIndex: Int = 0,
) {
    init {
        require(currentTerm >= 0) { "currentTerm must be non-negative" }
        require(commitIndex in 0..log.size) { "commitIndex is out of range" }
        require(log.all { it.term in 1..currentTerm }) { "log entry term is out of range" }
    }
}
