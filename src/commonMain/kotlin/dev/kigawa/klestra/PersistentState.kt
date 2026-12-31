package dev.kigawa.klestra

import kotlinx.serialization.Serializable

/**
 * Durable Raft state that must survive restarts: current term, vote, log, commit index,
 * and the snapshot that replaced an already compacted log prefix.
 * The embedding application owns the storage; the engine itself stays in memory.
 *
 * [log] holds only the entries that follow the snapshot, so entry `log[k]` has log index
 * `snapshotIndex + k + 1` and [snapshotCommands] are the committed commands up to [snapshotIndex].
 */
@Serializable
data class PersistentState(
    val currentTerm: Long = 0,
    val votedFor: String? = null,
    val log: List<LogEntry> = emptyList(),
    val commitIndex: Int = 0,
    val snapshotIndex: Int = 0,
    val snapshotTerm: Long = 0,
    val snapshotCommands: List<String> = emptyList(),
) {
    init {
        require(currentTerm >= 0) { "currentTerm must be non-negative" }
        require(snapshotIndex >= 0 && (snapshotIndex == 0) == (snapshotTerm == 0L)) {
            "snapshotIndex and snapshotTerm disagree"
        }
        require(snapshotTerm <= currentTerm) { "snapshotTerm exceeds currentTerm" }
        require(commitIndex in snapshotIndex..snapshotIndex + log.size) { "commitIndex is out of range" }
        require(log.all { it.term in 1..currentTerm }) { "log entry term is out of range" }
    }
}
