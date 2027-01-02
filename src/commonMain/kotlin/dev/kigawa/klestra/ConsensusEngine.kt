package dev.kigawa.klestra

import kotlin.random.Random

/**
 * In-memory, fixed-membership Raft core. Call tick/receive/propose from one event loop.
 * Returned messages must be delivered by the embedding application; no I/O runs here.
 * Index 0 is the empty-log sentinel, so public log indexes are one-based.
 *
 * The durable engine state is exposed through [persistentState] and can be restored by passing
 * the last saved snapshot as [initialState]. The embedding application must persist the snapshot
 * before dispatching RPC replies and reload it on restart.
 *
 * Committed log prefixes are folded into a snapshot once the log outgrows the configured
 * [LogCompaction]; [committedCommands] still lists every committed command. A peer that lacks
 * compacted entries is repaired with [ConsensusMessage.InstallSnapshot] instead of AppendEntries.
 */
class ConsensusEngine(
    config: KlestraConfig,
    private val random: Random = Random.Default,
    initialState: PersistentState = PersistentState(),
) {
    val nodeId: String = config.spec.nodeId
    private val members = config.spec.members.associateBy { it.id }
    private val voters = members.values.filter { it.voting }.map { it.id }.toSet()
    private val peers = members.keys - nodeId
    private val policy = config.spec.electionPolicy as ElectionPolicy.Automatic
    private val compaction = config.spec.logCompaction
    val quorumSize: Int = voters.size / 2 + 1

    init {
        require(initialState.votedFor == null || initialState.votedFor in members) {
            "votedFor is not a member"
        }
    }

    var mode: AgentMode = if (nodeId in voters) AgentMode.FOLLOWER else AgentMode.OBSERVER
        private set
    var currentTerm: Long = initialState.currentTerm
        private set
    var votedFor: String? = initialState.votedFor
        private set
    var leaderId: String? = null
        private set
    var commitIndex: Int = initialState.commitIndex
        private set

    /** Log index of the last entry folded into the snapshot; 0 while nothing is compacted. */
    var snapshotIndex: Int = initialState.snapshotIndex
        private set
    private var snapshotTerm: Long = initialState.snapshotTerm
    private val snapshotCommands = initialState.snapshotCommands.toMutableList()
    private val entries = initialState.log.toMutableList()

    /** Log entries that follow the snapshot, oldest first; entry `log[k]` has log index snapshotIndex + k + 1. */
    val log: List<LogEntry> get() = entries.toList()
    val lastLogIndex: Int get() = snapshotIndex + entries.size
    val committedCommands: List<String>
        get() = snapshotCommands + entries.take(commitIndex - snapshotIndex).mapNotNull { it.command }

    /** Snapshot of the durable Raft state; persist it before dispatching RPC replies. */
    fun persistentState(): PersistentState = PersistentState(
        currentTerm, votedFor, entries.toList(), commitIndex, snapshotIndex, snapshotTerm, snapshotCommands.toList(),
    )

    /**
     * Folds committed entries into the snapshot, keeping the newest [keepEntries] log entries.
     * Only the log shrinks; committedCommands is unchanged. Returns false when nothing can be folded.
     */
    fun compactLog(keepEntries: Int = (compaction as? LogCompaction.Automatic)?.keepEntries ?: 0): Boolean {
        require(keepEntries >= 0) { "keepEntries must be non-negative" }
        val target = commitIndex - keepEntries
        if (target <= snapshotIndex) return false
        val end = target - snapshotIndex
        snapshotCommands += entries.subList(0, end).mapNotNull { it.command }
        snapshotTerm = entries[end - 1].term
        entries.subList(0, end).clear()
        snapshotIndex = target
        return true
    }

    /** An RPC awaiting a reply, with the log index a successful reply must report. */
    private class InFlight(val requestId: Long, val matchIndex: Int)

    private var electionRemaining = policy.nextTimeoutMillis(random)
    private var heartbeatRemaining = policy.heartbeatIntervalMillis
    private val votes = mutableSetOf<String>()
    private val nextIndex = mutableMapOf<String, Int>()
    private val matchIndex = mutableMapOf<String, Int>()
    private var sequence: Long = 0
    private val pending = mutableMapOf<String, InFlight>()
    /** Term this node is pre-voting for (currentTerm + 1) and the voters that would elect it there. */
    private var preVoteTerm: Long = 0
    private val preVotes = mutableSetOf<String>()
    /** Milliseconds since the last accepted leader RPC; [Long.MAX_VALUE] while no leader is known. */
    private var sinceLeaderContact: Long = Long.MAX_VALUE

    fun tick(elapsedMillis: Long): List<OutboundMessage> {
        require(elapsedMillis >= 0)
        if (mode == AgentMode.OBSERVER) return emptyList()
        if (mode == AgentMode.LEADER) {
            if (elapsedMillis < heartbeatRemaining) {
                heartbeatRemaining -= elapsedMillis
                return emptyList()
            }
            heartbeatRemaining = policy.heartbeatIntervalMillis
            return broadcastAppend()
        }
        advanceLeaderContactAge(elapsedMillis)
        if (elapsedMillis < electionRemaining) {
            electionRemaining -= elapsedMillis
            return emptyList()
        }
        return startPreVote()
    }

    /** Append locally; delivery of returned RPCs is needed to reach a quorum. */
    fun propose(command: String): List<OutboundMessage> {
        check(mode == AgentMode.LEADER) { "Only the leader can propose commands" }
        entries += LogEntry(currentTerm, command)
        advanceCommit()
        return broadcastAppend()
    }

    fun receive(from: String, message: ConsensusMessage): List<OutboundMessage> {
        // A node still at term 0 legitimately answers a pre-vote; every other message carries a term.
        if (from !in peers || (message.term <= 0 && message !is ConsensusMessage.PreVoteResponse)) return emptyList()
        // An observer cannot originate elections or leader RPCs.
        if (from !in voters && (message is ConsensusMessage.RequestVote ||
                message is ConsensusMessage.PreVote ||
                message is ConsensusMessage.AppendEntries ||
                message is ConsensusMessage.InstallSnapshot)) return emptyList()
        // A pre-vote names the sender's prospective term; adopting it would make the probe disruptive.
        if (message !is ConsensusMessage.PreVote && message.term > currentTerm) stepDown(message.term)
        return when (message) {
            is ConsensusMessage.RequestVote -> onVoteRequest(from, message)
            is ConsensusMessage.VoteResponse -> onVoteResponse(from, message)
            is ConsensusMessage.PreVote -> onPreVoteRequest(from, message)
            is ConsensusMessage.PreVoteResponse -> onPreVoteResponse(from, message)
            is ConsensusMessage.AppendEntries -> onAppend(from, message)
            is ConsensusMessage.AppendResponse -> onAppendResponse(from, message)
            is ConsensusMessage.InstallSnapshot -> onSnapshot(from, message)
        }
    }

    /**
     * First election phase: asks the voters whether they would elect this node in the next term.
     * Neither this node's term nor anyone else's changes, so a node that merely timed out (a new pod,
     * a starved follower) cannot depose a healthy leader; the real election starts only once a
     * quorum answered that it would grant a vote.
     */
    private fun startPreVote(): List<OutboundMessage> {
        leaderId = null
        sinceLeaderContact = Long.MAX_VALUE
        preVoteTerm = currentTerm + 1
        preVotes.clear()
        preVotes += nodeId
        resetElection()
        if (preVotes.size >= quorumSize) return startElection()
        val request = ConsensusMessage.PreVote(preVoteTerm, lastLogIndex, termAt(lastLogIndex))
        return (voters - nodeId).map { OutboundMessage(it, request) }
    }

    private fun startElection(): List<OutboundMessage> {
        mode = AgentMode.CANDIDATE
        currentTerm++
        leaderId = null
        sinceLeaderContact = Long.MAX_VALUE
        votedFor = nodeId
        votes.clear()
        votes += nodeId
        preVotes.clear()
        preVoteTerm = 0
        resetElection()
        if (votes.size >= quorumSize) return becomeLeader()
        val request = ConsensusMessage.RequestVote(currentTerm, lastLogIndex, termAt(lastLogIndex))
        return (voters - nodeId).map { OutboundMessage(it, request) }
    }

    private fun onVoteRequest(from: String, request: ConsensusMessage.RequestVote): List<OutboundMessage> {
        val grant = nodeId in voters && request.term == currentTerm &&
            (votedFor == null || votedFor == from) && isUpToDate(request.lastLogIndex, request.lastLogTerm)
        if (grant) {
            votedFor = from
            resetElection()
        }
        return listOf(OutboundMessage(from, ConsensusMessage.VoteResponse(currentTerm, grant)))
    }

    private fun onPreVoteRequest(from: String, request: ConsensusMessage.PreVote): List<OutboundMessage> {
        // Grant only while this node itself would elect someone: no leader heard for at least the
        // minimum election timeout and a fresh enough log. Judging the leader by the heartbeat age
        // rather than by leaderId alone lets a leaderless cluster elect after one timeout instead of
        // two, while voters that still hear a healthy leader keep rejecting probes.
        val leaderAlive = mode == AgentMode.LEADER ||
            (leaderId != null && sinceLeaderContact < policy.minTimeoutMillis)
        val grant = nodeId in voters && request.term >= currentTerm + 1 && !leaderAlive &&
            isUpToDate(request.lastLogIndex, request.lastLogTerm)
        return listOf(OutboundMessage(from, ConsensusMessage.PreVoteResponse(currentTerm, grant)))
    }

    private fun onPreVoteResponse(from: String, response: ConsensusMessage.PreVoteResponse): List<OutboundMessage> {
        if (mode == AgentMode.LEADER || !response.granted || from !in voters ||
            preVoteTerm != currentTerm + 1) return emptyList()
        preVotes += from
        return if (preVotes.size >= quorumSize) startElection() else emptyList()
    }

    private fun onVoteResponse(from: String, response: ConsensusMessage.VoteResponse): List<OutboundMessage> {
        if (mode != AgentMode.CANDIDATE || response.term != currentTerm || from !in voters ||
            !response.granted) return emptyList()
        votes += from
        return if (votes.size >= quorumSize) becomeLeader() else emptyList()
    }

    private fun becomeLeader(): List<OutboundMessage> {
        mode = AgentMode.LEADER
        leaderId = nodeId
        sinceLeaderContact = Long.MAX_VALUE
        preVotes.clear()
        preVoteTerm = 0
        peers.forEach {
            nextIndex[it] = lastLogIndex + 1
            matchIndex[it] = 0
        }
        // A current-term no-op also permits safe commitment of earlier-term entries.
        entries += LogEntry(currentTerm, null)
        heartbeatRemaining = policy.heartbeatIntervalMillis
        advanceCommit()
        return broadcastAppend()
    }

    private fun onAppend(from: String, request: ConsensusMessage.AppendEntries): List<OutboundMessage> {
        // A failed match reports the local last log index so the leader can jump there.
        fun respond(success: Boolean, index: Int = lastLogIndex) = listOf(OutboundMessage(from,
            ConsensusMessage.AppendResponse(currentTerm, request.requestId, success, index)))
        if (request.term < currentTerm) return respond(false)
        stepDown(currentTerm)
        leaderId = from
        sinceLeaderContact = 0
        resetElection()
        if (request.prevLogIndex < 0 || request.leaderCommit < 0 ||
            request.entries.any { it.term !in 1..currentTerm }) {
            return respond(false)
        }
        var first = 0
        if (request.prevLogIndex < snapshotIndex) {
            // Entries folded into the snapshot can only be checked at its boundary: a matching
            // entry there proves the whole prefix, so replication resumes right after it.
            val boundary = snapshotIndex - request.prevLogIndex - 1
            if (boundary !in request.entries.indices || request.entries[boundary].term != snapshotTerm) {
                return respond(false)
            }
            first = boundary + 1
        } else if (request.prevLogIndex > lastLogIndex ||
            termAt(request.prevLogIndex) != request.prevLogTerm) {
            return respond(false)
        }
        for (offset in first until request.entries.size) {
            val index = request.prevLogIndex + offset + 1
            val entry = request.entries[offset]
            if (index <= lastLogIndex && entries[index - snapshotIndex - 1] != entry) {
                // A valid Raft leader never overwrites a committed entry.
                if (index <= commitIndex) return respond(false)
                entries.subList(index - snapshotIndex - 1, entries.size).clear()
            }
            if (index > lastLogIndex) entries += entry
        }
        val matched = request.prevLogIndex + request.entries.size
        commitIndex = maxOf(commitIndex, minOf(request.leaderCommit, matched))
        autoCompact()
        return respond(true, matched)
    }

    private fun onAppendResponse(from: String, response: ConsensusMessage.AppendResponse): List<OutboundMessage> {
        if (mode != AgentMode.LEADER || response.term != currentTerm) return emptyList()
        val request = pending[from] ?: return emptyList()
        // Correlation prevents delayed failures from undoing newer replication progress.
        if (response.requestId != request.requestId) return emptyList()
        pending.remove(from)
        if (!response.success) {
            // Never move forward: the peer's hint is only an upper bound for the next attempt.
            nextIndex[from] = maxOf(1, minOf(nextIndex.getValue(from) - 1, response.matchIndex + 1))
            return listOf(appendFor(from))
        }
        // A snapshot the peer already held is answered with the peer's commit index, which may lie ahead.
        if (response.matchIndex !in request.matchIndex..lastLogIndex) return emptyList()
        // The reply belongs to the newest request for this peer, so it may lower a stale match
        // index: a peer that restored an older state replicates again from an earlier entry.
        matchIndex[from] = response.matchIndex
        nextIndex[from] = response.matchIndex + 1
        val previousCommit = commitIndex
        advanceCommit()
        if (commitIndex > previousCommit) return broadcastAppend()
        return if (nextIndex.getValue(from) <= lastLogIndex) listOf(appendFor(from)) else emptyList()
    }

    private fun onSnapshot(from: String, request: ConsensusMessage.InstallSnapshot): List<OutboundMessage> {
        fun respond(success: Boolean, index: Int) = listOf(OutboundMessage(from,
            ConsensusMessage.AppendResponse(currentTerm, request.requestId, success, index)))
        if (request.term < currentTerm) return respond(false, lastLogIndex)
        stepDown(currentTerm)
        leaderId = from
        sinceLeaderContact = 0
        resetElection()
        if (request.lastIncludedIndex <= 0 || request.lastIncludedTerm !in 1..currentTerm) {
            return respond(false, lastLogIndex)
        }
        // Everything the snapshot covers is already committed locally; report how far the log
        // really matches, which may lie beyond a snapshot this node compacted further itself.
        if (request.lastIncludedIndex <= commitIndex) return respond(true, commitIndex)
        // Keep the local suffix only where it extends the snapshot instead of conflicting with it.
        val suffix = if (lastLogIndex >= request.lastIncludedIndex &&
            termAt(request.lastIncludedIndex) == request.lastIncludedTerm) {
            entries.subList(request.lastIncludedIndex - snapshotIndex, entries.size).toList()
        } else emptyList()
        snapshotIndex = request.lastIncludedIndex
        snapshotTerm = request.lastIncludedTerm
        snapshotCommands.clear()
        snapshotCommands += request.commands
        entries.clear()
        entries += suffix
        commitIndex = maxOf(commitIndex, snapshotIndex)
        return respond(true, snapshotIndex)
    }

    private fun advanceCommit() {
        val replicated = voters.map { if (it == nodeId) lastLogIndex else matchIndex[it]?.coerceAtMost(lastLogIndex) ?: 0 }
            .sortedDescending()[quorumSize - 1]
        if (replicated > commitIndex && termAt(replicated) == currentTerm) {
            commitIndex = replicated
            autoCompact()
        }
    }

    private fun autoCompact() {
        val automatic = compaction as? LogCompaction.Automatic ?: return
        if (entries.size >= automatic.thresholdEntries) compactLog(automatic.keepEntries)
    }

    private fun broadcastAppend(): List<OutboundMessage> = peers.map { appendFor(it) }

    /** Replicates from the peer's next index, or sends the snapshot once that index was compacted. */
    private fun appendFor(peer: String): OutboundMessage {
        val previous = minOf(nextIndex.getValue(peer) - 1, lastLogIndex)
        if (previous < snapshotIndex) return snapshotFor(peer)
        val request = ConsensusMessage.AppendEntries(
            currentTerm, ++sequence, previous, termAt(previous), entries.drop(previous - snapshotIndex), commitIndex,
        )
        pending[peer] = InFlight(request.requestId, previous + request.entries.size)
        return OutboundMessage(peer, request)
    }

    private fun snapshotFor(peer: String): OutboundMessage {
        val request = ConsensusMessage.InstallSnapshot(
            currentTerm, ++sequence, snapshotIndex, snapshotTerm, snapshotCommands.toList(),
        )
        pending[peer] = InFlight(request.requestId, snapshotIndex)
        return OutboundMessage(peer, request)
    }

    private fun stepDown(term: Long) {
        if (term > currentTerm) {
            currentTerm = term
            votedFor = null
        }
        mode = if (nodeId in voters) AgentMode.FOLLOWER else AgentMode.OBSERVER
        leaderId = null
        sinceLeaderContact = Long.MAX_VALUE
        votes.clear()
        preVotes.clear()
        preVoteTerm = 0
        pending.clear()
        resetElection()
    }

    private fun isUpToDate(index: Int, term: Long): Boolean {
        val lastTerm = termAt(lastLogIndex)
        return term > lastTerm || (term == lastTerm && index >= lastLogIndex)
    }

    private fun resetElection() {
        electionRemaining = policy.nextTimeoutMillis(random)
    }

    private fun advanceLeaderContactAge(elapsedMillis: Long) {
        if (sinceLeaderContact == Long.MAX_VALUE) return
        sinceLeaderContact = if (elapsedMillis > Long.MAX_VALUE - sinceLeaderContact) Long.MAX_VALUE
        else sinceLeaderContact + elapsedMillis
    }

    /** Term of the log entry at [index]; 0 for the empty log before any snapshot. */
    private fun termAt(index: Int): Long = when {
        index == snapshotIndex -> snapshotTerm
        index > snapshotIndex -> entries[index - snapshotIndex - 1].term
        else -> error("Log index $index was compacted into the snapshot")
    }
}
