package dev.kigawa.klestra

import kotlin.random.Random

/** In-memory transport for tests: every reply is delivered until the cluster settles. */
internal class TestCluster(
    ids: List<String> = listOf("a", "b", "c"),
    observers: Set<String> = emptySet(),
    initialStates: Map<String, PersistentState> = emptyMap(),
    private val compaction: LogCompaction = LogCompaction.Automatic(),
) {
    val members = ids.map { QuorumMember(it, "memory://$it", it !in observers) }

    private fun engine(id: String, state: PersistentState) = ConsensusEngine(
        KlestraConfig(
            ObjectMeta("test"),
            KlestraSpec(id, members, ElectionPolicy.Automatic(300, 300, 100), compaction),
        ),
        Random(id.hashCode()),
        state,
    )

    val nodes = members.associate { member ->
        member.id to engine(member.id, initialStates[member.id] ?: PersistentState())
    }.toMutableMap()
    var isolated: Set<String> = emptySet()

    /** Fraction of messages the transport loses; the same fraction is delivered a second time. */
    var lossRate = 0.0
    private val transport = Random(0x5EED)

    /** Replaces a node with a fresh engine restored from [state]; the default is a clean restart. */
    fun restart(id: String, state: PersistentState = nodes.getValue(id).persistentState()) {
        nodes[id] = engine(id, state)
    }

    fun deliver(from: String, messages: List<OutboundMessage>) {
        val queue = ArrayDeque<Pair<String, OutboundMessage>>()
        messages.forEach { queue.addLast(from to it) }
        var count = 0
        while (queue.isNotEmpty()) {
            check(++count < 10_000) { "Transport did not settle" }
            val (sender, outbound) = queue.removeFirst()
            if ((sender in isolated) != (outbound.to in isolated)) continue
            val fault = transport.nextDouble()
            if (fault < lossRate) continue
            if (fault < 2 * lossRate) queue.addLast(sender to outbound)
            nodes.getValue(outbound.to).receive(sender, outbound.message).forEach {
                queue.addLast(outbound.to to it)
            }
        }
    }

    /**
     * Expires the other nodes' election timers first (their asking rounds are dropped, as after a
     * lost leader) so that [id]'s pre-vote finds voters without a live leader.
     */
    fun elect(id: String) {
        nodes.forEach { (other, node) -> if (other != id) node.tick(300) }
        deliver(id, nodes.getValue(id).tick(300))
    }
    fun propose(id: String, value: String) = deliver(id, nodes.getValue(id).propose(value))
    fun heartbeat(id: String) = deliver(id, nodes.getValue(id).tick(100))
}
