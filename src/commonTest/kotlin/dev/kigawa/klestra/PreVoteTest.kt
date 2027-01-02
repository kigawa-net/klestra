package dev.kigawa.klestra

import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** Pre-votes keep a node that merely timed out from deposing a healthy leader. */
class PreVoteTest {
    @Test
    fun aTimeoutAsksForPreVotesWithoutChangingTermOrVote() {
        val cluster = TestCluster()
        val node = cluster.nodes.getValue("a")
        val outbound = node.tick(300)
        assertEquals(setOf("b", "c"), outbound.map { it.to }.toSet())
        outbound.forEach { assertEquals(1L, assertIs<ConsensusMessage.PreVote>(it.message).term) }
        assertEquals(AgentMode.FOLLOWER, node.mode)
        assertEquals(0L, node.currentTerm)
        assertNull(node.votedFor)
    }

    @Test
    fun votersWithALiveLeaderRejectProbesAndTheLeaderIsNotDeposed() {
        val cluster = TestCluster()
        cluster.elect("a")
        cluster.propose("a", "committed")
        val leader = cluster.nodes.getValue("a")
        // A new pod (fresh state) times out and probes the cluster.
        cluster.restart("c", PersistentState())
        val probe = cluster.nodes.getValue("c").tick(300)
        assertEquals(2, probe.size)
        probe.forEach { outbound ->
            val reply = cluster.nodes.getValue(outbound.to).receive("c", outbound.message).single().message
            assertFalse(assertIs<ConsensusMessage.PreVoteResponse>(reply).granted)
        }
        // The probe changed nobody's term and the leader keeps leading.
        assertEquals(AgentMode.LEADER, leader.mode)
        assertEquals(1L, leader.currentTerm)
        assertEquals(0L, cluster.nodes.getValue("c").currentTerm)
        assertEquals(1L, cluster.nodes.getValue("b").currentTerm)
        cluster.propose("a", "still works")
        assertEquals(listOf("committed", "still works"), cluster.nodes.getValue("c").committedCommands)
    }

    @Test
    fun aPreVoteIsGrantedOnlyWithoutALiveLeaderAndWithAFreshLog() {
        val cluster = TestCluster()
        cluster.elect("a")
        cluster.propose("a", "kept") // term 1: leader no-op at 1, command at 2
        fun preVote(receiver: String, term: Long, index: Int, logTerm: Long): Boolean {
            val reply = cluster.nodes.getValue(receiver)
                .receive("c", ConsensusMessage.PreVote(term, index, logTerm)).single().message
            return assertIs<ConsensusMessage.PreVoteResponse>(reply).granted
        }
        assertFalse(preVote("b", 2, 2, 1)) // b still hears from the leader
        assertFalse(preVote("a", 2, 2, 1)) // a leader never grants a pre-vote
        cluster.nodes.getValue("b").tick(300) // b's own timer expires: no live leader any more
        assertFalse(preVote("b", 1, 2, 1)) // not a future term
        assertFalse(preVote("b", 2, 1, 1)) // log index behind
        assertFalse(preVote("b", 2, 2, 0)) // log term behind
        assertTrue(preVote("b", 2, 2, 1)) // up to date for the next term
        assertTrue(preVote("b", 3, 2, 1)) // any later term is fine too
    }

    @Test
    fun aVoterWithoutALeaderHeartbeatForTheMinimumTimeoutGrantsAPreVote() {
        val cluster = TestCluster()
        cluster.elect("a")
        val state = cluster.nodes.getValue("b").persistentState()
        val policy = ElectionPolicy.Automatic(300, 1000, 100)
        // The constructor and heartbeat handling draw a few timeouts; keep them all above the minimum.
        val seed = (1..10_000).first { seed ->
            val random = Random(seed)
            (1..3).all { policy.nextTimeoutMillis(random) > 300 }
        }
        val b = ConsensusEngine(
            KlestraConfig(ObjectMeta("test"), KlestraSpec("b", cluster.members, policy)),
            Random(seed),
            state,
        )
        cluster.nodes["b"] = b
        cluster.heartbeat("a") // b hears from the healthy leader, resetting its contact age
        val request = ConsensusMessage.PreVote(2, cluster.nodes.getValue("a").lastLogIndex, 1L)
        fun grant() = assertIs<ConsensusMessage.PreVoteResponse>(b.receive("c", request).single().message).granted
        assertFalse(grant()) // a fresh heartbeat keeps the leader protected
        assertTrue(b.tick(299).isEmpty())
        assertFalse(grant()) // still inside the minimum election timeout
        assertTrue(b.tick(1).isEmpty()) // this node's own randomized timeout has not expired yet
        assertTrue(grant()) // no heartbeat for the minimum timeout: willing to pre-vote
    }

    @Test
    fun duplicatePreVoteResponsesDoNotFormAQuorumAndStaleOnesAreIgnored() {
        val cluster = TestCluster(listOf("a", "b", "c", "d", "e"))
        val node = cluster.nodes.getValue("a")
        node.tick(300) // pre-votes in term 1
        val grant = ConsensusMessage.PreVoteResponse(0, true)
        assertTrue(node.receive("b", grant).isEmpty())
        assertTrue(node.receive("b", grant).isEmpty()) // duplicate
        assertTrue(node.receive("unknown", grant).isEmpty())
        assertTrue(node.receive("c", ConsensusMessage.PreVoteResponse(0, false)).isEmpty()) // refused
        assertEquals(AgentMode.FOLLOWER, node.mode)
        val election = node.receive("d", grant)
        assertEquals(AgentMode.CANDIDATE, node.mode)
        assertEquals(1L, node.currentTerm)
        assertEquals(setOf("b", "c", "d", "e"), election.map { it.to }.toSet())
        // A pre-vote reply from the term that is already running is stale.
        assertTrue(node.receive("e", grant).isEmpty())
        assertEquals(AgentMode.CANDIDATE, node.mode)
    }

    @Test
    fun preVoteMessagesRoundTripThroughJson() {
        val json = Json { encodeDefaults = true }
        val pre: ConsensusMessage = ConsensusMessage.PreVote(3, 7, 2)
        val reply: ConsensusMessage = ConsensusMessage.PreVoteResponse(2, true)
        assertEquals(pre, json.decodeFromString<ConsensusMessage>(json.encodeToString(pre)))
        assertEquals(reply, json.decodeFromString<ConsensusMessage>(json.encodeToString(reply)))
    }
}
