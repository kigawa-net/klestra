package dev.kigawa.klestra

import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue

class ConsensusEngineTest {
    @Test
    fun automaticElectionReplicatesAndCommits() {
        val cluster = TestCluster()
        assertTrue(cluster.nodes.getValue("a").tick(299).isEmpty())
        cluster.deliver("a", cluster.nodes.getValue("a").tick(1))
        assertEquals(AgentMode.LEADER, cluster.nodes.getValue("a").mode)
        assertEquals(1, cluster.nodes.values.count { it.mode == AgentMode.LEADER })
        cluster.propose("a", "hello")
        cluster.nodes.values.forEach {
            assertEquals(listOf("hello"), it.committedCommands)
            assertEquals(2, it.commitIndex) // leader no-op, command
        }
    }

    @Test
    fun singleVoterCommitsWithoutNetwork() {
        val cluster = TestCluster(listOf("a"))
        cluster.elect("a")
        cluster.propose("a", "local")
        assertEquals(listOf("local"), cluster.nodes.getValue("a").committedCommands)
    }

    @Test
    fun minorityCannotCommitAndNewLeaderRepairsDivergentLog() {
        val cluster = TestCluster()
        cluster.elect("a")
        cluster.propose("a", "before")
        cluster.isolated = setOf("a")
        cluster.propose("a", "discarded")
        assertEquals(listOf("before"), cluster.nodes.getValue("a").committedCommands)
        cluster.elect("b")
        assertEquals(AgentMode.LEADER, cluster.nodes.getValue("b").mode)
        cluster.propose("b", "after")
        cluster.isolated = emptySet()
        cluster.heartbeat("b")
        cluster.nodes.values.forEach {
            assertEquals(listOf("before", "after"), it.committedCommands)
            assertEquals(cluster.nodes.getValue("b").log, it.log)
        }
        assertEquals(AgentMode.FOLLOWER, cluster.nodes.getValue("a").mode)
    }

    @Test
    fun observersReplicateButNeverVoteOrStartElection() {
        val cluster = TestCluster(listOf("a", "b", "c", "d"), setOf("d"))
        val observer = cluster.nodes.getValue("d")
        assertTrue(observer.tick(10_000).isEmpty())
        cluster.elect("a")
        cluster.propose("a", "observed")
        assertEquals(AgentMode.OBSERVER, observer.mode)
        assertEquals(listOf("observed"), observer.committedCommands)
        assertEquals(2, observer.quorumSize)
        val response = observer.receive("b", ConsensusMessage.RequestVote(5, 10, 4)).single().message
        assertFalse(assertIs<ConsensusMessage.VoteResponse>(response).granted)

        cluster.isolated = setOf("a", "d")
        cluster.propose("a", "no-majority")
        assertEquals(listOf("observed"), cluster.nodes.getValue("a").committedCommands)
        assertFailsWith<IllegalStateException> { observer.propose("forbidden") }
    }

    @Test
    fun duplicateVotesCannotCreateQuorumAndElectionRetries() {
        val cluster = TestCluster(listOf("a", "b", "c", "d", "e"))
        val candidate = cluster.nodes.getValue("a")
        candidate.tick(300) // asks for pre-votes in term 1; nothing has changed yet
        assertEquals(AgentMode.FOLLOWER, candidate.mode)
        assertEquals(0L, candidate.currentTerm)
        val preVote = ConsensusMessage.PreVoteResponse(0, true)
        candidate.receive("b", preVote)
        candidate.receive("b", preVote)
        candidate.receive("unknown", preVote)
        assertEquals(AgentMode.FOLLOWER, candidate.mode) // a duplicate pre-vote is not a quorum
        assertTrue(candidate.receive("c", preVote).isNotEmpty()) // quorum: the real election starts
        assertEquals(AgentMode.CANDIDATE, candidate.mode)
        assertEquals(1L, candidate.currentTerm)

        val vote = ConsensusMessage.VoteResponse(1, true)
        candidate.receive("b", vote)
        candidate.receive("b", vote)
        candidate.receive("unknown", vote)
        assertEquals(AgentMode.CANDIDATE, candidate.mode)
        // The timer expires again: pre-vote for term 2 first, then campaign in term 2.
        candidate.tick(300)
        assertEquals(AgentMode.CANDIDATE, candidate.mode)
        assertEquals(1L, candidate.currentTerm)
        assertTrue(candidate.receive("b", ConsensusMessage.PreVoteResponse(0, true)).isEmpty())
        assertEquals(1L, candidate.currentTerm)
        assertTrue(candidate.receive("d", ConsensusMessage.PreVoteResponse(0, true)).isNotEmpty())
        assertEquals(AgentMode.CANDIDATE, candidate.mode)
        assertEquals(2L, candidate.currentTerm)
        candidate.receive("c", vote) // old-term vote
        assertEquals(AgentMode.CANDIDATE, candidate.mode)
        candidate.receive("b", ConsensusMessage.VoteResponse(2, true))
        candidate.receive("c", ConsensusMessage.VoteResponse(2, true))
        assertEquals(AgentMode.LEADER, candidate.mode)
    }

    @Test
    fun votesAreLimitedToOneCandidatePerTermAndRequireFreshLog() {
        val cluster = TestCluster()
        cluster.elect("a")
        cluster.propose("a", "saved")
        val follower = cluster.nodes.getValue("b")
        fun vote(from: String, index: Int, logTerm: Long): Boolean =
            assertIs<ConsensusMessage.VoteResponse>(follower.receive(from,
                ConsensusMessage.RequestVote(2, index, logTerm)).single().message).granted
        assertFalse(vote("c", 0, 0))
        assertTrue(vote("a", 2, 1))
        assertFalse(vote("c", 2, 1))
        assertTrue(vote("a", 2, 1))
    }

    @Test
    fun heartbeatsResetElectionAndOldLeadersAreRejected() {
        val cluster = TestCluster()
        cluster.elect("a")
        repeat(10) {
            cluster.nodes.getValue("b").tick(200)
            cluster.heartbeat("a")
        }
        assertEquals(1L, cluster.nodes.getValue("b").currentTerm)
        val follower = cluster.nodes.getValue("b")
        follower.receive("c", ConsensusMessage.RequestVote(2, 0, 0))
        val stale = ConsensusMessage.AppendEntries(1, 42, 0, 0, emptyList(), 0)
        val response = assertIs<ConsensusMessage.AppendResponse>(follower.receive("a", stale).single().message)
        assertFalse(response.success)
        assertEquals(2L, response.term)
        assertEquals(null, follower.leaderId)
    }

    @Test
    fun delayedAppendFailureCannotRewindReplication() {
        val cluster = TestCluster()
        cluster.elect("a")
        val leader = cluster.nodes.getValue("a")
        val old = assertIs<ConsensusMessage.AppendEntries>(leader.tick(100).first().message)
        val fresh = leader.propose("new").first()
        val request = assertIs<ConsensusMessage.AppendEntries>(fresh.message)
        assertTrue(leader.receive(fresh.to,
            ConsensusMessage.AppendResponse(1, old.requestId, false, 0)).isEmpty())
        cluster.deliver(fresh.to, cluster.nodes.getValue(fresh.to).receive("a", request))
        cluster.heartbeat("a")
        assertEquals(listOf("new"), leader.committedCommands)
    }

    @Test
    fun newLeaderNoOpCommitsEntriesFromPreviousTerm() {
        val cluster = TestCluster()
        cluster.elect("a")
        val leader = cluster.nodes.getValue("a")
        val outbound = leader.propose("survives").single { it.to == "b" }
        // Replicate on b, but drop its acknowledgement before a can commit.
        cluster.nodes.getValue("b").receive("a", outbound.message)
        assertTrue(leader.committedCommands.isEmpty())
        cluster.isolated = setOf("a")
        cluster.elect("b")
        assertEquals(listOf("survives"), cluster.nodes.getValue("b").committedCommands)
    }

    @Test
    fun configurationAndMessagesRoundTripThroughJson() {
        val original = config("a", listOf(QuorumMember("a", "memory://a")))
        val json = Json { encodeDefaults = true }
        assertEquals(original, json.decodeFromString<KlestraConfig>(json.encodeToString(original)))
        val message: ConsensusMessage = ConsensusMessage.AppendEntries(1, 1, 0, 0,
            listOf(LogEntry(1, null), LogEntry(1, "hello")), 0)
        assertEquals(message, json.decodeFromString<ConsensusMessage>(json.encodeToString(message)))
    }

    @Test
    fun persistentStateRoundTripsThroughJsonAndRestoresEngine() {
        val cluster = TestCluster()
        cluster.elect("a")
        cluster.propose("a", "saved")
        val original = cluster.nodes.getValue("a")
        val json = Json { encodeDefaults = true }
        val encoded = json.encodeToString(original.persistentState())
        val decoded = json.decodeFromString<PersistentState>(encoded)
        assertEquals(original.persistentState(), decoded)
        val revived = ConsensusEngine(config("a", cluster.members), Random(1), decoded)
        assertEquals(original.currentTerm, revived.currentTerm)
        assertEquals(original.votedFor, revived.votedFor)
        assertEquals(original.log, revived.log)
        assertEquals(original.commitIndex, revived.commitIndex)
        assertEquals(original.committedCommands, revived.committedCommands)
    }

    @Test
    fun clusterRestartsWithPersistedStatesAndKeepsCommittedEntries() {
        val cluster = TestCluster()
        cluster.elect("a")
        cluster.propose("a", "durable")
        val saved = cluster.nodes.mapValues { it.value.persistentState() }
        val oldTerm = saved.values.maxOf { it.currentTerm }
        val restarted = TestCluster(initialStates = saved)
        restarted.nodes.values.forEach { assertEquals(oldTerm, it.currentTerm) }
        restarted.elect("a")
        assertEquals(oldTerm + 1, restarted.nodes.getValue("a").currentTerm)
        restarted.nodes.values.forEach {
            assertEquals(listOf("durable"), it.committedCommands)
        }
    }

    @Test
    fun jsonConfigWithExplicitElectionPolicyParses() {
        val json = """
            {
              "apiVersion": "klestra.kigawa.dev/v1alpha1",
              "kind": "KlestraConfig",
              "metadata": { "name": "klestra", "namespace": "klestra" },
              "spec": {
                "nodeId": "klestra-0",
                "members": [
                  { "id": "klestra-0", "endpoint": "memory://klestra-0", "voting": true }
                ],
                "electionPolicy": {
                  "type": "Automatic",
                  "minTimeoutMillis": 1500,
                  "maxTimeoutMillis": 3000,
                  "heartbeatIntervalMillis": 500
                }
              }
            }
        """.trimIndent()
        val config = Json { ignoreUnknownKeys = true }.decodeFromString<KlestraConfig>(json)
        val policy = assertIs<ElectionPolicy.Automatic>(config.spec.electionPolicy)
        assertEquals(1500L, policy.minTimeoutMillis)
        assertEquals(3000L, policy.maxTimeoutMillis)
        assertEquals(500L, policy.heartbeatIntervalMillis)
    }

    @Test
    fun invalidPersistentStatesAreRejected() {
        assertFailsWith<IllegalArgumentException> {
            PersistentState(currentTerm = 0, log = listOf(LogEntry(1, null)))
        }
        assertFailsWith<IllegalArgumentException> {
            PersistentState(currentTerm = 1, log = listOf(LogEntry(1, null)), commitIndex = 2)
        }
        assertFailsWith<IllegalArgumentException> {
            PersistentState(currentTerm = 1, log = listOf(LogEntry(2, "future")))
        }
        assertFailsWith<IllegalArgumentException> { PersistentState(currentTerm = -1) }
        val members = listOf(
            QuorumMember("a", "memory://a"),
            QuorumMember("b", "memory://b"),
            QuorumMember("c", "memory://c"),
        )
        assertFailsWith<IllegalArgumentException> {
            ConsensusEngine(config("a", members), Random(1), PersistentState(currentTerm = 1, votedFor = "unknown"))
        }
    }

    @Test
    fun invalidMembershipAndTimeoutsAreRejected() {
        assertFailsWith<IllegalArgumentException> { ElectionPolicy.Automatic(100, 50, 10) }
        assertFailsWith<IllegalArgumentException> { ElectionPolicy.Automatic(100, 200, 100) }
        assertFailsWith<IllegalArgumentException> { ElectionPolicy.Automatic(0, 200, 10) }
        assertFailsWith<IllegalArgumentException> { KlestraSpec("a", emptyList()) }
        assertFailsWith<IllegalArgumentException> {
            KlestraSpec("a", listOf(QuorumMember("a", "x"), QuorumMember("a", "y")))
        }
        assertFailsWith<IllegalArgumentException> {
            KlestraSpec("a", listOf(QuorumMember("a", "x", false)))
        }
    }

    companion object {
        private fun config(id: String, members: List<QuorumMember>) = KlestraConfig(
            ObjectMeta("test"), KlestraSpec(id, members, ElectionPolicy.Automatic(300, 300, 100)),
        )
    }
}
