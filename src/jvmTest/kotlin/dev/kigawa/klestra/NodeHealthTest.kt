package dev.kigawa.klestra

import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class NodeHealthTest {
    private val voters = setOf("a", "b", "c")
    private val heartbeat = ConsensusMessage.AppendEntries(term = 3, requestId = 1, prevLogIndex = 5,
        prevLogTerm = 2, entries = emptyList(), leaderCommit = 5)
    private val answer = ConsensusMessage.AppendResponse(term = 3, requestId = 1, success = true, matchIndex = 5)

    private fun health(nodeId: String = "a", quorum: Int = 2) =
        NodeHealth(nodeId, voters, quorumSize = quorum, windowNanos = 1_000)

    @Test
    fun followerIsReadyOnlyWhileLeaderHeartbeatsAreFresh() {
        val health = health()
        assertFalse(health.ready(AgentMode.FOLLOWER, now = 0))
        health.record("b", heartbeat, AgentMode.FOLLOWER, currentTerm = 3, now = 100)
        assertTrue(health.ready(AgentMode.FOLLOWER, now = 100))
        assertTrue(health.ready(AgentMode.FOLLOWER, now = 1_100))
        assertFalse(health.ready(AgentMode.FOLLOWER, now = 1_101)) // heartbeat missed for too long
    }

    @Test
    fun votesStaleTermsAndObserversDoNotMarkAFollowerReady() {
        val health = health()
        health.record("b", ConsensusMessage.RequestVote(3, 10, 3), AgentMode.FOLLOWER, currentTerm = 3, now = 100)
        health.record("b", heartbeat.copy(term = 2), AgentMode.FOLLOWER, currentTerm = 3, now = 100)
        health.record("d", heartbeat, AgentMode.FOLLOWER, currentTerm = 3, now = 100) // observer, not a voter
        assertFalse(health.ready(AgentMode.FOLLOWER, now = 100))
        health.record("b", ConsensusMessage.InstallSnapshot(3, 1, 5, 2, emptyList()),
            AgentMode.FOLLOWER, currentTerm = 3, now = 200)
        assertTrue(health.ready(AgentMode.FOLLOWER, now = 200))
    }

    @Test
    fun leaderIsReadyWhileAQuorumAnswersAndStopsWhenCutOff() {
        val health = health()
        assertFalse(health.ready(AgentMode.LEADER, now = 0)) // self alone is not a quorum of three
        health.record("b", answer, AgentMode.LEADER, currentTerm = 3, now = 100)
        assertTrue(health.ready(AgentMode.LEADER, now = 1_100))
        assertFalse(health.ready(AgentMode.LEADER, now = 1_101)) // b stopped answering
        health.record("c", answer, AgentMode.LEADER, currentTerm = 3, now = 1_200)
        assertTrue(health.ready(AgentMode.LEADER, now = 1_200))
    }

    @Test
    fun answersCountOnlyForTheCurrentTermWhileLeading() {
        val health = health()
        health.record("b", answer, AgentMode.CANDIDATE, currentTerm = 3, now = 100)
        health.record("b", answer.copy(term = 2), AgentMode.LEADER, currentTerm = 3, now = 100)
        assertFalse(health.ready(AgentMode.LEADER, now = 100))
    }

    @Test
    fun observerAndSingleVoterRules() {
        val observer = health(nodeId = "d")
        observer.record("b", heartbeat, AgentMode.OBSERVER, currentTerm = 3, now = 100)
        assertTrue(observer.ready(AgentMode.OBSERVER, now = 100))

        val alone = NodeHealth("a", setOf("a"), quorumSize = 1, windowNanos = 1_000)
        assertTrue(alone.ready(AgentMode.LEADER, now = 0))
        assertFalse(alone.ready(AgentMode.FOLLOWER, now = 0)) // a follower still needs a leader
    }
}
