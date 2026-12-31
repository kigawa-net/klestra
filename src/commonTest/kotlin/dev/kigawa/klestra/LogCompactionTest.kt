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

class LogCompactionTest {
    private val compacting = LogCompaction.Automatic(thresholdEntries = 8, keepEntries = 2)
    private val commands = (1..20).map { "cmd-$it" }

    /** Elects "a" and commits twenty commands, which forces several rounds of compaction. */
    private fun filledCluster() = TestCluster(compaction = compacting).also { cluster ->
        cluster.elect("a")
        commands.forEach { cluster.propose("a", it) }
    }

    @Test
    fun compactionKeepsCommittedCommandsAndBoundsTheLog() {
        val cluster = filledCluster()
        val leader = cluster.nodes.getValue("a")
        assertTrue(leader.snapshotIndex > 0)
        assertTrue(leader.log.size <= compacting.thresholdEntries)
        assertEquals(21, leader.lastLogIndex) // leader no-op plus twenty commands
        assertEquals(21, leader.commitIndex)
        cluster.nodes.values.forEach { assertEquals(commands, it.committedCommands) }
    }

    @Test
    fun explicitCompactionKeepsTheRequestedTailAndIsIdempotent() {
        val cluster = TestCluster()
        cluster.elect("a")
        commands.take(5).forEach { cluster.propose("a", it) }
        val leader = cluster.nodes.getValue("a")
        assertFalse(leader.compactLog(keepEntries = 10))
        assertTrue(leader.compactLog(keepEntries = 2))
        assertEquals(4, leader.snapshotIndex)
        assertEquals(2, leader.log.size)
        assertEquals(commands.take(5), leader.committedCommands)
        assertFalse(leader.compactLog(keepEntries = 2))
    }

    @Test
    fun disabledCompactionKeepsTheWholeLog() {
        val cluster = TestCluster(compaction = LogCompaction.Disabled)
        cluster.elect("a")
        commands.forEach { cluster.propose("a", it) }
        val leader = cluster.nodes.getValue("a")
        assertEquals(0, leader.snapshotIndex)
        assertEquals(21, leader.log.size)
        assertEquals(commands, leader.committedCommands)
    }

    @Test
    fun laggingFollowerIsRepairedWithSnapshot() {
        val cluster = TestCluster(compaction = compacting)
        cluster.elect("a")
        cluster.isolated = setOf("c")
        commands.forEach { cluster.propose("a", it) }
        val leader = cluster.nodes.getValue("a")
        val follower = cluster.nodes.getValue("c")
        assertTrue(leader.snapshotIndex > follower.commitIndex)
        cluster.isolated = emptySet()

        val heartbeat = leader.tick(100)
        val snapshot = heartbeat.filter { it.to == "c" }.map { it.message }
            .filterIsInstance<ConsensusMessage.InstallSnapshot>().single()
        assertEquals(leader.snapshotIndex, snapshot.lastIncludedIndex)
        cluster.deliver("a", heartbeat)

        assertEquals(commands, follower.committedCommands)
        assertEquals(leader.commitIndex, follower.commitIndex)
        assertEquals(leader.log, follower.log)
    }

    @Test
    fun nodeThatLostItsStateIsRepairedBySnapshot() {
        val cluster = filledCluster()
        cluster.restart("c", PersistentState())
        cluster.heartbeat("a")
        val leader = cluster.nodes.getValue("a")
        assertEquals(commands, cluster.nodes.getValue("c").committedCommands)
        assertEquals(leader.commitIndex, cluster.nodes.getValue("c").commitIndex)
    }

    @Test
    fun followerAheadOfTheLeadersSnapshotStillAcceptsAppends() {
        val cluster = TestCluster()
        cluster.elect("a")
        commands.forEach { cluster.propose("a", it) }
        val leader = cluster.nodes.getValue("a")
        assertTrue(leader.compactLog(3))
        // c restores an ancient state although the leader still believes c is fully in sync.
        cluster.restart("c", PersistentState(currentTerm = 1, votedFor = "a",
            log = listOf(LogEntry(1, null)), commitIndex = 1))
        val follower = cluster.nodes.getValue("c")
        val lost = follower.receive("a", leader.tick(100).first { it.to == "c" }.message).single()
        assertFalse(assertIs<ConsensusMessage.AppendResponse>(lost.message).success)
        val snapshot = leader.receive("c", lost.message).single()
        assertEquals(18, assertIs<ConsensusMessage.InstallSnapshot>(snapshot.message).lastIncludedIndex)
        val applied = follower.receive("a", snapshot.message).single()
        val append = assertIs<ConsensusMessage.AppendEntries>(leader.receive("c", applied.message).single().message)
        // c takes the entries and folds its whole log, but the leader never hears about either.
        follower.receive("a", append)
        assertTrue(follower.compactLog(0))
        assertEquals(21, follower.snapshotIndex)

        // The leader now replicates from before c's snapshot, across its boundary.
        cluster.propose("a", "after")
        assertEquals(AgentMode.LEADER, leader.mode)
        assertEquals(commands + "after", follower.committedCommands)
        assertEquals(leader.committedCommands, follower.committedCommands)
        assertEquals(leader.commitIndex, follower.commitIndex)
    }

    @Test
    fun snapshotTheFollowerAlreadyHasIsAnsweredWithItsCommittedMatch() {
        val cluster = TestCluster()
        cluster.elect("a")
        commands.forEach { cluster.propose("a", it) }
        val leader = cluster.nodes.getValue("a")
        val follower = cluster.nodes.getValue("c")
        assertTrue(leader.compactLog(3))
        // The leader is told that c only matched up to 18, then folds all but two entries.
        val heartbeat = assertIs<ConsensusMessage.AppendEntries>(leader.tick(100).first { it.to == "c" }.message)
        leader.receive("c", ConsensusMessage.AppendResponse(leader.currentTerm, heartbeat.requestId, false, 18))
        assertTrue(leader.compactLog(2))
        assertEquals(19, leader.snapshotIndex)

        val stale = leader.tick(100).first { it.to == "c" }.message
        assertEquals(19, assertIs<ConsensusMessage.InstallSnapshot>(stale).lastIncludedIndex)
        val kept = follower.receive("a", stale).single()
        assertEquals(21, assertIs<ConsensusMessage.AppendResponse>(kept.message).matchIndex)
        assertTrue(leader.receive("c", kept.message).isEmpty()) // nothing is left to send

        // The leader resumes right after c's committed end instead of repeating the snapshot.
        val replication = leader.propose("after")
        assertEquals(21, assertIs<ConsensusMessage.AppendEntries>(replication.first { it.to == "c" }.message).prevLogIndex)
        cluster.deliver("a", replication)
        assertEquals(commands + "after", follower.committedCommands)
        assertEquals(leader.commitIndex, follower.commitIndex)
    }

    @Test
    fun snapshotSurvivesRestartAndTheClusterKeepsCommitting() {
        val saved = filledCluster().nodes.mapValues { it.value.persistentState() }
        assertTrue(saved.values.all { it.snapshotIndex > 0 && it.snapshotCommands.isNotEmpty() })

        val restarted = TestCluster(initialStates = saved, compaction = compacting)
        restarted.nodes.values.forEach { assertEquals(commands, it.committedCommands) }
        restarted.elect("b")
        assertEquals(AgentMode.LEADER, restarted.nodes.getValue("b").mode)
        restarted.propose("b", "after")
        restarted.nodes.values.forEach { assertEquals(commands + "after", it.committedCommands) }
    }

    @Test
    fun persistentStateWithSnapshotRoundTripsThroughJson() {
        val cluster = filledCluster()
        val leader = cluster.nodes.getValue("a")
        val json = Json { encodeDefaults = true }
        val decoded = json.decodeFromString<PersistentState>(json.encodeToString(leader.persistentState()))
        assertEquals(leader.persistentState(), decoded)
        val revived = ConsensusEngine(
            KlestraConfig(ObjectMeta("test"), KlestraSpec("a", cluster.members)), Random(1), decoded,
        )
        assertEquals(leader.snapshotIndex, revived.snapshotIndex)
        assertEquals(leader.log, revived.log)
        assertEquals(leader.committedCommands, revived.committedCommands)
    }

    @Test
    fun failedAppendReportsTheLocalEndSoTheLeaderJumpsThere() {
        val cluster = TestCluster()
        cluster.elect("a")
        commands.take(10).forEach { cluster.propose("a", it) }
        val leader = cluster.nodes.getValue("a")
        // c kept only the leader no-op, as after restoring a truncated log.
        cluster.restart("c", PersistentState(currentTerm = 1, votedFor = "a",
            log = listOf(LogEntry(1, null)), commitIndex = 1))

        val heartbeat = leader.tick(100)
        val reply = cluster.nodes.getValue("c").receive("a", heartbeat.first { it.to == "c" }.message).single()
        assertEquals(1, assertIs<ConsensusMessage.AppendResponse>(reply.message).matchIndex)
        cluster.deliver("c", listOf(reply))
        cluster.deliver("a", heartbeat.filter { it.to == "b" })
        assertEquals(leader.committedCommands, cluster.nodes.getValue("c").committedCommands)
    }

    @Test
    fun snapshotMessagesAndCompactionSettingsRoundTripThroughJson() {
        val json = Json { encodeDefaults = true }
        val snapshot: ConsensusMessage = ConsensusMessage.InstallSnapshot(3, 9, 18, 2, listOf("a", "b"))
        assertEquals(snapshot, json.decodeFromString<ConsensusMessage>(json.encodeToString(snapshot)))
        val config = """{"apiVersion":"klestra.kigawa.dev/v1alpha1","kind":"KlestraConfig","metadata":{"name":"t"},
            "spec":{"nodeId":"a","members":[{"id":"a","endpoint":"memory://a"}],
            "logCompaction":{"type":"Automatic","thresholdEntries":256,"keepEntries":32}}}""".trimIndent()
        assertEquals(LogCompaction.Automatic(256, 32), json.decodeFromString<KlestraConfig>(config).spec.logCompaction)
        assertEquals(LogCompaction.Disabled, json.decodeFromString<LogCompaction>("""{"type":"Disabled"}"""))
    }

    @Test
    fun stateWrittenBeforeCompactionExistedStillLoads() {
        val legacy = """{"currentTerm":5,"votedFor":"a","log":[{"term":3,"command":"x"}],"commitIndex":1}"""
        val state = Json { ignoreUnknownKeys = true }.decodeFromString<PersistentState>(legacy)
        assertEquals(PersistentState(5, "a", listOf(LogEntry(3, "x")), 1), state)
        assertEquals(listOf("x"), ConsensusEngine(
            KlestraConfig(ObjectMeta("test"), KlestraSpec("a", listOf(QuorumMember("a", "memory://a")))),
            Random(1), state,
        ).committedCommands)
    }

    @Test
    fun invalidSnapshotsAndCompactionSettingsAreRejected() {
        assertFailsWith<IllegalArgumentException> { PersistentState(snapshotIndex = 1, snapshotTerm = 0) }
        assertFailsWith<IllegalArgumentException> { PersistentState(currentTerm = 1, snapshotIndex = 1, snapshotTerm = 1) }
        assertFailsWith<IllegalArgumentException> {
            PersistentState(currentTerm = 1, snapshotIndex = 1, snapshotTerm = 2, commitIndex = 1)
        }
        assertFailsWith<IllegalArgumentException> { LogCompaction.Automatic(thresholdEntries = 4, keepEntries = 4) }
        assertFailsWith<IllegalArgumentException> { LogCompaction.Automatic(thresholdEntries = 4, keepEntries = -1) }
    }

    @Test
    fun staleForeignAndEmptySnapshotsChangeNothing() {
        val cluster = TestCluster()
        cluster.elect("a")
        val follower = cluster.nodes.getValue("c")
        val before = follower.persistentState()
        follower.receive("b", ConsensusMessage.RequestVote(3, 0, 0)) // advances the term without granting
        val stale = follower.receive("a", ConsensusMessage.InstallSnapshot(1, 7, 1, 1, listOf("x"))).single().message
        assertFalse(assertIs<ConsensusMessage.AppendResponse>(stale).success)
        assertEquals(3, follower.currentTerm)
        val empty = follower.receive("a", ConsensusMessage.InstallSnapshot(3, 8, 0, 0, emptyList())).single().message
        assertFalse(assertIs<ConsensusMessage.AppendResponse>(empty).success)
        assertEquals(before.copy(currentTerm = 3, votedFor = null), follower.persistentState())

        val observed = TestCluster(listOf("a", "b", "c", "d"), observers = setOf("d"))
        observed.elect("a")
        val observerSnapshot = ConsensusMessage.InstallSnapshot(1, 9, 1, 1, listOf("x"))
        assertTrue(observed.nodes.getValue("c").receive("d", observerSnapshot).isEmpty())
        // An observer may receive a snapshot from the leader; index 1 is already committed here.
        assertTrue(assertIs<ConsensusMessage.AppendResponse>(
            observed.nodes.getValue("d").receive("a", observerSnapshot).single().message).success)
    }
}
