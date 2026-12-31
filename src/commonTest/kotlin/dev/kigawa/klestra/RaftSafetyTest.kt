package dev.kigawa.klestra

import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * Randomized partitions, message loss and duplication, restarts and forced compaction, checked
 * against the Raft safety properties after every step.
 *
 * A node always restarts from its complete latest state. Raft only tolerates crashes when everything
 * a node acknowledged is durable; whether that holds is decided by the embedding application's
 * persistence, not by the engine.
 */
class RaftSafetyTest {
    @Test
    fun chaosKeepsSafetyAndTheClusterAlwaysRecovers() {
        repeat(500) { seed ->
            val random = Random(seed)
            val cluster = TestCluster(listOf("a", "b", "c", "d"), observers = setOf("d"),
                compaction = LogCompaction.Automatic(thresholdEntries = 5, keepEntries = 1))
            cluster.lossRate = 0.05
            var committed = emptyList<String>()
            var proposals = 0
            val leadersByTerm = mutableMapOf<Long, String>()

            fun check() {
                cluster.nodes.forEach { (id, node) ->
                    if (node.mode == AgentMode.LEADER) {
                        check(leadersByTerm[node.currentTerm] == null || leadersByTerm[node.currentTerm] == id) {
                            "seed $seed: two leaders in term ${node.currentTerm}"
                        }
                        leadersByTerm[node.currentTerm] = id
                    }
                    val commands = node.committedCommands
                    val shared = minOf(commands.size, committed.size)
                    check(commands.take(shared) == committed.take(shared)) {
                        "seed $seed: $id diverged from the committed history"
                    }
                    if (commands.size > committed.size) committed = commands
                    check(node.snapshotIndex <= node.commitIndex && node.commitIndex <= node.lastLogIndex) {
                        "seed $seed: $id has inconsistent indexes"
                    }
                }
            }

            repeat(400) {
                val ids = cluster.nodes.keys.toList()
                when (random.nextInt(100)) {
                    in 0..39 -> cluster.nodes.values.firstOrNull { it.mode == AgentMode.LEADER }?.let { leader ->
                        cluster.deliver(leader.nodeId, leader.propose("c${++proposals}"))
                    }
                    in 40..54 -> cluster.isolated = ids.filter { random.nextBoolean() }.toSet()
                    in 55..69 -> ids.random(random).let { id ->
                        cluster.deliver(id, cluster.nodes.getValue(id).tick(300))
                    }
                    in 70..84 -> ids.random(random).let { id ->
                        cluster.deliver(id, cluster.nodes.getValue(id).tick(100))
                    }
                    in 85..92 -> cluster.restart(ids.random(random))
                    else -> cluster.nodes.getValue(ids.random(random)).compactLog(random.nextInt(0, 3))
                }
                check()
            }

            // Heal: every node, however far behind, must reach the committed history.
            cluster.isolated = emptySet()
            cluster.lossRate = 0.0
            for (round in 0 until 300) {
                val leader = cluster.nodes.values.firstOrNull { it.mode == AgentMode.LEADER }
                if (leader != null) cluster.deliver(leader.nodeId, leader.tick(100))
                else cluster.nodes.keys.random(random).let { id ->
                    cluster.deliver(id, cluster.nodes.getValue(id).tick(300))
                }
                check()
                if (cluster.nodes.values.all { it.committedCommands == committed }) break
            }
            cluster.nodes.forEach { (id, node) ->
                assertEquals(committed, node.committedCommands, "seed $seed: $id did not catch up")
            }
        }
    }
}
