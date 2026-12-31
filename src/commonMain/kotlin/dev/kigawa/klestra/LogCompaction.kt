package dev.kigawa.klestra

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

@Serializable
sealed class LogCompaction {
    @Serializable
    @SerialName("Disabled")
    object Disabled : LogCompaction()

    /**
     * Once the log holds [thresholdEntries] entries, committed entries are folded into a snapshot
     * and only the newest [keepEntries] entries stay in the log. Compacted commands remain visible
     * through committedCommands.
     */
    @Serializable
    @SerialName("Automatic")
    data class Automatic(
        val thresholdEntries: Int = 1024,
        val keepEntries: Int = 128,
    ) : LogCompaction() {
        init {
            require(keepEntries >= 0) { "keepEntries must be non-negative" }
            require(thresholdEntries > keepEntries) { "thresholdEntries must exceed keepEntries" }
        }
    }
}
