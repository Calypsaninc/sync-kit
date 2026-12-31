package com.calypsan.synckit.outbox

import kotlin.time.Duration

/** What one [Outbox.sendWave] came to. */
data class Wave(
    /**
     * The items whose edit the server accepted. The device should read them again, once no other edit of theirs is
     * waiting: it left the server's version alone until now.
     */
    val sent: List<ItemRef> = [],
    /** Edits the server never judged. They stay, at no cost, until it can be reached. */
    val unanswered: Int = 0,
    /** Edits the server had trouble with. They wait for another try. */
    val troubled: Int = 0,
    /** Edits that will not be sent again unless the person asks. */
    val givenUp: Int = 0,
    /** Every edit still waiting, those behind another edit of the same item included. */
    val stillWaiting: Int = 0,
    /** When it is worth trying again although nothing else has changed; null when only a connection or a new edit would help. */
    val retryIn: Duration? = null,
)
