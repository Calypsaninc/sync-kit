package com.calypsan.synckit.outbox

/** What came of [Outbox.takeBack]. */
enum class TakeBack {
    /** The server never had the edit, and it is gone. */
    TAKEN_BACK,

    /** The server may have made the change, so nothing was touched. Undo it with an edit of its own. */
    MAY_HAVE_LANDED,

    /** It is no longer queued: the server accepted it, or it was let go of. Nothing was touched. */
    NOT_QUEUED,
}
