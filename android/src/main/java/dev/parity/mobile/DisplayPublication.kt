package dev.parity.mobile

import android.view.Choreographer

/** Main-thread scheduler. State is published only when there is work for an actual display frame. */
internal class DisplayPublication(private val publish: () -> Unit) {
    private var requested = false
    private val callback = Choreographer.FrameCallback {
        requested = false
        publish()
    }

    fun request() {
        if (requested) return
        requested = true
        Choreographer.getInstance().postFrameCallback(callback)
    }

    fun cancel() {
        if (!requested) return
        requested = false
        Choreographer.getInstance().removeFrameCallback(callback)
    }
}
