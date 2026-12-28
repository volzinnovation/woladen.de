package de.woladen.android.widget

import android.content.Context

object WoladenTripWidgetProvider {
    // Both builds stop at this boundary. Do not initialize a product widget.
    fun refresh(context: Context) { check(context === context.applicationContext) }
}
