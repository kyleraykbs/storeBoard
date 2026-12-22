package dev.kyle.storeboard

import android.content.Context
import android.net.Uri
import android.provider.OpenableColumns
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch
import java.io.File
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

/** Where files shared into Storeboard went last: a store and a folder in it. */
object SharedFiles {
    private fun prefs(ctx: Context) = ctx.getSharedPreferences("shared-files", Context.MODE_PRIVATE)

    fun target(ctx: Context): Pair<String, String>? {
        val store = prefs(ctx).getString("store", "") ?: ""
        return if (store.isEmpty()) null else store to (prefs(ctx).getString("folder", "") ?: "")
    }

    fun set(ctx: Context, store: String, folder: String) {
        prefs(ctx).edit().putString("store", store).putString("folder", folder.trim('/')).apply()
    }
}

/** What someone wants to put in a store: files another app holds, or a text. */
data class Parcel(val uris: List<Uri> = emptyList(), val text: String = "")

/**
 * Files on their way into a store, which goes on when the screen closes. The
 * engine writes into its own directories and deals in paths, so each file is
 * copied in first; the engine copies again, never moves, so that copy is this
 * side's to delete whether or not it went well.
 */
object Outbox {
    data class State(val done: Int, val all: Int, val name: String, val to: String)

    /** The send under way, or null. */
    var state by mutableStateOf<State?>(null)
        private set

    /** What the last send came to, once, for the screen to say. */
    var said by mutableStateOf<Pair<String, Boolean>?>(null)

    /** Counts up when files were added: an open folder reads itself again. */
    var changes by mutableStateOf(0)

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val one = kotlinx.coroutines.sync.Mutex()

    fun send(ctx: Context, parcel: Parcel, store: String, folder: String) {
        val app = ctx.applicationContext
        val to = place(store, folder)
        scope.launch {
            one.lock()
            try {
                val all = parcel.uris.size + if (parcel.text.isNotEmpty()) 1 else 0
                state = State(0, all, "", to)
                // On a cold start a share arrives before the service has
                // brought the engine up; wait for it rather than failing.
                if (!Engine.awaitRunning()) throw IllegalStateException(Engine.lastError ?: "Storeboard isn't running")
                var last = ""
                val failed = mutableListOf<String>()
                if (parcel.text.isNotEmpty()) {
                    last = "Note ${LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH.mm.ss"))}.txt"
                    put(app, last, store, folder) { it.writeText(parcel.text + "\n") }
                }
                parcel.uris.forEachIndexed { i, uri ->
                    val name = displayName(app, uri)
                    last = name
                    state = State(i, all, name, to)
                    runCatching {
                        put(app, name, store, folder) { f ->
                            app.contentResolver.openInputStream(uri)!!.use { input -> f.outputStream().use { input.copyTo(it) } }
                        }
                    }.onFailure { failed += "$name: ${it.message}" }
                    changes++
                }
                said = when {
                    failed.isNotEmpty() -> "Couldn't add ${failed.joinToString("; ")}" to false
                    all == 1 -> "Added $last to $to" to true
                    else -> "Added $all files to $to" to true
                }
            } catch (e: Exception) {
                said = "Couldn't add it: ${e.message}" to false
            } finally {
                state = null
                changes++
                one.unlock()
            }
        }
    }

    private fun put(ctx: Context, name: String, store: String, folder: String, fill: (File) -> Unit) {
        val copy = File(File(ctx.cacheDir, "shared").apply { mkdirs() }, name)
        try {
            fill(copy)
            Engine.send(store, copy, if (folder.isEmpty()) name else "$folder/$name")
        } finally {
            copy.delete()
        }
    }

    fun displayName(ctx: Context, uri: Uri): String {
        runCatching {
            ctx.contentResolver.query(uri, arrayOf(OpenableColumns.DISPLAY_NAME), null, null, null)?.use { c ->
                if (c.moveToFirst()) c.getString(0)?.let { return File(it).name }
            }
        }
        return uri.lastPathSegment?.let { File(it).name }?.takeIf { it.isNotEmpty() } ?: "shared-file"
    }
}
