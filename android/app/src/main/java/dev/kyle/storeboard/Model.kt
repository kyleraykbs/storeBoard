package dev.kyle.storeboard

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.text.format.DateUtils
import android.text.format.Formatter
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.time.Instant

/** Starts it again after the phone restarted or the app was updated. */
class Restarted : BroadcastReceiver() {
    override fun onReceive(ctx: Context, intent: Intent) {
        if (Engine.wanted(ctx)) runCatching { SyncService.start(ctx) }
    }
}

/** A store a machine offers this phone, or one it carries. */
data class Store(
    val name: String, val holders: List<String>, val from: List<String>,
    /** "off", "stream" or "local". */
    val mode: String,
    /** Set in the config, so not chosen here. */
    val declared: Boolean,
    /** This phone is one that keeps it in full for the others. */
    val holder: Boolean,
    /** The engine has it now. */
    val carried: Boolean,
    val files: Int, val arriving: Int, val conflicts: Int,
    /** A machine that has its bytes is connected. */
    val live: Boolean,
) {
    val line: String get() = when {
        !carried && mode != "off" -> "Getting it ready…"
        !carried -> "On ${(holders.ifEmpty { from }).joinToString()}"
        mode == "local" && arriving > 0 -> "$arriving of $files files still arriving"
        mode == "local" || holder -> "${count(files, "file")}, kept on this phone"
        !live -> "${count(files, "file")} · nobody who has them is connected"
        else -> "${count(files, "file")}, fetched as you open them"
    }
}

data class Peer(val name: String, val state: String, val endpoint: String, val error: String) {
    val up: Boolean get() = state == "connected"
    val line: String get() = when (state) {
        "connected" -> "Connected"
        "dialing" -> "Trying to reach it…"
        "backoff" -> "Can't be reached now. Tries again by itself"
        "unaddressed" -> "Connects to this phone when it can"
        else -> state
    }
}

/** What the screen shows, read off the main thread. */
data class Snap(
    val read: Boolean = false, val running: Boolean = false, val me: String = "", val stores: List<Store> = emptyList(), val peers: List<Peer> = emptyList(),
    val error: String = "", val version: String = "",
) {
    val carried: List<Store> get() = stores.filter { it.carried }
    val up: List<Peer> get() = peers.filter { it.up }
}

fun count(n: Int, one: String) = if (n == 1) "1 $one" else "%,d %ss".format(n, one)

fun JSONArray?.objects(): List<JSONObject> = if (this == null) emptyList() else (0 until length()).mapNotNull { optJSONObject(it) }
private fun JSONArray?.strings(): List<String> = if (this == null) emptyList() else (0 until length()).map { getString(it) }
private fun parse(s: String) = s.takeIf { it.isNotEmpty() }?.let { runCatching { JSONObject(it) }.getOrNull() }

fun snapshot(): Snap {
    val st = parse(Engine.status()) ?: return Snap(read = true, error = Engine.lastError ?: "")
    val me = st.optString("peer")
    val peers = st.optJSONArray("connections").objects()
        .map { Peer(it.optString("peer"), it.optString("state"), it.optString("endpoint"), it.optString("error")) }.sortedBy { it.name }
    val up = peers.filter { it.up }.map { it.name }.toSet()
    val sync = st.optJSONArray("sync").objects().associateBy { it.optString("store") }
    val offers = parse(Engine.offers())?.optJSONArray("offers").objects()
    val modes = st.optJSONArray("stores").objects().associate { it.optString("name") to it.optString("sync") }
    val stores = offers.map { o ->
        val name = o.optString("name")
        val s = sync[name]
        val holders = o.optJSONArray("holders").strings()
        Store(
            name, holders, o.optJSONArray("from").strings(), o.optString("mode"), o.optString("carried") == "declared", me in holders, s != null,
            s?.optInt("entries") ?: 0, s?.optInt("pending") ?: 0, s?.optInt("conflicts") ?: 0, holders.isEmpty() || holders.any { it in up },
        )
    } + sync.filterKeys { k -> offers.none { it.optString("name") == k } }.map { (name, s) ->
        // Carried because the config says so, and offered by nobody.
        val stream = modes[name] == "stream"
        Store(name, emptyList(), emptyList(), if (stream) "stream" else "local", true, false, true, s.optInt("entries"), s.optInt("pending"), s.optInt("conflicts"), true)
    }
    return Snap(true, true, me, stores.sortedBy { it.name.lowercase() }, peers, Engine.lastError ?: "", st.optString("version"))
}

/** A file or folder in a store. */
data class Entry(val store: String, val path: String, val name: String, val dir: Boolean, val size: Long, val time: Long, val here: Boolean) {
    val id: String get() = if (path.isEmpty()) store else "$store/$path"
    val ext: String get() = name.substringAfterLast('.', "").lowercase()
}

/** What is in a folder: folders first, then by name. Throws what the engine says. */
fun list(store: String, dir: String): List<Entry> = JSONArray(Engine.browse(store, dir)).objects().map {
    val at = runCatching { Instant.parse(it.optString("mtime")).toEpochMilli() }.getOrDefault(0L)
    Entry(store, it.optString("path"), it.optString("name"), it.optBoolean("dir"), it.optLong("size"), maxOf(at, 0L), it.optBoolean("local"))
}.sortedWith(compareBy({ !it.dir }, { it.name.lowercase() }))

fun size(ctx: Context, n: Long): String = Formatter.formatShortFileSize(ctx, n)

fun day(ctx: Context, at: Long): String =
    if (at <= 0) "" else DateUtils.formatDateTime(ctx, at, DateUtils.FORMAT_SHOW_DATE or DateUtils.FORMAT_ABBREV_MONTH)

fun moment(ctx: Context, at: Long): String =
    if (at <= 0) "" else DateUtils.formatDateTime(ctx, at, DateUtils.FORMAT_SHOW_DATE or DateUtils.FORMAT_SHOW_TIME or DateUtils.FORMAT_ABBREV_MONTH)

/** A name Storeboard accepts for a machine: letters, digits, '-', '_', '.'. */
fun validName(s: String) = s.isNotEmpty() && !s.startsWith(".") && s.all { it.isLetterOrDigit() || it in "-_." }

/** Where [store] and [folder] are, as people read it. */
fun place(store: String, folder: String) = if (folder.isEmpty()) store else "$store / ${folder.replace("/", " / ")}"

/** The tail of the log, without reading a file that grows without bound. */
fun logTail(ctx: Context): String {
    val file: File = Engine.logFile(ctx)
    if (!file.exists()) return ""
    return runCatching {
        file.inputStream().use { input ->
            input.skip(maxOf(0L, file.length() - 32 * 1024))
            input.bufferedReader().readLines().takeLast(80).joinToString("\n")
        }
    }.getOrElse { "Couldn't read it: ${it.message}" }
}
