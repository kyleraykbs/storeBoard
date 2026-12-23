package dev.kyle.storeboard

import android.content.ClipData
import android.content.Context
import android.content.Intent
import android.graphics.Bitmap
import android.graphics.BitmapFactory
import android.media.ExifInterface
import android.net.Uri
import android.provider.DocumentsContract
import android.util.LruCache
import android.webkit.MimeTypeMap
import androidx.activity.compose.BackHandler
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.animation.animateColorAsState
import androidx.compose.foundation.Image
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.itemsIndexed
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.selection.toggleable
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.rounded.ArrowBack
import androidx.compose.material.icons.automirrored.rounded.InsertDriveFile
import androidx.compose.material.icons.automirrored.rounded.OpenInNew
import androidx.compose.material.icons.rounded.Add
import androidx.compose.material.icons.rounded.Close
import androidx.compose.material.icons.rounded.CloudQueue
import androidx.compose.material.icons.rounded.Code
import androidx.compose.material.icons.rounded.CreateNewFolder
import androidx.compose.material.icons.rounded.DeleteOutline
import androidx.compose.material.icons.rounded.Description
import androidx.compose.material.icons.rounded.Download
import androidx.compose.material.icons.rounded.DriveFileRenameOutline
import androidx.compose.material.icons.rounded.Folder
import androidx.compose.material.icons.rounded.FolderZip
import androidx.compose.material.icons.rounded.History
import androidx.compose.material.icons.rounded.Image
import androidx.compose.material.icons.rounded.Inventory2
import androidx.compose.material.icons.rounded.MusicNote
import androidx.compose.material.icons.rounded.Movie
import androidx.compose.material.icons.rounded.PhoneAndroid
import androidx.compose.material.icons.rounded.PictureAsPdf
import androidx.compose.material.icons.rounded.Search
import androidx.compose.material.icons.rounded.Share
import androidx.compose.material.icons.rounded.Tune
import androidx.compose.material.icons.rounded.UploadFile
import androidx.compose.material3.Button
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.ExtendedFloatingActionButton
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Scaffold
import androidx.compose.material3.SnackbarHost
import androidx.compose.material3.SnackbarHostState
import androidx.compose.material3.Surface
import androidx.compose.material3.Switch
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.TopAppBar
import androidx.compose.material3.TopAppBarDefaults
import androidx.compose.material3.rememberTopAppBarState
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.produceState
import androidx.compose.runtime.remember
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Shape
import androidx.compose.ui.graphics.asImageBitmap
import androidx.compose.ui.graphics.vector.ImageVector
import androidx.compose.ui.input.nestedscroll.nestedScroll
import androidx.compose.ui.layout.ContentScale
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import org.json.JSONObject
import java.io.ByteArrayInputStream
import java.time.Instant

/** The first page: whether it is on, what needs someone, and the stores. */
@Composable
fun StoresPage(snap: Snap, ui: Ui, act: Act, modifier: Modifier, onOpen: (String) -> Unit) {
    var about by rememberSaveable { mutableStateOf("") }
    Page(modifier) {
        MainSwitch(snap, ui, act)
        Status(ui, snap)
        val (mine, rest) = snap.stores.partition { it.carried || it.mode != "off" }
        // A program's own store is called program.what: nothing in it is for people to open.
        val (programs, others) = rest.partition { '.' in it.name }
        Group("On this phone", rows = mine.map { st ->
            { s -> Item(s, st.name, st.line, if (st.mode == "local" || st.holder) Icons.Rounded.PhoneAndroid else Icons.Rounded.CloudQueue, tint = MaterialTheme.colorScheme.primary, chevron = true, onClick = { if (st.carried) onOpen(st.name) else about = st.name }) }
        })
        Group("Also yours", if (mine.isEmpty()) "Stream one to open its files from here, or keep it on the phone for when you're offline." else "", others.map { st ->
            { s -> Item(s, st.name, st.line, Icons.Rounded.Inventory2, chevron = true, onClick = { about = st.name }) }
        })
        Group("Used by programs", rows = programs.map { st ->
            { s -> Item(s, st.name, st.line, Icons.Rounded.Inventory2, chevron = true, onClick = { about = st.name }) }
        })
        if (snap.running && snap.stores.isEmpty()) {
            if (snap.up.isEmpty()) Blank(Icons.Rounded.Inventory2, "Waiting for your machines", "Their stores show up here once one of them connects.")
            else Blank(Icons.Rounded.Inventory2, "No stores for this phone yet", "On ${snap.up.first().name}, put ${snap.me} in a group with the stores it should have.")
        }
    }
    snap.stores.firstOrNull { it.name == about }?.let { StoreSheet(it, act) { about = "" } }
}

@Composable
private fun MainSwitch(snap: Snap, ui: Ui, act: Act) {
    val c = MaterialTheme.colorScheme
    val on = snap.running
    val back by animateColorAsState(if (on) c.primaryContainer else c.surfaceContainerHigh, label = "switch")
    val ready = snap.read && ui.busy.isEmpty()
    Surface(shape = RoundedCornerShape(28.dp), color = back, contentColor = if (on) c.onPrimaryContainer else c.onSurface, modifier = Modifier.fillMaxWidth()) {
        Row(Modifier.toggleable(on, ready, Role.Switch) { act.turn(it) }.padding(24.dp), verticalAlignment = Alignment.CenterVertically) {
            Column(Modifier.weight(1f)) {
                Text(if (on) "On" else "Off", style = MaterialTheme.typography.displaySmall)
                Text(
                    when {
                        !on -> "Your files stay where they are"
                        snap.up.isNotEmpty() -> "Connected to ${snap.up.joinToString { it.name }}"
                        else -> "Looking for your machines"
                    },
                    style = MaterialTheme.typography.bodyLarge,
                )
            }
            Switch(on, null, enabled = ready)
        }
    }
}

/** A step under way, files being added, and what went wrong. */
@Composable
private fun Status(ui: Ui, snap: Snap) {
    Working(ui.busy)
    Outbox.state?.let { o ->
        Column(Modifier.padding(horizontal = 8.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
            Text(if (o.all > 1) "Adding ${o.done + 1} of ${o.all} to ${o.to}" else "Adding ${o.name} to ${o.to}", style = MaterialTheme.typography.bodyMedium)
            if (o.all > 1) LinearProgressIndicator({ o.done.toFloat() / o.all }, Modifier.fillMaxWidth()) else LinearProgressIndicator(Modifier.fillMaxWidth())
        }
    }
    val problem = ui.problem.ifEmpty { snap.error }
    if (problem.isNotEmpty()) Notice("That didn't work", problem, action = if (ui.problem.isNotEmpty()) "OK" else "", onAction = { ui.problem = "" })
}

/** What this phone does with a store. */
@Composable
fun StoreSheet(st: Store, act: Act, onClose: () -> Unit) {
    var dropping by remember { mutableStateOf(false) }
    val fixed = st.declared || st.holder
    Sheet(st.name, st.line, onClose) {
        val pick = { mode: String ->
            if (mode == "off" && st.mode == "local") dropping = true
            else {
                if (mode != st.mode) act.choose(st.name, mode)
                onClose()
            }
        }
        Group("On this phone", if (st.declared) "Set in this phone's config." else if (st.holder) "This phone is one of the machines that keep it, so it has it in full." else "", listOf(
            { s -> ChoiceItem(s, "Not on this phone", "Its files stay on your other machines", st.mode == "off", !fixed) { pick("off") } },
            { s -> ChoiceItem(s, "Stream", "See everything; a file is fetched when you open it", st.mode == "stream" && !st.holder, !fixed) { pick("stream") } },
            { s -> ChoiceItem(s, "Keep", "A full copy here, for when you're offline", st.mode == "local" || st.holder, !fixed) { pick("local") } },
        ))
        if (st.conflicts > 0) Notice("${count(st.conflicts, "file")} changed in two places", "Both versions are kept: look for names with “conflict” in them.", error = false)
        if (st.holders.isNotEmpty()) Text("Kept in full on ${st.holders.joinToString()}.", Modifier.padding(horizontal = 8.dp), style = MaterialTheme.typography.bodySmall, color = MaterialTheme.colorScheme.onSurfaceVariant)
    }
    if (dropping) Confirm(
        "Take ${st.name} off this phone?", "Your other machines keep their copies. Anything this phone hasn't finished sending goes no further.", "Take off",
        onYes = { dropping = false; act.choose(st.name, "off"); onClose() }, onNo = { dropping = false },
    )
}

private fun split(at: String) = at.substringBefore('/') to at.substringAfter('/', "")

/** One folder of a store. */
@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun FolderScreen(at: String, snap: Snap, ui: Ui, act: Act, snack: SnackbarHostState, onOpen: (String) -> Unit) {
    val ctx = LocalContext.current
    val (store, dir) = split(at)
    val up = { onOpen(if (dir.isEmpty()) "" else at.substringBeforeLast('/')) }
    var entries by remember(at) { mutableStateOf<List<Entry>?>(null) }
    var why by remember(at) { mutableStateOf("") }
    var find by rememberSaveable(at) { mutableStateOf<String?>(null) }
    var picked by remember(at) { mutableStateOf<Entry?>(null) }
    var adding by remember { mutableStateOf(false) }
    var naming by remember { mutableStateOf(false) }
    var about by remember { mutableStateOf(false) }
    var hidden by rememberSaveable(at) { mutableStateOf(false) }
    // The engine keeps the tree in memory, so reading it again is cheap; what
    // others change shows up while the folder is open.
    LaunchedEffect(at, snap, Outbox.changes) {
        withContext(Dispatchers.IO) { runCatching { list(store, dir) } }.onSuccess { entries = it; why = "" }.onFailure { why = it.message ?: it.toString() }
    }
    val files = rememberLauncherForActivityResult(ActivityResultContracts.OpenMultipleDocuments()) { uris ->
        if (uris.isNotEmpty()) Outbox.send(ctx, Parcel(uris), store, dir)
    }
    BackHandler { if (find != null) find = null else up() }

    val bar = TopAppBarDefaults.pinnedScrollBehavior(rememberTopAppBarState())
    Scaffold(
        Modifier.fillMaxSize().nestedScroll(bar.nestedScrollConnection),
        topBar = {
            TopAppBar(
                {
                    Column {
                        Text(if (dir.isEmpty()) store else dir.substringAfterLast('/'), maxLines = 1, overflow = TextOverflow.Ellipsis, style = MaterialTheme.typography.titleLarge)
                        if (dir.isNotEmpty()) Text(
                            place(store, dir.substringBeforeLast('/', "")), maxLines = 1, overflow = TextOverflow.Ellipsis,
                            style = MaterialTheme.typography.bodySmall, color = MaterialTheme.colorScheme.onSurfaceVariant,
                        )
                    }
                },
                navigationIcon = { IconButton(up) { Icon(Icons.AutoMirrored.Rounded.ArrowBack, "Up") } },
                actions = {
                    IconButton({ find = if (find == null) "" else null }) { Icon(if (find == null) Icons.Rounded.Search else Icons.Rounded.Close, if (find == null) "Find in this folder" else "Stop finding") }
                    if (dir.isEmpty()) IconButton({ about = true }) { Icon(Icons.Rounded.Tune, "What this phone does with it") }
                },
                scrollBehavior = bar,
            )
        },
        floatingActionButton = { ExtendedFloatingActionButton({ Text("Add") }, { Icon(Icons.Rounded.Add, null) }, { adding = true }) },
        snackbarHost = { SnackbarHost(snack) },
    ) { pad ->
        Column(Modifier.padding(pad).fillMaxSize()) {
            Column(Modifier.padding(horizontal = 16.dp), verticalArrangement = Arrangement.spacedBy(12.dp)) {
                Status(ui, snap)
                find?.let { OutlinedTextField(it, { v -> find = v }, Modifier.fillMaxWidth().padding(bottom = 8.dp), label = { Text("Find in this folder") }, singleLine = true) }
            }
            val all = entries
            // Names with a dot in front are for programs: out of the way, one press from here, and always found.
            val dots = all?.count { it.name.startsWith(".") } ?: 0
            val shown = all?.filter { if (find.isNullOrBlank()) hidden || !it.name.startsWith(".") else it.name.contains(find!!.trim(), ignoreCase = true) }
            when {
                shown == null && why.isNotEmpty() -> Blank(Icons.Rounded.Folder, "Can't open this folder", if (snap.running) why else "Storeboard is off or still starting.")
                shown == null -> {}
                all.isEmpty() -> Blank(Icons.Rounded.Folder, "Nothing here yet", "Add files from this phone, or share them here from any app.")
                shown.isEmpty() && !find.isNullOrBlank() -> Blank(Icons.Rounded.Search, "No match", "Nothing in this folder is called that.")
                else -> LazyColumn(Modifier.fillMaxSize(), rememberLazyListState(), PaddingValues(16.dp, 4.dp, 16.dp, 104.dp), verticalArrangement = Arrangement.spacedBy(2.dp)) {
                    itemsIndexed(shown, key = { _, e -> e.path }) { i, e ->
                        val top = if (i == 0) 22.dp else 5.dp
                        val bottom = if (i == shown.lastIndex) 22.dp else 5.dp
                        EntryRow(RoundedCornerShape(top, top, bottom, bottom), e) { if (e.dir) onOpen(e.id) else picked = e }
                    }
                    if (dots > 0 && find.isNullOrBlank()) item(key = "/hidden") {
                        TextButton({ hidden = !hidden }, Modifier.padding(top = 8.dp)) { Text(if (hidden) "Hide names that start with a dot" else "Show ${if (dots == 1) "1 hidden item" else "$dots hidden items"}") }
                    }
                }
            }
        }
    }

    val here = Entry(store, dir, dir.substringAfterLast('/'), true, 0, 0, false)
    if (adding) Sheet("Add to ${dir.substringAfterLast('/').ifEmpty { store }}", onClose = { adding = false }) {
        Group(rows = buildList {
            add { s -> Item(s, "Files from this phone…", "They stay where they are; a copy goes here", Icons.Rounded.UploadFile, onClick = { adding = false; files.launch(arrayOf("*/*")) }) }
            add { s -> Item(s, "New folder…", icon = Icons.Rounded.CreateNewFolder, onClick = { adding = false; naming = true }) }
        })
        if (dir.isNotEmpty()) Group("This folder", rows = editRows(here, act) { adding = false; up() })
    }
    if (naming) NameSheet("New folder", "", "Make it", onClose = { naming = false }) { name ->
        naming = false
        act.run("Made $name", then = { Outbox.changes++ }) { Engine.makeDir(store, if (dir.isEmpty()) name else "$dir/$name") }
    }
    picked?.let { e -> FileSheet(e, snap.stores.firstOrNull { it.name == store }, act) { picked = null } }
    if (about) snap.stores.firstOrNull { it.name == store }?.let { StoreSheet(it, act) { about = false } }
}

@Composable
private fun EntryRow(shape: Shape, e: Entry, onClick: () -> Unit) {
    val ctx = LocalContext.current
    Surface(onClick, Modifier.fillMaxWidth(), shape = shape, color = MaterialTheme.colorScheme.surfaceContainer) {
        Row(Modifier.padding(horizontal = 12.dp, vertical = 8.dp), verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(12.dp)) {
            Picture(e)
            Column(Modifier.weight(1f)) {
                Text(e.name, maxLines = 2, overflow = TextOverflow.Ellipsis, style = MaterialTheme.typography.bodyLarge)
                val line = if (e.dir) "" else listOf(size(ctx, e.size), day(ctx, e.time)).filter { it.isNotEmpty() }.joinToString(" · ")
                if (line.isNotEmpty()) Text(line, style = MaterialTheme.typography.bodyMedium, color = MaterialTheme.colorScheme.onSurfaceVariant)
            }
        }
    }
}

private val thumbs = object : LruCache<String, Bitmap>(16 shl 20) {
    override fun sizeOf(key: String, value: Bitmap) = value.byteCount
}

/** The small picture a camera puts at the front of a photo: a glance at a streamed one for a fraction of its bytes. */
private fun thumb(e: Entry): Bitmap? = runCatching {
    val head = Engine.readAt(e.store, e.path, 0, 96L * 1024)
    val exif = ExifInterface(ByteArrayInputStream(head))
    val b = exif.thumbnailBytes ?: return null
    val bmp = BitmapFactory.decodeByteArray(b, 0, b.size) ?: return null
    val turn = when (exif.getAttributeInt(ExifInterface.TAG_ORIENTATION, 1)) { 3 -> 180f; 6 -> 90f; 8 -> 270f; else -> 0f }
    if (turn == 0f) bmp else Bitmap.createBitmap(bmp, 0, 0, bmp.width, bmp.height, android.graphics.Matrix().apply { postRotate(turn) }, true)
}.getOrNull()

/** What a file looks like: its own small picture, or what kind it is. */
@Composable
private fun Picture(e: Entry) {
    val key = "${e.id}@${e.time}"
    val pic by produceState(thumbs.get(key), key) {
        if (value == null && !e.dir && e.ext in setOf("jpg", "jpeg")) {
            delay(150) // Not for rows that only fly past.
            value = withContext(Dispatchers.IO) { thumb(e)?.also { thumbs.put(key, it) } }
        }
    }
    val c = MaterialTheme.colorScheme
    Box(Modifier.size(44.dp).clip(RoundedCornerShape(12.dp)), contentAlignment = Alignment.Center) {
        val p = pic
        if (p != null) {
            Image(p.asImageBitmap(), null, Modifier.fillMaxSize(), contentScale = ContentScale.Crop)
        } else {
            Surface(Modifier.fillMaxSize(), color = if (e.dir) c.primaryContainer else c.surfaceContainerHighest) {}
            Icon(kind(e), null, Modifier.size(24.dp), tint = if (e.dir) c.onPrimaryContainer else c.onSurfaceVariant)
        }
    }
}

fun mime(e: Entry): String = MimeTypeMap.getSingleton().getMimeTypeFromExtension(e.ext) ?: "application/octet-stream"

private fun kind(e: Entry): ImageVector {
    val m = mime(e)
    return when {
        e.dir -> Icons.Rounded.Folder
        m.startsWith("image/") -> Icons.Rounded.Image
        m.startsWith("video/") -> Icons.Rounded.Movie
        m.startsWith("audio/") -> Icons.Rounded.MusicNote
        m == "application/pdf" -> Icons.Rounded.PictureAsPdf
        e.ext in setOf("zip", "tar", "gz", "xz", "zst", "7z", "rar") -> Icons.Rounded.FolderZip
        e.ext in setOf("rs", "go", "kt", "nix", "py", "js", "ts", "c", "h", "cpp", "sh", "json", "toml", "yaml", "yml", "html", "css") -> Icons.Rounded.Code
        m.startsWith("text/") || e.ext in setOf("md", "odt", "doc", "docx") -> Icons.Rounded.Description
        else -> Icons.AutoMirrored.Rounded.InsertDriveFile
    }
}

/** Renaming and deleting, the same for a file and a folder. */
@Composable
private fun editRows(e: Entry, act: Act, onGone: () -> Unit): List<@Composable (Shape) -> Unit> {
    var renaming by remember { mutableStateOf(false) }
    var deleting by remember { mutableStateOf(false) }
    if (renaming) NameSheet("Rename ${e.name}", e.name, "Rename", onClose = { renaming = false }) { name ->
        renaming = false
        act.run("Renamed to $name", then = { Outbox.changes++ }) { Engine.move(e.store, e.path, if ('/' in e.path) "${e.path.substringBeforeLast('/')}/$name" else name) }
        onGone()
    }
    if (deleting) Confirm(
        "Delete ${e.name}?", (if (e.dir) "It and everything in it goes" else "It goes") + " from all your machines. Those that keep earlier versions can still bring it back.", "Delete",
        onYes = {
            deleting = false
            act.run("Deleted ${e.name}", then = { Outbox.changes++ }) { Engine.delete(e.store, e.path) }
            onGone()
        },
        onNo = { deleting = false },
    )
    return listOf(
        { s -> Item(s, "Rename…", icon = Icons.Rounded.DriveFileRenameOutline, onClick = { renaming = true }) },
        { s -> Item(s, "Delete…", icon = Icons.Rounded.DeleteOutline, danger = true, onClick = { deleting = true }) },
    )
}

@Composable
private fun NameSheet(title: String, was: String, yes: String, onClose: () -> Unit, onYes: (String) -> Unit) {
    var name by remember { mutableStateOf(was) }
    val clean = name.trim()
    val bad = clean.contains('/') || clean == "." || clean == ".."
    Sheet(title, onClose = onClose) {
        OutlinedTextField(name, { name = it }, Modifier.fillMaxWidth(), label = { Text("Name") }, singleLine = true, isError = bad, supportingText = if (bad) ({ Text("A name can't have a / in it") }) else null)
        Button({ onYes(clean) }, Modifier.fillMaxWidth(), enabled = clean.isNotEmpty() && clean != was && !bad) { Text(yes) }
    }
}

private fun uri(e: Entry): Uri = DocumentsContract.buildDocumentUri(StoreboardDocumentsProvider.AUTHORITY, e.id)

/** Hands a file to another app: it reads it through us, so nothing is copied first. */
private fun hand(ctx: Context, e: Entry, action: String, act: Act) {
    val u = uri(e)
    val i = Intent(action).addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
    if (action == Intent.ACTION_VIEW) {
        i.setDataAndType(u, mime(e))
        // Bytes that are here can be changed in place; the change syncs.
        if (e.here) i.addFlags(Intent.FLAG_GRANT_WRITE_URI_PERMISSION)
    } else {
        i.setType(mime(e)).putExtra(Intent.EXTRA_STREAM, u).clipData = ClipData.newRawUri(e.name, u)
    }
    runCatching { ctx.startActivity(if (action == Intent.ACTION_SEND) Intent.createChooser(i, null) else i) }
        .onFailure { act.say("No app on this phone opens ${if (e.ext.isEmpty()) "this" else ".${e.ext} files"}") }
}

@Composable
private fun FileSheet(e: Entry, st: Store?, act: Act, onClose: () -> Unit) {
    val ctx = LocalContext.current
    var versions by remember { mutableStateOf(false) }
    val save = rememberLauncherForActivityResult(ActivityResultContracts.CreateDocument(mime(e))) { to ->
        if (to != null) act.run("Saved ${e.name}") {
            ctx.contentResolver.openInputStream(uri(e))!!.use { input -> ctx.contentResolver.openOutputStream(to, "wt")!!.use { input.copyTo(it) } }
        }
        if (to != null) onClose()
    }
    val away = !e.here && st?.live == false
    Sheet(e.name, listOf(size(ctx, e.size), moment(ctx, e.time), if (e.here) "on this phone" else "fetched when opened").filter { it.isNotEmpty() }.joinToString(" · "), onClose) {
        if (away) Notice("Not in reach right now", "It is on ${st!!.holders.joinToString(" and ")}, which this phone can't reach.", error = false)
        Group(rows = listOf(
            { s -> Item(s, "Open", icon = Icons.AutoMirrored.Rounded.OpenInNew, onClick = { hand(ctx, e, Intent.ACTION_VIEW, act); onClose() }) },
            { s -> Item(s, "Share…", icon = Icons.Rounded.Share, onClick = { hand(ctx, e, Intent.ACTION_SEND, act); onClose() }) },
            { s -> Item(s, "Save a copy on this phone…", icon = Icons.Rounded.Download, onClick = { save.launch(e.name) }) },
        ))
        Group("Change", rows = buildList {
            if (st != null && (st.mode == "local" || st.holder)) add { s -> Item(s, "Earlier versions", "Look at what changed and bring one back", Icons.Rounded.History, chevron = true, onClick = { versions = true }) }
            addAll(editRows(e, act, onClose))
        })
    }
    if (versions) VersionsSheet(e, act) { versions = false; onClose() }
}

@Composable
private fun VersionsSheet(e: Entry, act: Act, onClose: () -> Unit) {
    val ctx = LocalContext.current
    var list by remember { mutableStateOf<List<JSONObject>?>(null) }
    var why by remember { mutableStateOf("") }
    var back by remember { mutableStateOf<JSONObject?>(null) }
    LaunchedEffect(e.id) {
        withContext(Dispatchers.IO) { runCatching { JSONObject(Engine.versions(e.store, e.path)).optJSONArray("versions").objects() } }
            .onSuccess { list = it }.onFailure { why = it.message ?: it.toString() }
    }
    fun at(v: JSONObject) = runCatching { Instant.parse(v.optString("time")).toEpochMilli() }.getOrDefault(0L)
    Sheet("Earlier versions", e.name, onClose) {
        val l = list
        when {
            why.isNotEmpty() -> Notice("Couldn't read them", why)
            l == null -> Working("Looking…")
            l.isEmpty() -> Text("None kept yet.", Modifier.padding(horizontal = 8.dp))
            else -> Group(rows = l.map { v ->
                { s -> Item(s, moment(ctx, at(v)), if (v.optBoolean("deleted")) "Deleted then" else size(ctx, v.optLong("size")), Icons.Rounded.History, chevron = true, onClick = { back = v }) }
            })
        }
    }
    back?.let { v ->
        Confirm("Bring this one back?", "${e.name} becomes what it was on ${moment(ctx, at(v))}. What it is now stays among the versions.", "Bring back", onYes = {
            back = null
            act.run("${e.name} is back as it was", then = { Outbox.changes++ }) { Engine.restore(e.store, e.path, v.optString("blob"), v.optString("time")) }
            onClose()
        }, onNo = { back = null })
    }
}

/** Chooses a store and a folder in it by walking there. */
@Composable
fun PlaceSheet(title: String, yes: String, snap: Snap, store: String, folder: String, onClose: () -> Unit, onYes: (String, String) -> Unit) {
    var at by rememberSaveable { mutableStateOf(if (store.isEmpty()) "" else if (folder.isEmpty()) store else "$store/$folder") }
    var dirs by remember(at) { mutableStateOf<List<Entry>>(emptyList()) }
    var naming by remember { mutableStateOf(false) }
    val (s0, d0) = split(at)
    LaunchedEffect(at, snap) {
        dirs = if (at.isEmpty()) emptyList() else withContext(Dispatchers.IO) { runCatching { list(s0, d0).filter { it.dir } }.getOrDefault(emptyList()) }
    }
    val known = at.isEmpty() || snap.carried.any { it.name == s0 }
    Sheet(title, if (at.isEmpty()) "Choose a store." else place(s0, d0), onClose) {
        when {
            !snap.running -> Working("Waiting for Storeboard to start…")
            snap.carried.isEmpty() -> Notice("No store on this phone yet", "On the Files page, stream or keep one first.", error = false)
        }
        if (snap.running) Group(rows = buildList {
            if (at.isEmpty()) {
                for (st in snap.carried) add { s -> Item(s, st.name, icon = Icons.Rounded.Inventory2, chevron = true, onClick = { at = st.name }) }
            } else {
                add { s -> Item(s, if (d0.isEmpty()) "All stores" else "Up", icon = Icons.AutoMirrored.Rounded.ArrowBack, onClick = { at = if (d0.isEmpty()) "" else at.substringBeforeLast('/') }) }
                for (d in dirs) add { s -> Item(s, d.name, icon = Icons.Rounded.Folder, chevron = true, onClick = { at = d.id }) }
                add { s -> Item(s, "New folder…", icon = Icons.Rounded.CreateNewFolder, onClick = { naming = true }) }
            }
        })
        if (at.isNotEmpty()) Button({ onYes(s0, d0) }, Modifier.fillMaxWidth(), enabled = snap.running && known) { Text(yes, Modifier.padding(vertical = 6.dp)) }
        TextButton(onClose, Modifier.fillMaxWidth()) { Text("Cancel") }
    }
    // Made when the first file lands in it.
    if (naming) NameSheet("New folder", "", "Use it", onClose = { naming = false }) { naming = false; at = "$at/$it" }
}
