package dev.kyle.storeboard

import android.Manifest
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.os.PowerManager
import android.provider.Settings
import androidx.activity.ComponentActivity
import androidx.activity.compose.BackHandler
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.padding
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.outlined.Folder
import androidx.compose.material.icons.outlined.PhotoLibrary
import androidx.compose.material.icons.outlined.Settings
import androidx.compose.material.icons.rounded.Folder
import androidx.compose.material.icons.rounded.PhotoLibrary
import androidx.compose.material.icons.rounded.Settings
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.Icon
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.NavigationBar
import androidx.compose.material3.NavigationBarItem
import androidx.compose.material3.Scaffold
import androidx.compose.material3.SnackbarHost
import androidx.compose.material3.SnackbarHostState
import androidx.compose.material3.Text
import androidx.compose.material3.TopAppBar
import androidx.compose.material3.TopAppBarDefaults
import androidx.compose.material3.rememberTopAppBarState
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.vector.ImageVector
import androidx.compose.ui.input.nestedscroll.nestedScroll
import androidx.compose.ui.platform.LocalContext
import androidx.core.content.IntentCompat
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.compose.LocalLifecycleOwner
import androidx.lifecycle.repeatOnLifecycle
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull

/** What the screen is doing, beyond what the engine says. */
class Ui {
    var busy by mutableStateOf("")
    var problem by mutableStateOf("")
    /** Something another app shared, waiting for a place to go. */
    var parcel by mutableStateOf<Parcel?>(null)
    var configured by mutableStateOf(false)
}

/** What a page can do. */
class Act(private val ctx: Context, private val scope: CoroutineScope, private val snack: SnackbarHostState, private val ui: Ui, val look: () -> Unit) {
    fun say(what: String) {
        scope.launch {
            snack.currentSnackbarData?.dismiss()
            snack.showSnackbar(what)
        }
    }

    /** Runs [work] off the main thread; says [done] or what went wrong, then looks again. */
    fun run(done: String = "", then: () -> Unit = {}, work: () -> Unit) {
        ui.problem = ""
        scope.launch {
            val r = withContext(Dispatchers.IO) { runCatching(work) }
            r.onSuccess { if (done.isNotEmpty()) say(done); then() }.onFailure { ui.problem = it.message ?: it.toString() }
            look()
        }
    }

    fun turn(on: Boolean) {
        ui.problem = ""
        Engine.setWanted(ctx, on)
        ui.busy = if (on) "Starting…" else ""
        if (on) SyncService.start(ctx) else SyncService.stop(ctx)
        look()
    }

    /** Off, streamed or kept. The engine starts again when that changes what it carries. */
    fun choose(store: String, mode: String) {
        ui.problem = ""
        scope.launch {
            withContext(Dispatchers.IO) { runCatching { Engine.subscribe(store, mode) } }
                .onSuccess { if (it) restart("Applying…") }.onFailure { ui.problem = it.message ?: it.toString() }
            look()
        }
    }

    fun restart(why: String) {
        ui.busy = why
        Engine.restartAsync(ctx) { look() }
    }
}

class MainActivity : ComponentActivity() {
    private val ui = Ui()

    override fun onCreate(savedInstanceState: Bundle?) {
        enableEdgeToEdge()
        super.onCreate(savedInstanceState)
        ui.configured = Engine.configured(this)
        setContent {
            AppTheme {
                if (ui.configured) App(ui) else Welcome { phone, peer, endpoint ->
                    Engine.configFile(this).writeText(Engine.setupConfig(this, phone, peer, endpoint))
                    Engine.setWanted(this, true)
                    SyncService.start(this)
                    ui.busy = "Starting…"
                    ui.configured = true
                }
            }
        }
        if (Engine.wanted(this) && !Engine.running()) SyncService.start(this)
        // A recreated activity (rotation, process restore) carries the same
        // launching intent; only a fresh launch is a new share, or every
        // rotation would send the file again.
        if (savedInstanceState == null) shared(intent)
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        setIntent(intent)
        shared(intent)
    }

    /** Files or a text shared into Storeboard: the screen asks where they go. */
    private fun shared(intent: Intent?) {
        val uris = when (intent?.action) {
            Intent.ACTION_SEND -> listOfNotNull(IntentCompat.getParcelableExtra(intent, Intent.EXTRA_STREAM, Uri::class.java))
            Intent.ACTION_SEND_MULTIPLE -> IntentCompat.getParcelableArrayListExtra(intent, Intent.EXTRA_STREAM, Uri::class.java).orEmpty()
            else -> return
        }
        // Reopened from recents, the activity is handed the share that
        // launched it the first time; that one was already dealt with.
        if ((intent.flags and Intent.FLAG_ACTIVITY_LAUNCHED_FROM_HISTORY) != 0) return
        // Consumed: nothing that reads this intent again may send it twice.
        intent.action = null
        val text = if (uris.isEmpty()) intent.getCharSequenceExtra(Intent.EXTRA_TEXT)?.toString().orEmpty() else ""
        // Our own files are in a store already, and a file:// path is
        // somebody else naming a file of ours.
        val ok = uris.filter { it.scheme == "content" && it.authority != StoreboardDocumentsProvider.AUTHORITY }
        if (ok.isNotEmpty() || text.isNotEmpty()) ui.parcel = Parcel(ok, text)
        else if (uris.isNotEmpty()) ui.problem = "That is in a store already"
    }
}

/** Running in the background: Android's battery optimization and notifications. */
object Background {
    fun unrestricted(ctx: Context): Boolean = ctx.getSystemService(PowerManager::class.java).isIgnoringBatteryOptimizations(ctx.packageName)

    fun notificationsAllowed(ctx: Context): Boolean = Build.VERSION.SDK_INT < 33 ||
        ctx.checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) == android.content.pm.PackageManager.PERMISSION_GRANTED

    /** Android's own dialog: let Storeboard run in the background. */
    fun ask(ctx: Context) {
        runCatching { ctx.startActivity(Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS, Uri.parse("package:${ctx.packageName}"))) }
    }
}

private enum class Tab(val title: String, val icon: ImageVector, val picked: ImageVector) {
    Files("Files", Icons.Outlined.Folder, Icons.Rounded.Folder),
    Photos("Photos", Icons.Outlined.PhotoLibrary, Icons.Rounded.PhotoLibrary),
    Settings("Settings", Icons.Outlined.Settings, Icons.Rounded.Settings),
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
private fun App(ui: Ui) {
    val ctx = LocalContext.current
    val scope = rememberCoroutineScope()
    val snack = remember { SnackbarHostState() }
    val poke = remember { Channel<Unit>(Channel.CONFLATED) }
    val act = remember { Act(ctx, scope, snack, ui) { poke.trySend(Unit) } }
    var snap by remember { mutableStateOf(Snap()) }
    var tab by rememberSaveable { mutableStateOf(Tab.Files) }
    /** The open folder as "store/path", or "" for the list of stores. */
    var at by rememberSaveable { mutableStateOf("") }
    val lifecycle = LocalLifecycleOwner.current.lifecycle
    // Only while the screen is on view: in the background it would keep the
    // phone busy for nothing.
    LaunchedEffect(Unit) {
        lifecycle.repeatOnLifecycle(Lifecycle.State.STARTED) {
            // Someone is looking: try what can't be reached now, not later.
            withContext(Dispatchers.IO) { Engine.redial(false) }
            while (true) {
                snap = withContext(Dispatchers.IO) { snapshot() }
                if (ui.busy.isNotEmpty() && (snap.running && !Engine.restartWanted() || snap.error.isNotEmpty())) ui.busy = ""
                withTimeoutOrNull(2000) { poke.receive() }
            }
        }
    }
    LaunchedEffect(Outbox.said) {
        val (what, ok) = Outbox.said ?: return@LaunchedEffect
        Outbox.said = null
        if (ok) act.say(what) else ui.problem = what
    }

    if (tab == Tab.Files && at.isNotEmpty()) {
        FolderScreen(at, snap, ui, act, snack, onOpen = { at = it })
    } else {
        BackHandler(tab != Tab.Files) { tab = Tab.Files }
        val bar = TopAppBarDefaults.pinnedScrollBehavior(rememberTopAppBarState())
        Scaffold(
            Modifier.fillMaxSize().nestedScroll(bar.nestedScrollConnection),
            topBar = { TopAppBar({ Text(if (tab == Tab.Files) "Storeboard" else tab.title, style = MaterialTheme.typography.headlineSmall) }, scrollBehavior = bar) },
            bottomBar = {
                NavigationBar {
                    for (t in Tab.entries) NavigationBarItem(tab == t, { tab = t }, { Icon(if (tab == t) t.picked else t.icon, null) }, label = { Text(t.title) })
                }
            },
            snackbarHost = { SnackbarHost(snack) },
        ) { pad ->
            val m = Modifier.padding(pad)
            when (tab) {
                Tab.Files -> StoresPage(snap, ui, act, m) { at = it }
                Tab.Photos -> PhotosPage(snap, act, m) { at = it; tab = Tab.Files }
                Tab.Settings -> SettingsPage(snap, ui, act, m)
            }
        }
    }
    ui.parcel?.let { p ->
        val last = SharedFiles.target(ctx)
        PlaceSheet(
            if (p.text.isNotEmpty()) "Keep this text in" else if (p.uris.size == 1) "Add the file to" else "Add ${p.uris.size} files to",
            "Add here", snap, last?.first ?: "", last?.second ?: "", onClose = { ui.parcel = null },
        ) { store, folder ->
            ui.parcel = null
            SharedFiles.set(ctx, store, folder)
            Outbox.send(ctx, p, store, folder)
        }
    }
}
