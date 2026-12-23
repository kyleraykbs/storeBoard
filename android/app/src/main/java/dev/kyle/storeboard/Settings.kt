package dev.kyle.storeboard

import android.Manifest
import android.os.Build
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.foundation.text.selection.SelectionContainer
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.rounded.Article
import androidx.compose.material.icons.rounded.Add
import androidx.compose.material.icons.rounded.BatteryFull
import androidx.compose.material.icons.rounded.CheckCircle
import androidx.compose.material.icons.rounded.Code
import androidx.compose.material.icons.rounded.Computer
import androidx.compose.material.icons.rounded.DeleteOutline
import androidx.compose.material.icons.rounded.MonitorHeart
import androidx.compose.material.icons.rounded.Notifications
import androidx.compose.material.icons.rounded.WarningAmber
import androidx.compose.material3.Button
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.input.KeyboardType
import androidx.compose.ui.unit.dp
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.compose.LocalLifecycleOwner
import androidx.lifecycle.repeatOnLifecycle
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import org.json.JSONObject

private enum class Open { None, Add, Health, Config, Log }

@Composable
fun SettingsPage(snap: Snap, ui: Ui, act: Act, modifier: Modifier) {
    val ctx = LocalContext.current
    var open by rememberSaveable { mutableStateOf(Open.None) }
    var machine by rememberSaveable { mutableStateOf("") }
    var free by remember { mutableStateOf(Background.unrestricted(ctx)) }
    var note by remember { mutableStateOf(Background.notificationsAllowed(ctx)) }
    val lifecycle = LocalLifecycleOwner.current.lifecycle
    LaunchedEffect(Unit) {
        // Again when coming back from Android's own dialog.
        lifecycle.repeatOnLifecycle(Lifecycle.State.RESUMED) {
            free = Background.unrestricted(ctx)
            note = Background.notificationsAllowed(ctx)
        }
    }
    val askNote = rememberLauncherForActivityResult(ActivityResultContracts.RequestPermission()) { note = it }
    Page(modifier) {
        Working(ui.busy)
        if (ui.problem.isNotEmpty()) Notice("That didn't work", ui.problem, action = "OK", onAction = { ui.problem = "" })
        Group("Machines", rows = snap.peers.map<Peer, @Composable (androidx.compose.ui.graphics.Shape) -> Unit> { p ->
            { s -> Item(s, p.name, p.line, Icons.Rounded.Computer, tint = if (p.up) MaterialTheme.colorScheme.primary else MaterialTheme.colorScheme.outline, chevron = true, onClick = { machine = p.name }) }
        } + { s -> Item(s, "Add a machine…", icon = Icons.Rounded.Add, onClick = { open = Open.Add }) })
        Group("In the background", rows = buildList {
            add { s ->
                if (free) Item(s, "Allowed to keep running", "It sleeps when nothing changes", Icons.Rounded.BatteryFull)
                else Item(s, "Let it keep running", "Android may stop it otherwise, and photos wait until you open it", Icons.Rounded.WarningAmber, tint = MaterialTheme.colorScheme.error, chevron = true, onClick = { Background.ask(ctx) })
            }
            if (!note && Build.VERSION.SDK_INT >= 33) add { s ->
                Item(s, "Show its notification", "A quiet one, while it is on", Icons.Rounded.Notifications, chevron = true, onClick = { askNote.launch(Manifest.permission.POST_NOTIFICATIONS) })
            }
        })
        Group("Advanced", rows = listOf(
            { s -> Item(s, "Check that all is well", icon = Icons.Rounded.MonitorHeart, chevron = true, onClick = { open = Open.Health }) },
            { s -> Item(s, "Config", "Everything, as text", Icons.Rounded.Code, chevron = true, onClick = { open = Open.Config }) },
            { s -> Item(s, "Log", "What Storeboard has been doing", Icons.AutoMirrored.Rounded.Article, chevron = true, onClick = { open = Open.Log }) },
        ))
        Text(
            "Storeboard ${ctx.packageManager.getPackageInfo(ctx.packageName, 0).versionName}" + (if (snap.version.isNotEmpty()) " · ${snap.version}" else "") + if (snap.me.isNotEmpty()) "\nYour other machines call this phone “${snap.me}”" else "",
            Modifier.padding(horizontal = 8.dp), style = MaterialTheme.typography.bodySmall, color = MaterialTheme.colorScheme.onSurfaceVariant,
        )
    }
    val close = { open = Open.None }
    when (open) {
        Open.None -> {}
        Open.Add -> AddSheet(act, close)
        Open.Health -> HealthSheet(snap, close)
        Open.Config -> ConfigSheet(act, close)
        Open.Log -> LogSheet(act, close)
    }
    snap.peers.firstOrNull { it.name == machine }?.let { p -> MachineSheet(p, act) { machine = "" } }
}

@Composable
private fun MachineSheet(p: Peer, act: Act, onClose: () -> Unit) {
    val ctx = LocalContext.current
    var removing by remember { mutableStateOf(false) }
    Sheet(p.name, p.line, onClose) {
        Group(rows = buildList {
            if (p.endpoint.isNotEmpty()) add { s -> Item(s, "Address", p.endpoint, mono = true) }
            if (!p.up && p.error.isNotEmpty()) add { s -> Item(s, "Why not", p.error) }
            add { s -> Item(s, "Stop syncing with it…", icon = Icons.Rounded.DeleteOutline, danger = true, onClick = { removing = true }) }
        })
    }
    if (removing) Confirm("Stop syncing with ${p.name}?", "Stores that only it has disappear from this phone. You can add it again.", "Stop", onYes = {
        removing = false
        act.run("No longer syncing with ${p.name}", then = { act.restart("Applying…") }) { Engine.removePeer(ctx, p.name) }
        onClose()
    }, onNo = { removing = false })
}

@Composable
private fun AddSheet(act: Act, onClose: () -> Unit) {
    val ctx = LocalContext.current
    var name by remember { mutableStateOf("") }
    var endpoint by remember { mutableStateOf("") }
    Sheet("Add a machine", "It must list this phone in its own config too.", onClose) {
        OutlinedTextField(name, { name = it.trim() }, Modifier.fillMaxWidth(), label = { Text("Its name") }, singleLine = true, isError = name.isNotEmpty() && !validName(name))
        OutlinedTextField(
            endpoint, { endpoint = it.trim() }, Modifier.fillMaxWidth(), label = { Text("Its address") }, placeholder = { Text("server.home:4242") }, singleLine = true,
            keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Uri),
        )
        Button({
            act.run("Added $name", then = { act.restart("Applying…") }) { Engine.addPeer(ctx, name, endpoint) }
            onClose()
        }, Modifier.fillMaxWidth(), enabled = validName(name) && endpoint.contains(':')) { Text("Add") }
    }
}

@Composable
private fun HealthSheet(snap: Snap, onClose: () -> Unit) {
    var checks by remember { mutableStateOf<List<JSONObject>?>(null) }
    LaunchedEffect(Unit) {
        checks = withContext(Dispatchers.IO) { runCatching { JSONObject(Engine.doctor()).optJSONArray("checks").objects() }.getOrDefault(emptyList()) }
    }
    Sheet("Is all well?", onClose = onClose) {
        val c = checks
        when {
            !snap.running -> Text("Turn Storeboard on first.", Modifier.padding(horizontal = 8.dp))
            c == null -> Working("Checking…")
            else -> Group(rows = c.sortedBy { listOf("fail", "warn", "ok").indexOf(it.optString("status")) }.map { k ->
                val ok = k.optString("status") == "ok"
                { s ->
                    Item(
                        s, k.optString("name"), listOf(k.optString("detail"), k.optString("hint")).filter { it.isNotEmpty() }.joinToString("\n"),
                        if (ok) Icons.Rounded.CheckCircle else Icons.Rounded.WarningAmber, tint = if (ok) MaterialTheme.colorScheme.primary else MaterialTheme.colorScheme.error,
                    )
                }
            })
        }
    }
}

@Composable
private fun ConfigSheet(act: Act, onClose: () -> Unit) {
    val ctx = LocalContext.current
    val was = remember { Engine.configFile(ctx).takeIf { it.exists() }?.readText() ?: "" }
    var text by rememberSaveable { mutableStateOf(was) }
    val bad = remember(text) { runCatching { JSONObject(text) }.exceptionOrNull()?.message }
    Sheet("Config", "What is set here is fixed: the app doesn't change it.", onClose) {
        OutlinedTextField(
            text, { text = it }, Modifier.fillMaxWidth(), textStyle = MaterialTheme.typography.bodySmall.copy(fontFamily = FontFamily.Monospace), minLines = 8,
            isError = bad != null, supportingText = if (bad != null) ({ Text(bad) }) else null,
        )
        Button({
            act.run("Saved", then = { act.restart("Applying…") }) { Engine.configFile(ctx).writeText(text) }
            onClose()
        }, Modifier.fillMaxWidth(), enabled = bad == null && text != was) { Text("Save") }
    }
}

@Composable
private fun LogSheet(act: Act, onClose: () -> Unit) {
    val ctx = LocalContext.current
    var text by remember { mutableStateOf("") }
    LaunchedEffect(Unit) {
        while (true) {
            text = withContext(Dispatchers.IO) { logTail(ctx) }
            delay(3000)
        }
    }
    Sheet("Log", onClose = onClose) {
        Button({ copy(ctx, "Storeboard log", text); act.say("Copied the log"); onClose() }, enabled = text.isNotEmpty()) { Text("Copy all") }
        Surface(shape = RoundedCornerShape(16.dp), color = MaterialTheme.colorScheme.surfaceContainerHighest, modifier = Modifier.fillMaxWidth()) {
            SelectionContainer { Text(text.ifEmpty { "Nothing logged yet." }, Modifier.padding(12.dp), fontFamily = FontFamily.Monospace, style = MaterialTheme.typography.bodySmall) }
        }
    }
}
