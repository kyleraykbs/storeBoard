package dev.kyle.storeboard

import android.content.Intent
import android.net.Uri
import android.provider.Settings
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.rounded.BatteryChargingFull
import androidx.compose.material.icons.rounded.CloudUpload
import androidx.compose.material.icons.rounded.Folder
import androidx.compose.material.icons.rounded.FolderOpen
import androidx.compose.material.icons.rounded.History
import androidx.compose.material.icons.rounded.PhotoCamera
import androidx.compose.material.icons.rounded.Wifi
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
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
import androidx.compose.ui.unit.dp
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.compose.LocalLifecycleOwner
import androidx.lifecycle.repeatOnLifecycle
import kotlinx.coroutines.delay

/** Camera backup: how it goes, where to, and when. */
@Composable
fun PhotosPage(snap: Snap, act: Act, modifier: Modifier, onOpen: (String) -> Unit) {
    val ctx = LocalContext.current
    var st by remember { mutableStateOf(CameraBackup.settings(ctx)) }
    var result by remember { mutableStateOf(CameraBackup.lastResult) }
    var progress by remember { mutableStateOf(CameraBackup.progress) }
    var allowed by remember { mutableStateOf(CameraBackup.allowed(ctx)) }
    var placing by rememberSaveable { mutableStateOf(false) }
    var existing by rememberSaveable { mutableStateOf(false) }
    var target by rememberSaveable { mutableStateOf(listOf(st.store, st.folder)) }
    var refused by rememberSaveable { mutableStateOf(false) }
    val lifecycle = LocalLifecycleOwner.current.lifecycle
    LaunchedEffect(Unit) {
        lifecycle.repeatOnLifecycle(Lifecycle.State.STARTED) {
            while (true) {
                result = CameraBackup.lastResult
                progress = CameraBackup.progress
                allowed = CameraBackup.allowed(ctx)
                delay(1000)
            }
        }
    }
    val again = { st = CameraBackup.settings(ctx) }
    val on = {
        val first = !st.enabled && st.since == 0L
        CameraBackup.enable(ctx, target[0], target[1], existing)
        // The careful choice, the first time.
        if (first) CameraBackup.setWifiOnly(ctx, true)
        again()
        CameraBackup.runSoon(ctx)
        act.say("Camera backup is on")
    }
    val ask = rememberLauncherForActivityResult(ActivityResultContracts.RequestMultiplePermissions()) { got ->
        refused = !got.values.all { it }
        if (!refused) on()
    }
    val turnOn = { if (CameraBackup.allowed(ctx)) on() else ask.launch(CameraBackup.permissions()) }

    Page(modifier) {
        val c = MaterialTheme.colorScheme
        if (st.enabled) {
            Surface(shape = RoundedCornerShape(28.dp), color = c.primaryContainer, contentColor = c.onPrimaryContainer, modifier = Modifier.fillMaxWidth()) {
                Column(Modifier.padding(24.dp)) {
                    val p = progress
                    Text(
                        when {
                            p != null -> "${p.first} of ${p.second}"
                            !snap.running -> "Paused"
                            result.startsWith("Waiting") -> "Waiting"
                            result.isEmpty() || result == "Up to date" || result.startsWith("Backed up") -> "All backed up"
                            else -> "Not finished"
                        },
                        style = MaterialTheme.typography.displaySmall,
                    )
                    Text(
                        when {
                            p != null && !result.contains("(") -> "Backing up"
                            !snap.running -> "Storeboard is off"
                            result.isEmpty() || result == "Up to date" -> "New photos go to ${place(st.store, st.folder)}"
                            else -> result
                        },
                        style = MaterialTheme.typography.bodyLarge,
                    )
                    if (p != null) LinearProgressIndicator({ if (p.second == 0) 0f else p.first.toFloat() / p.second }, Modifier.fillMaxWidth().padding(top = 16.dp))
                }
            }
            if (!allowed) Notice("It can't see your photos", "Android took the permission away, or lets it see only some.", action = "Allow…", onAction = { ask.launch(CameraBackup.permissions()) })
        }
        if (refused && !CameraBackup.allowed(ctx)) Notice(
            "It needs to see all photos and videos", "Choose “Allow all” when Android asks. If it doesn't ask any more, allow it in this app's permissions.", error = false,
            action = "Open permissions", onAction = { runCatching { ctx.startActivity(Intent(Settings.ACTION_APPLICATION_DETAILS_SETTINGS, Uri.parse("package:${ctx.packageName}"))) } },
        )
        Group("Camera backup", "What the camera takes goes into one of your stores. Nothing is taken off the phone.", buildList {
            add { s ->
                SwitchItem(s, "Back up the camera", if (st.enabled) "On" else "Off", st.enabled, Icons.Rounded.PhotoCamera) {
                    if (!it) {
                        CameraBackup.disable(ctx)
                        again()
                    } else if (target[0].isEmpty()) placing = true else turnOn()
                }
            }
            add { s -> Item(s, "Goes to", if (target[0].isEmpty()) "Not chosen yet" else place(target[0], target[1]), Icons.Rounded.Folder, chevron = true, onClick = { placing = true }) }
            if (!st.enabled) add { s -> SwitchItem(s, "Photos already on this phone too", "Otherwise only what you take from now on", existing, Icons.Rounded.History) { existing = it } }
        })
        Group("When", rows = listOf(
            { s -> SwitchItem(s, "Only on Wi-Fi", "Saves mobile data and battery", st.wifiOnly, Icons.Rounded.Wifi) { CameraBackup.setWifiOnly(ctx, it); again(); if (!it) CameraBackup.runSoon(ctx) } },
            { s -> SwitchItem(s, "Only while charging", "Easiest on the battery", st.chargingOnly, Icons.Rounded.BatteryChargingFull) { CameraBackup.setChargingOnly(ctx, it); again(); if (!it) CameraBackup.runSoon(ctx) } },
        ))
        if (st.enabled) Group(rows = listOf(
            { s -> Item(s, "Back up now", icon = Icons.Rounded.CloudUpload, onClick = { CameraBackup.runSoon(ctx); act.say(CameraBackup.waitingFor(ctx).ifEmpty { "Looking for new photos" }) }) },
            { s -> Item(s, "See what's backed up", icon = Icons.Rounded.FolderOpen, chevron = true, onClick = { onOpen(if (st.folder.isEmpty()) st.store else "${st.store}/${st.folder}") }) },
        ))
    }
    if (placing) PlaceSheet("Where photos go", "Use this folder", snap, target[0], target[1], onClose = { placing = false }) { store, folder ->
        placing = false
        target = listOf(store, folder)
        // On already: only the place changes, not what was sent.
        if (st.enabled) {
            CameraBackup.setPlace(ctx, store, folder)
            again()
            act.say("New photos go to ${place(store, folder)}")
        }
    }
}
