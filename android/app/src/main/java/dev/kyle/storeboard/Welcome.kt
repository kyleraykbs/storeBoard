package dev.kyle.storeboard

import android.os.Build
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.imePadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.safeDrawingPadding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.background
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.foundation.verticalScroll
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.rounded.Inventory2
import androidx.compose.material3.Button
import androidx.compose.material3.Icon
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.text.input.ImeAction
import androidx.compose.ui.text.input.KeyboardType
import androidx.compose.ui.unit.dp

/** The first start: what this is, and one machine to begin with. */
@Composable
fun Welcome(onDone: (String, String, String) -> Unit) {
    var phone by rememberSaveable { mutableStateOf(Build.MODEL.lowercase().replace(' ', '-').filter { it.isLetterOrDigit() || it in "-_." }) }
    var peer by rememberSaveable { mutableStateOf("") }
    var endpoint by rememberSaveable { mutableStateOf("") }
    val next = KeyboardOptions(imeAction = ImeAction.Next)
    Surface(Modifier.fillMaxSize()) {
        Column(Modifier.fillMaxSize().safeDrawingPadding().imePadding().verticalScroll(rememberScrollState()).padding(24.dp), verticalArrangement = Arrangement.spacedBy(18.dp)) {
            Box(Modifier.padding(top = 32.dp).size(80.dp).clip(RoundedCornerShape(24.dp)).background(MaterialTheme.colorScheme.primaryContainer), contentAlignment = Alignment.Center) {
                Icon(Icons.Rounded.Inventory2, null, Modifier.size(44.dp), tint = MaterialTheme.colorScheme.onPrimaryContainer)
            }
            Text("All your files,\non your own machines", style = MaterialTheme.typography.headlineLarge)
            Text(
                "Storeboard syncs this phone straight with your computers. Name one that lists this phone in its config; its stores show up here, and you choose which to have.",
                style = MaterialTheme.typography.bodyLarge, color = MaterialTheme.colorScheme.onSurfaceVariant,
            )
            OutlinedTextField(
                phone, { phone = it.trim() }, Modifier.fillMaxWidth(), label = { Text("This phone's name") }, supportingText = { Text("As that computer's config calls it") },
                singleLine = true, isError = phone.isNotEmpty() && !validName(phone), keyboardOptions = next,
            )
            OutlinedTextField(
                peer, { peer = it.trim() }, Modifier.fillMaxWidth(), label = { Text("A computer to sync with") }, placeholder = { Text("server") },
                singleLine = true, isError = peer.isNotEmpty() && !validName(peer), keyboardOptions = next,
            )
            OutlinedTextField(
                endpoint, { endpoint = it.trim() }, Modifier.fillMaxWidth(), label = { Text("Its address") }, placeholder = { Text("server.home:4242") },
                singleLine = true, keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Uri, imeAction = ImeAction.Done),
            )
            Button({ onDone(phone, peer, endpoint) }, Modifier.fillMaxWidth(), enabled = validName(phone) && validName(peer) && phone != peer && endpoint.contains(':')) {
                Text("Start", Modifier.padding(vertical = 6.dp))
            }
        }
    }
}
