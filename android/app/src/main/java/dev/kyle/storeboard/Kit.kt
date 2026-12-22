package dev.kyle.storeboard

import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.os.Build
import android.os.PersistableBundle
import androidx.compose.animation.AnimatedVisibility
import androidx.compose.foundation.clickable
import androidx.compose.foundation.isSystemInDarkTheme
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ColumnScope
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.selection.selectable
import androidx.compose.foundation.selection.toggleable
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.rounded.KeyboardArrowRight
import androidx.compose.material.icons.rounded.ErrorOutline
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.Icon
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.ModalBottomSheet
import androidx.compose.material3.RadioButton
import androidx.compose.material3.Surface
import androidx.compose.material3.Switch
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.darkColorScheme
import androidx.compose.material3.dynamicDarkColorScheme
import androidx.compose.material3.dynamicLightColorScheme
import androidx.compose.material3.lightColorScheme
import androidx.compose.material3.rememberModalBottomSheetState
import androidx.compose.runtime.Composable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.Shape
import androidx.compose.ui.graphics.vector.ImageVector
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.heading
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp

/*
 * The pieces every screen is made of. One rule (DesignPhilosophies/08): a
 * row does one thing when it is pressed, and shows what. TreeNet's app has
 * the same file.
 */

/** The phone's own colours, light or dark as the phone is. */
@Composable
fun AppTheme(content: @Composable () -> Unit) {
    val dark = isSystemInDarkTheme()
    val ctx = LocalContext.current
    val scheme = when {
        Build.VERSION.SDK_INT >= 31 && dark -> dynamicDarkColorScheme(ctx)
        Build.VERSION.SDK_INT >= 31 -> dynamicLightColorScheme(ctx)
        dark -> darkColorScheme()
        else -> lightColorScheme()
    }
    MaterialTheme(colorScheme = scheme, content = content)
}

/** A scrolling page. */
@Composable
fun Page(modifier: Modifier = Modifier, content: @Composable ColumnScope.() -> Unit) {
    Column(
        modifier.verticalScroll(rememberScrollState()).padding(horizontal = 16.dp).padding(top = 4.dp, bottom = 32.dp),
        verticalArrangement = Arrangement.spacedBy(20.dp),
        content = content,
    )
}

/** Rows that belong together, under a heading. */
@Composable
fun Group(title: String = "", text: String = "", rows: List<@Composable (Shape) -> Unit>) {
    if (rows.isEmpty()) return
    Column(verticalArrangement = Arrangement.spacedBy(2.dp)) {
        if (title.isNotEmpty()) {
            Text(
                title,
                Modifier.padding(start = 8.dp, bottom = if (text.isEmpty()) 6.dp else 0.dp).semantics { heading() },
                style = MaterialTheme.typography.titleSmall,
                color = MaterialTheme.colorScheme.primary,
            )
        }
        if (text.isNotEmpty()) {
            Text(
                text, Modifier.padding(start = 8.dp, end = 8.dp, bottom = 8.dp),
                style = MaterialTheme.typography.bodySmall, color = MaterialTheme.colorScheme.onSurfaceVariant,
            )
        }
        rows.forEachIndexed { i, row ->
            val top = if (i == 0) 22.dp else 5.dp
            val bottom = if (i == rows.lastIndex) 22.dp else 5.dp
            row(RoundedCornerShape(top, top, bottom, bottom))
        }
    }
}

/** One row. With [onClick] it opens or does something; without, it only says something. */
@Composable
fun Item(
    shape: Shape,
    title: String,
    text: String = "",
    icon: ImageVector? = null,
    tint: Color = Color.Unspecified,
    danger: Boolean = false,
    mono: Boolean = false,
    chevron: Boolean = false,
    modifier: Modifier = Modifier,
    onClick: (() -> Unit)? = null,
    end: (@Composable () -> Unit)? = null,
) {
    val colors = MaterialTheme.colorScheme
    Surface(shape = shape, color = colors.surfaceContainer, modifier = Modifier.fillMaxWidth()) {
        Row(
            (if (onClick != null) Modifier.clickable(role = Role.Button, onClick = onClick) else modifier)
                .heightIn(min = 60.dp).padding(horizontal = 16.dp, vertical = 11.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            if (icon != null) {
                Icon(icon, null, Modifier.size(24.dp), tint = if (danger) colors.error else if (tint != Color.Unspecified) tint else colors.onSurfaceVariant)
                Spacer(Modifier.width(16.dp))
            }
            Column(Modifier.weight(1f)) {
                Text(title, style = MaterialTheme.typography.bodyLarge, color = if (danger) colors.error else colors.onSurface)
                if (text.isNotEmpty()) {
                    Text(
                        text, style = MaterialTheme.typography.bodyMedium, color = colors.onSurfaceVariant,
                        fontFamily = if (mono) FontFamily.Monospace else null,
                    )
                }
            }
            if (end != null) {
                Spacer(Modifier.width(12.dp))
                end()
            }
            if (chevron) Icon(Icons.AutoMirrored.Rounded.KeyboardArrowRight, null, tint = colors.onSurfaceVariant)
        }
    }
}

/** A row that is on or off; the whole row switches it. */
@Composable
fun SwitchItem(shape: Shape, title: String, text: String, checked: Boolean, icon: ImageVector? = null, enabled: Boolean = true, onChange: (Boolean) -> Unit) = Item(
    shape, title, text, icon,
    modifier = Modifier.toggleable(checked, enabled, Role.Switch, onChange),
    end = { Switch(checked, null, enabled = enabled) },
)

/** One of a few; the whole row chooses it. */
@Composable
fun ChoiceItem(shape: Shape, title: String, text: String, chosen: Boolean, enabled: Boolean = true, onChoose: () -> Unit) = Item(
    shape, title, text,
    modifier = Modifier.selectable(chosen, enabled, Role.RadioButton, onChoose),
    end = { RadioButton(chosen, null, enabled = enabled) },
)

/** Something that needs a person, with what they can do about it. */
@Composable
fun Notice(title: String, text: String, error: Boolean = true, action: String = "", onAction: () -> Unit = {}, second: String = "", onSecond: () -> Unit = {}) {
    val c = MaterialTheme.colorScheme
    Surface(shape = RoundedCornerShape(22.dp), color = if (error) c.errorContainer else c.secondaryContainer, contentColor = if (error) c.onErrorContainer else c.onSecondaryContainer, modifier = Modifier.fillMaxWidth()) {
        Row(Modifier.padding(16.dp)) {
            Icon(Icons.Rounded.ErrorOutline, null)
            Spacer(Modifier.width(16.dp))
            Column(Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(4.dp)) {
                Text(title, style = MaterialTheme.typography.titleMedium)
                if (text.isNotEmpty()) Text(text, style = MaterialTheme.typography.bodyMedium)
                if (action.isNotEmpty()) {
                    Row(Modifier.padding(top = 8.dp), horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                        Button(onClick = onAction) { Text(action) }
                        if (second.isNotEmpty()) TextButton(onClick = onSecond) { Text(second) }
                    }
                }
            }
        }
    }
}

/** A page with nothing on it yet: why, and the first step. */
@Composable
fun Blank(icon: ImageVector, title: String, text: String, action: String = "", onAction: () -> Unit = {}) {
    Column(Modifier.fillMaxWidth().padding(horizontal = 24.dp, vertical = 48.dp), horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.spacedBy(12.dp)) {
        Box(Modifier.size(88.dp).clip(CircleShape), contentAlignment = Alignment.Center) {
            Surface(color = MaterialTheme.colorScheme.secondaryContainer, modifier = Modifier.size(88.dp)) {}
            Icon(icon, null, Modifier.size(40.dp), tint = MaterialTheme.colorScheme.onSecondaryContainer)
        }
        Text(title, style = MaterialTheme.typography.titleLarge, textAlign = androidx.compose.ui.text.style.TextAlign.Center)
        Text(text, style = MaterialTheme.typography.bodyMedium, color = MaterialTheme.colorScheme.onSurfaceVariant, textAlign = androidx.compose.ui.text.style.TextAlign.Center)
        if (action.isNotEmpty()) Button(onClick = onAction, Modifier.padding(top = 8.dp)) { Text(action) }
    }
}

/** What is under way. */
@Composable
fun Working(text: String) = AnimatedVisibility(text.isNotEmpty()) {
    Row(Modifier.padding(horizontal = 8.dp), verticalAlignment = Alignment.CenterVertically) {
        CircularProgressIndicator(Modifier.size(18.dp), strokeWidth = 2.dp)
        Spacer(Modifier.width(12.dp))
        Text(text, style = MaterialTheme.typography.bodyMedium)
    }
}

/** Details of one thing, from the bottom. */
@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun Sheet(title: String, text: String = "", onClose: () -> Unit, content: @Composable ColumnScope.() -> Unit) {
    ModalBottomSheet(onDismissRequest = onClose, sheetState = rememberModalBottomSheetState(skipPartiallyExpanded = true), containerColor = MaterialTheme.colorScheme.surfaceContainerLow) {
        Column(
            Modifier.verticalScroll(rememberScrollState()).padding(horizontal = 16.dp).navigationBarsPadding().padding(bottom = 16.dp),
            verticalArrangement = Arrangement.spacedBy(16.dp),
        ) {
            Column(Modifier.padding(horizontal = 8.dp), verticalArrangement = Arrangement.spacedBy(2.dp)) {
                Text(title, Modifier.semantics { heading() }, style = MaterialTheme.typography.headlineSmall, fontWeight = FontWeight.Medium)
                if (text.isNotEmpty()) Text(text, style = MaterialTheme.typography.bodyMedium, color = MaterialTheme.colorScheme.onSurfaceVariant)
            }
            content()
        }
    }
}

/** Asks before something that can't be undone. */
@Composable
fun Confirm(title: String, text: String, yes: String, onYes: () -> Unit, onNo: () -> Unit) = AlertDialog(
    onDismissRequest = onNo,
    title = { Text(title) },
    text = { Text(text) },
    confirmButton = { TextButton(onClick = onYes) { Text(yes, color = MaterialTheme.colorScheme.error) } },
    dismissButton = { TextButton(onClick = onNo) { Text("Cancel") } },
)

/** Copies text; a secret is kept out of Android's copy preview. */
fun copy(ctx: Context, what: String, text: String, secret: Boolean = false) {
    val clip = ClipData.newPlainText(what, text)
    if (secret) clip.description.extras = PersistableBundle().apply { putBoolean("android.content.extra.IS_SENSITIVE", true) }
    ctx.getSystemService(ClipboardManager::class.java).setPrimaryClip(clip)
}
