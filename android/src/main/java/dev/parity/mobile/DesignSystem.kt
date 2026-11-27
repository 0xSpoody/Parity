package dev.parity.mobile

import android.content.Context
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.selection.selectable
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.BasicTextField
import androidx.compose.foundation.text.KeyboardActions
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.foundation.text.selection.LocalTextSelectionColors
import androidx.compose.foundation.text.selection.TextSelectionColors
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.Path
import androidx.compose.ui.graphics.SolidColor
import androidx.compose.ui.graphics.StrokeCap
import androidx.compose.ui.graphics.drawscope.Stroke
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.heading
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.TextStyle
import androidx.compose.ui.text.ExperimentalTextApi
import androidx.compose.ui.text.font.Font
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontVariation
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.input.ImeAction
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp

@Immutable
internal data class ParityColors(
    val canvas: Color, val surface: Color, val elevated: Color, val divider: Color,
    val ink: Color, val quiet: Color, val positive: Color, val negative: Color, val caution: Color,
    val control: Color,
)

internal val Carbon = ParityColors(
    Color(0xff0b0b0b), Color(0xff141414), Color(0xff1c1c1c), Color(0xff292929), Color(0xfff2f1ed),
    Color(0xffa3a3a3), Color(0xff85b89a), Color(0xffd48989), Color(0xffc4aa78), Color(0xff6c6b67),
)
internal val Porcelain = ParityColors(
    Color(0xfff7f5ef), Color(0xffeeebe3), Color(0xffe7e3da), Color(0xffd7d2c8), Color(0xff22211d),
    Color(0xff5d5b54), Color(0xff315e47), Color(0xff8b3e3e), Color(0xff71531c), Color(0xff827e72),
)
internal val LocalParityColors = staticCompositionLocalOf { Carbon }
internal val LocalReduceMotion = staticCompositionLocalOf { false }
internal val Corner = RoundedCornerShape(4.dp)
internal val Edge = 20.dp
internal val Gap = 12.dp
internal val Target = 48.dp

@OptIn(ExperimentalTextApi::class)
private val Geist = FontFamily(
    Font(R.font.geist, FontWeight.Normal),
    Font(R.font.geist, FontWeight.Medium, variationSettings = FontVariation.Settings(FontVariation.weight(500))),
    Font(R.font.geist, FontWeight.SemiBold, variationSettings = FontVariation.Settings(FontVariation.weight(600))),
)
@OptIn(ExperimentalTextApi::class)
private val Space = FontFamily(
    Font(R.font.space_grotesk, FontWeight.Normal),
    Font(R.font.space_grotesk, FontWeight.Medium, variationSettings = FontVariation.Settings(FontVariation.weight(500))),
)
private val Plex = FontFamily(Font(R.font.ibm_plex_mono))
private fun ui(size: Int, height: Int, weight: FontWeight = FontWeight.Normal) =
    TextStyle(fontFamily = Geist, fontSize = size.sp, lineHeight = height.sp, fontWeight = weight, fontFeatureSettings = "tnum")
private fun display(size: Int, height: Int) =
    TextStyle(fontFamily = Space, fontSize = size.sp, lineHeight = height.sp, fontWeight = FontWeight.Medium, letterSpacing = (-.5).sp)
internal val Financial = TextStyle(fontFamily = Plex, fontSize = 13.sp, lineHeight = 20.sp, fontFeatureSettings = "tnum")
internal val PriceHeadline = Financial.copy(fontSize = 29.sp, lineHeight = 36.sp, letterSpacing = (-1).sp)
internal val AppType = Typography(
    displayLarge = display(48, 52), displayMedium = display(38, 42), displaySmall = display(31, 36),
    headlineLarge = display(28, 32), headlineMedium = display(24, 28), headlineSmall = display(20, 24),
    titleLarge = ui(18, 24, FontWeight.SemiBold), titleMedium = ui(15, 20, FontWeight.SemiBold),
    titleSmall = ui(13, 16, FontWeight.SemiBold), bodyLarge = ui(15, 22), bodyMedium = ui(13, 20),
    bodySmall = ui(12, 16), labelLarge = ui(13, 16, FontWeight.Medium),
    labelMedium = ui(11, 16, FontWeight.Medium), labelSmall = ui(10, 12, FontWeight.Medium),
)

internal enum class Appearance(val title: String) { System("System"), Dark("Dark"), Light("Light") }

internal class AppearanceStore(context: Context) {
    private val prefs = context.getSharedPreferences("parity_appearance", Context.MODE_PRIVATE)
    var appearance: Appearance
        get() = Appearance.entries.firstOrNull { it.name == prefs.getString("mode", null) } ?: Appearance.Dark
        set(value) { prefs.edit().putString("mode", value.name).apply() }
    var reduceMotion: Boolean
        get() = prefs.getBoolean("reduced_motion", false)
        set(value) { prefs.edit().putBoolean("reduced_motion", value).apply() }
}

@Composable
internal fun ParityTheme(dark: Boolean, reduceMotion: Boolean, content: @Composable () -> Unit) {
    val p = if (dark) Carbon else Porcelain
    val base = if (dark) darkColorScheme() else lightColorScheme()
    val scheme = remember(p) {
        base.copy(
            primary = p.ink, onPrimary = p.canvas, primaryContainer = p.elevated, onPrimaryContainer = p.ink,
            inversePrimary = p.canvas, secondary = p.ink, onSecondary = p.canvas,
            secondaryContainer = p.elevated, onSecondaryContainer = p.ink,
            tertiary = p.ink, onTertiary = p.canvas, tertiaryContainer = p.elevated, onTertiaryContainer = p.ink,
            background = p.canvas, onBackground = p.ink, surface = p.surface, onSurface = p.ink,
            surfaceVariant = p.elevated, onSurfaceVariant = p.quiet, surfaceTint = Color.Transparent,
            outline = p.control, outlineVariant = p.divider, error = p.negative, onError = p.canvas,
            errorContainer = p.elevated, onErrorContainer = p.negative,
            surfaceBright = p.elevated, surfaceDim = p.canvas, surfaceContainer = p.surface,
            surfaceContainerLow = p.surface, surfaceContainerLowest = p.canvas,
            surfaceContainerHigh = p.elevated, surfaceContainerHighest = p.elevated,
            inverseSurface = p.ink, inverseOnSurface = p.canvas, scrim = Color.Black,
        )
    }
    CompositionLocalProvider(LocalParityColors provides p, LocalReduceMotion provides reduceMotion, LocalContentColor provides p.ink,
        LocalTextSelectionColors provides TextSelectionColors(p.ink, p.ink.copy(alpha = .25f))) {
        MaterialTheme(scheme, Shapes(Corner, Corner, Corner, Corner, Corner), AppType, content)
    }
}

internal enum class Glyph {
    Market, Watch, Trade, Portfolio, Search, Settings, Back, Add, Check, Close, Up, Down, Expand, Shrink, Crosshair, More
}

@Composable
internal fun Mark(icon: Glyph, color: Color, modifier: Modifier = Modifier.size(20.dp)) {
    Canvas(modifier) {
        val u = size.minDimension / 24f
        val stroke = 1.6f * u
        fun point(x: Float, y: Float) = Offset(x * u, y * u)
        fun line(x: Float, y: Float, e: Float, f: Float) =
            drawLine(color, point(x,y), point(e,f), stroke, StrokeCap.Round)
        fun poly(vararg points: Float) {
            val path = Path().apply {
                moveTo(points[0] * u, points[1] * u)
                for (i in 2 until points.size step 2) lineTo(points[i] * u, points[i+1] * u)
            }
            drawPath(path, color, style = Stroke(stroke, cap = StrokeCap.Round))
        }
        fun ring(x: Float, y: Float, radius: Float) = drawCircle(color, radius*u, point(x,y), style = Stroke(stroke))
        when (icon) {
            Glyph.Market -> { poly(3f,17f,8f,12f,12f,14f,20f,6f); line(3f,21f,21f,21f) }
            Glyph.Watch -> poly(6f,4f,18f,4f,18f,21f,12f,17f,6f,21f,6f,4f)
            Glyph.Trade -> { line(7f,3f,7f,21f); line(17f,3f,17f,21f); line(7f,8f,7f,13f); line(17f,11f,17f,16f)
                poly(4f,8f,10f,8f,10f,14f,4f,14f,4f,8f); poly(14f,10f,20f,10f,20f,17f,14f,17f,14f,10f) }
            Glyph.Portfolio -> { poly(4f,8f,20f,8f,20f,19f,4f,19f,4f,8f); poly(4f,8f,16f,4f,20f,8f); line(15f,13f,19f,13f) }
            Glyph.Search -> { ring(10f,10f,6f); line(15f,15f,21f,21f) }
            Glyph.Settings -> { line(4f,6f,20f,6f); line(4f,12f,20f,12f); line(4f,18f,20f,18f)
                line(8f,4f,8f,8f); line(16f,10f,16f,14f); line(11f,16f,11f,20f) }
            Glyph.Back -> { poly(11f,6f,5f,12f,11f,18f); line(5f,12f,20f,12f) }
            Glyph.Add -> { line(5f,12f,19f,12f); line(12f,5f,12f,19f) }
            Glyph.Check -> poly(5f,12f,10f,17f,19f,7f)
            Glyph.Close -> { line(6f,6f,18f,18f); line(6f,18f,18f,6f) }
            Glyph.Up -> poly(6f,15f,12f,9f,18f,15f)
            Glyph.Down -> poly(6f,9f,12f,15f,18f,9f)
            Glyph.Expand -> { poly(4f,9f,4f,4f,9f,4f); poly(15f,4f,20f,4f,20f,9f)
                poly(20f,15f,20f,20f,15f,20f); poly(9f,20f,4f,20f,4f,15f) }
            Glyph.Shrink -> { poly(4f,9f,9f,9f,9f,4f); poly(15f,4f,15f,9f,20f,9f)
                poly(20f,15f,15f,15f,15f,20f); poly(9f,20f,9f,15f,4f,15f) }
            Glyph.Crosshair -> { ring(12f,12f,6f); line(12f,3f,12f,7f); line(12f,17f,12f,21f)
                line(3f,12f,7f,12f); line(17f,12f,21f,12f) }
            Glyph.More -> { for (x in 5..19 step 7) drawCircle(color, 1.3f*u, point(x.toFloat(),12f)) }
        }
    }
}

@Composable
internal fun Tool(icon: Glyph, label: String, action: () -> Unit, modifier: Modifier = Modifier, enabled: Boolean = true) {
    val p = LocalParityColors.current
    Box(modifier.sizeIn(minWidth = Target, minHeight = Target)
        .clickable(enabled = enabled, role = Role.Button, onClick = action)
        .semantics { contentDescription = label }, contentAlignment = Alignment.Center) {
        Mark(icon, if (enabled) p.ink else p.quiet)
    }
}

@Composable
internal fun Rule(modifier: Modifier = Modifier) =
    HorizontalDivider(modifier, thickness = 1.dp, color = LocalParityColors.current.divider)

@Composable
internal fun Heading(
    title: String, note: String? = null, modifier: Modifier = Modifier,
    style: TextStyle = MaterialTheme.typography.displayMedium,
) {
    val p = LocalParityColors.current
    Column(modifier.padding(top = 16.dp, bottom = 16.dp), verticalArrangement = Arrangement.spacedBy(4.dp)) {
        Text(title, Modifier.semantics { heading() }, style = style, color = p.ink)
        if (note != null) Text(note, color = p.quiet, style = MaterialTheme.typography.bodyMedium)
    }
}

@Composable
internal fun SectionName(title: String, modifier: Modifier = Modifier) =
    Text(title, modifier.padding(vertical = 12.dp).semantics { heading() }, style = MaterialTheme.typography.titleLarge)

@Composable
internal fun DataValue(value: String, modifier: Modifier = Modifier, color: Color = LocalParityColors.current.ink,
                       style: TextStyle = Financial, alignment: TextAlign = TextAlign.End) =
    Text(value, modifier, color = color, style = style, textAlign = alignment)

@Composable
internal fun StateLabel(text: String, color: Color = LocalParityColors.current.quiet, modifier: Modifier = Modifier) {
    Row(modifier, verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(8.dp)) {
        Box(Modifier.size(5.dp).background(color))
        Text(text, color = color, style = MaterialTheme.typography.labelMedium)
    }
}

@Composable
internal fun Segment(label: String, selected: Boolean, action: () -> Unit, modifier: Modifier = Modifier, enabled: Boolean = true) {
    val p = LocalParityColors.current
    Box(modifier.sizeIn(minWidth = Target, minHeight = Target).selectable(selected, enabled = enabled, role = Role.Tab, onClick = action)
        .padding(horizontal = 10.dp), contentAlignment = Alignment.Center) {
        Text(label, style = MaterialTheme.typography.labelLarge, color = if (selected) p.ink else p.quiet)
        if (selected) Box(Modifier.align(Alignment.BottomCenter).height(2.dp).fillMaxWidth().background(p.ink))
    }
}

@Composable
internal fun ActionLabel(
    label: String, onClick: () -> Unit, modifier: Modifier = Modifier, enabled: Boolean = true,
    solid: Boolean = false, stroke: Boolean = false, tint: Color = LocalParityColors.current.ink,
) {
    val p = LocalParityColors.current
    val fill = if (solid && enabled) p.ink else Color.Transparent
    val foreground = if (!enabled) p.quiet else if (solid) p.canvas else tint
    Box(modifier.sizeIn(minWidth = Target, minHeight = Target).background(fill, Corner)
        .then(if (stroke || solid && !enabled) Modifier.border(1.dp, p.control, Corner) else Modifier)
        .clickable(enabled = enabled, role = Role.Button, onClick = onClick)
        .padding(horizontal = 12.dp, vertical = 8.dp), contentAlignment = Alignment.Center) {
        Text(label, style = MaterialTheme.typography.labelLarge, color = foreground, textAlign = TextAlign.Center)
    }
}

@Composable
internal fun SearchInput(query: String, change: (String) -> Unit, modifier: Modifier = Modifier, submit: () -> Unit = {}) {
    val p = LocalParityColors.current
    BasicTextField(query, change, modifier.fillMaxWidth().semantics { contentDescription = "Search by symbol or name" },
        textStyle = MaterialTheme.typography.bodyLarge.copy(color = p.ink), singleLine = true,
        cursorBrush = SolidColor(p.ink), keyboardOptions = KeyboardOptions(imeAction = ImeAction.Search),
        keyboardActions = KeyboardActions(onSearch = { submit() }), decorationBox = { field ->
            Row(Modifier.fillMaxWidth().heightIn(min = Target).background(p.surface, Corner)
                .border(1.dp, p.control, Corner).padding(horizontal = 12.dp, vertical = 8.dp),
                verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(10.dp)) {
                Mark(Glyph.Search, p.quiet, Modifier.size(18.dp))
                Box(Modifier.weight(1f)) {
                    if (query.isEmpty()) Text("Search by symbol or name", color = p.quiet, style = MaterialTheme.typography.bodyMedium)
                    field()
                }
            }
        })
}

@Composable
internal fun Readout(label: String, value: String?, numeric: Boolean = false) {
    val p = LocalParityColors.current
    Row(Modifier.fillMaxWidth().heightIn(min = 44.dp).padding(vertical = 8.dp),
        horizontalArrangement = Arrangement.spacedBy(12.dp), verticalAlignment = Alignment.CenterVertically) {
        Text(label, Modifier.weight(.44f), color = p.quiet, style = MaterialTheme.typography.bodyMedium)
        if (numeric) DataValue(value ?: "Unavailable", Modifier.weight(.56f))
        else Text(value ?: "Unavailable", Modifier.weight(.56f), style = MaterialTheme.typography.bodyMedium, textAlign = TextAlign.End)
    }
    Rule()
}

@Composable
internal fun Notice(title: String, detail: String, retry: (() -> Unit)? = null) {
    val p = LocalParityColors.current
    Column(Modifier.fillMaxWidth().padding(vertical = 16.dp), verticalArrangement = Arrangement.spacedBy(6.dp)) {
        Text(title, style = MaterialTheme.typography.titleMedium)
        Text(detail, color = p.quiet, style = MaterialTheme.typography.bodyMedium)
        if (retry != null) ActionLabel("Try again", retry, stroke = true)
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
internal fun ParitySheet(title: String, close: () -> Unit, content: @Composable ColumnScope.() -> Unit) {
    val p = LocalParityColors.current
    ModalBottomSheet(onDismissRequest = close, sheetState = rememberModalBottomSheetState(skipPartiallyExpanded = true),
        shape = Corner, containerColor = p.surface, contentColor = p.ink, dragHandle = null) {
        Column(Modifier.widthIn(max = 640.dp).fillMaxWidth().align(Alignment.CenterHorizontally)
            .padding(start = Edge, end = Edge, bottom = 12.dp)) {
            Row(Modifier.fillMaxWidth().heightIn(min = 52.dp), verticalAlignment = Alignment.CenterVertically) {
                Text(title, Modifier.weight(1f).semantics { heading() }, style = MaterialTheme.typography.headlineSmall)
                Tool(Glyph.Close, "Close", close)
            }
            Rule()
            content()
        }
    }
}
