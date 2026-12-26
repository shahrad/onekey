package ir.onekey

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.net.VpnService
import android.os.Build
import android.os.Bundle
import android.os.ParcelFileDescriptor
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.animation.core.RepeatMode
import androidx.compose.animation.core.animateFloat
import androidx.compose.animation.core.infiniteRepeatable
import androidx.compose.animation.core.rememberInfiniteTransition
import androidx.compose.animation.core.tween
import androidx.compose.foundation.background
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.Lock
import androidx.compose.material.icons.filled.PowerSettingsNew
import androidx.compose.material3.Icon
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.material3.darkColorScheme
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.draw.scale
import androidx.compose.ui.graphics.Brush
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.core.app.NotificationCompat
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import androidx.lifecycle.lifecycleScope
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.net.HttpURLConnection
import java.net.InetSocketAddress
import java.net.Socket
import java.net.URL

// ==================== ۱) مدل‌ها ====================

enum class Proto(val label: String, val rank: Int) {
    VLESS_REALITY("VLESS+Reality", 100),
    RELAY("Relay-IR", 95),
    HYSTERIA2("Hysteria2", 90),
    NAIVE("Naive", 85),
    SS2022("Shadowsocks-2022", 80),
    TROJAN("Trojan", 70),
    VMESS_WS("VMess+WS", 50),
    DNSTT("DNSTT", 20)
}

data class Node(
    val id: String,
    val name: String,
    val proto: Proto,
    val host: String,
    val port: Int,
    val raw: String
)

sealed interface ConnectionState {
    data object Idle : ConnectionState
    data class Probing(val tried: Int, val total: Int) : ConnectionState
    data class Connecting(val node: Node) : ConnectionState
    data class Connected(val node: Node, val rttMs: Int) : ConnectionState
    data class Degraded(val node: Node, val rttMs: Int) : ConnectionState
    data object Blackout : ConnectionState
    data class Failed(val reason: String) : ConnectionState
}

// ==================== ۲) ذخیره‌سازی کانفیگ ====================

class ConfigStore(private val ctx: Context) {

    private val prefs = ctx.getSharedPreferences("onekey", Context.MODE_PRIVATE)

    fun nodes(): List<Node> = DEFAULT_NODES

    fun candidates(): List<Node> =
        nodes().sortedByDescending { it.proto.rank - prefs.getInt("fail_${it.id}", 0) * 20 }

    fun penalize(node: Node) {
        val k = "fail_${node.id}"
        prefs.edit().putInt(k, prefs.getInt(k, 0) + 1).apply()
    }

    fun reward(node: Node) {
        prefs.edit().putInt("fail_${node.id}", 0).apply()
    }

    companion object {
        // ⚠️ این‌ها نمونه‌اند (IPهای TEST-NET). با کانفیگ واقعی خودت عوض کن.
        val DEFAULT_NODES = listOf(
            Node(
                id = "nl-1",
                name = "NL · Reality",
                proto = Proto.VLESS_REALITY,
                host = "203.0.113.10",
                port = 443,
                raw = """{"type":"vless","server":"203.0.113.10","server_port":443}"""
            ),
            Node(
                id = "de-1",
                name = "DE · Hysteria2",
                proto = Proto.HYSTERIA2,
                host = "203.0.113.20",
                port = 443,
                raw = """{"type":"hysteria2","server":"203.0.113.20","server_port":443}"""
            ),
            Node(
                id = "ir-relay-1",
                name = "IR-Relay · Blackout",
                proto = Proto.RELAY,
                host = "198.51.100.5",
                port = 8443,
                raw = """{"type":"vless","server":"198.51.100.5","server_port":8443}"""
            )
        )
    }
}

// ==================== ۳) سنجش شبکه ====================

class Probe {

    /** تأخیر دست‌دهی TCP (میلی‌ثانیه) یا -1 در صورت شکست. */
    fun tcp(host: String, port: Int, timeoutMs: Int = 2500): Int = try {
        val t0 = System.nanoTime()
        Socket().use { s -> s.connect(InetSocketAddress(host, port), timeoutMs) }
        ((System.nanoTime() - t0) / 1_000_000L).toInt()
    } catch (t: Throwable) {
        -1
    }

    /** تأخیر HTTP (میلی‌ثانیه) یا -1. */
    fun http(url: String, timeoutMs: Int = 4000): Int = try {
        val t0 = System.nanoTime()
        val c = (URL(url).openConnection() as HttpURLConnection).apply {
            connectTimeout = timeoutMs
            readTimeout = timeoutMs
            requestMethod = "GET"
            instanceFollowRedirects = false
            setRequestProperty("User-Agent", "Mozilla/5.0")
        }
        val code = c.responseCode
        c.disconnect()
        if (code in 200..399) ((System.nanoTime() - t0) / 1_000_000L).toInt() else -1
    } catch (t: Throwable) {
        -1
    }
}

// ==================== ۴) پل هسته تونل ====================

/**
 * اینجا جای وصل کردن هسته واقعی (sing-box / Xray) است.
 * تا وقتی available = false باشد، اپ فقط «تشخیص و مسابقه» را انجام می‌دهد
 * و در نهایت پیام «هسته وصل نشده» نشان می‌دهد. این عمدی است.
 */
object CoreBridge {
    val available: Boolean get() = false

    fun start(tunFd: Int, configJson: String): Boolean {
        // TODO: libbox.NewService(configJson, platformInterface).Start()
        return false
    }

    fun stop() {
        // TODO: service.Close()
    }
}

interface Connector {
    suspend fun connect(node: Node): Boolean
    suspend fun disconnect()
}

class VpnConnector(private val ctx: Context) : Connector {
    override suspend fun connect(node: Node): Boolean {
        if (!CoreBridge.available) return false
        return OneKeyVpnService.start(ctx, node)
    }

    override suspend fun disconnect() {
        OneKeyVpnService.stop(ctx)
    }
}

// ==================== ۵) موتور انتخاب هوشمند ====================

class RaceEngine(
    private val store: ConfigStore,
    private val probe: Probe,
    private val connector: Connector
) {
    private val _state = MutableStateFlow<ConnectionState>(ConnectionState.Idle)
    val state: StateFlow<ConnectionState> = _state.asStateFlow()

    private var job: Job? = null
    var active: Node? = null
        private set

    val isActive: Boolean get() = active != null

    fun start(scope: CoroutineScope) {
        job?.cancel()
        job = scope.launch(Dispatchers.IO) { runConnect() }
    }

    fun stop(scope: CoroutineScope) {
        job?.cancel()
        active = null
        _state.value = ConnectionState.Idle
        scope.launch(Dispatchers.IO) { runCatching { connector.disconnect() } }
    }

    private suspend fun runConnect() {
        while (currentCoroutineContext().isActive) {
            val node = attemptConnect() ?: return
            val stopped = monitor(node)
            if (stopped) return
            active = null
        }
    }

    private suspend fun attemptConnect(): Node? {
        _state.value = ConnectionState.Probing(0, 0)

        // ۱) تشخیص قطعی سراسری: بین‌الملل بسته ولی داخلی باز
        val intl = withContext(Dispatchers.IO) { probe.http(CANARY_INTL, 3000) }
        if (intl < 0) {
            val local = withContext(Dispatchers.IO) { probe.http(CANARY_LOCAL, 2500) }
            if (local >= 0) {
                _state.value = ConnectionState.Blackout
                return null
            }
        }

        // ۲) مسابقه RTT بین کاندیدها
        val cands = store.candidates().take(MAX_PARALLEL)
        if (cands.isEmpty()) {
            _state.value = ConnectionState.Failed("کانفیگی موجود نیست")
            return null
        }
        _state.value = ConnectionState.Probing(0, cands.size)
        val ranked = race(cands)
        if (ranked.isEmpty()) {
            _state.value = ConnectionState.Failed("هیچ سروری پاسخ نداد")
            return null
        }

        // ۳) اتصال به ترتیب بهترین RTT + تأیید عبور ترافیک
        for ((node, rtt) in ranked) {
            _state.value = ConnectionState.Connecting(node)
            val ok = runCatching { connector.connect(node) }.getOrDefault(false)
            if (!ok) {
                store.penalize(node)
                continue
            }
            val verify = withContext(Dispatchers.IO) { probe.http(CANARY_INTL, 6000) }
            if (verify < 0) {
                runCatching { connector.disconnect() }
                store.penalize(node)
                continue
            }
            active = node
            store.reward(node)
            _state.value = ConnectionState.Connected(node, rtt)
            return node
        }

        _state.value = ConnectionState.Failed("هسته تونل وصل نشده — docs/CORE.md")
        return null
    }

    private suspend fun race(cands: List<Node>): List<Pair<Node, Int>> = coroutineScope {
        val jobs = cands.mapIndexed { i, node ->
            async {
                delay(i.toLong() * STAGGER_MS)
                val rtt = withContext(Dispatchers.IO) { probe.tcp(node.host, node.port, TIMEOUT_MS) }
                if (rtt >= 0) node to rtt else null
            }
        }
        jobs.awaitAll().filterNotNull().sortedBy { it.second }
    }

    /** true = کاربر قطع کرد، false = نیاز به اتصال مجدد. */
    private suspend fun monitor(node: Node): Boolean {
        var fails = 0
        while (currentCoroutineContext().isActive) {
            delay(HEALTH_INTERVAL)
            if (active == null) return true
            val rtt = withContext(Dispatchers.IO) { probe.http(CANARY_INTL, 5000) }
            if (rtt < 0) {
                fails++
                if (fails >= 2) {
                    store.penalize(node)
                    runCatching { connector.disconnect() }
                    return false
                }
                _state.value = ConnectionState.Degraded(node, 0)
            } else {
                fails = 0
                _state.value = ConnectionState.Connected(node, rtt)
            }
        }
        return true
    }

    companion object {
        private const val CANARY_INTL = "https://www.gstatic.com/generate_204"
        private const val CANARY_LOCAL = "https://www.aparat.com"
        private const val MAX_PARALLEL = 5
        private const val STAGGER_MS = 250L
        private const val TIMEOUT_MS = 2500
        private const val HEALTH_INTERVAL = 20_000L
    }
}

// ==================== ۶) سرویس VPN ====================

class OneKeyVpnService : VpnService() {

    private var tun: ParcelFileDescriptor? = null

    override fun onCreate() {
        super.onCreate()
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val ch = NotificationChannel(CHANNEL, "OneKey", NotificationManager.IMPORTANCE_LOW)
            getSystemService(NotificationManager::class.java).createNotificationChannel(ch)
        }
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (intent?.action == ACTION_START) {
            if (Build.VERSION.SDK_INT >= 34) {
                startForeground(
                    NOTIF_ID, buildNotification(),
                    ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE
                )
            } else {
                startForeground(NOTIF_ID, buildNotification())
            }
            establish(intent.getStringExtra(EXTRA_CONFIG) ?: "")
        }
        return START_STICKY
    }

    private fun establish(configJson: String) {
        val builder = Builder()
            .setSession("OneKey")
            .setMtu(1400)
            .addAddress("10.10.0.2", 30)
            .addRoute("0.0.0.0", 0)
            .addAddress("fd00::2", 126)
            .addRoute("::", 0)
            .addDnsServer("1.1.1.1")
            .setBlocking(true)

        tun = builder.establish() ?: return
        tun?.fd?.let { CoreBridge.start(it, configJson) }
    }

    private fun teardown() {
        runCatching { CoreBridge.stop() }
        runCatching { tun?.close() }
        tun = null
    }

    override fun onDestroy() {
        teardown()
        super.onDestroy()
    }

    private fun buildNotification(): Notification {
        val open = PendingIntent.getActivity(
            this, 0, Intent(this, MainActivity::class.java), PendingIntent.FLAG_IMMUTABLE
        )
        return NotificationCompat.Builder(this, CHANNEL)
            .setContentTitle("OneKey")
            .setContentText("اتصال فعال است")
            .setSmallIcon(android.R.drawable.ic_lock_lock)
            .setOngoing(true)
            .setContentIntent(open)
            .build()
    }

    companion object {
        private const val CHANNEL = "onekey"
        private const val NOTIF_ID = 1001
        const val ACTION_START = "ir.onekey.START"
        const val EXTRA_CONFIG = "config"

        fun prepare(ctx: Context): Intent? = VpnService.prepare(ctx)

        fun start(ctx: Context, node: Node): Boolean {
            val i = Intent(ctx, OneKeyVpnService::class.java)
                .setAction(ACTION_START)
                .putExtra(EXTRA_CONFIG, node.raw)
            ctx.startForegroundService(i)
            return true
        }

        fun stop(ctx: Context) {
            ctx.stopService(Intent(ctx, OneKeyVpnService::class.java))
        }
    }
}

// ==================== ۷) رابط کاربری تک‌کلید ====================

@Composable
fun OneKeyTheme(content: @Composable () -> Unit) {
    MaterialTheme(
        colorScheme = darkColorScheme(
            primary = Color(0xFF22C55E),
            background = Color(0xFF0B1020),
            surface = Color(0xFF101828)
        ),
        content = content
    )
}

@Composable
fun HomeScreen(state: ConnectionState, onToggle: () -> Unit) {

    val (label, color, sub) = describe(state)

    val pulse by rememberInfiniteTransition(label = "pulse").animateFloat(
        initialValue = 0.92f,
        targetValue = 1.0f,
        animationSpec = infiniteRepeatable(tween(1200), RepeatMode.Reverse),
        label = "pulse"
    )

    Box(
        modifier = Modifier
            .fillMaxSize()
            .background(Brush.verticalGradient(listOf(Color(0xFF0B1020), Color(0xFF101828)))),
        contentAlignment = Alignment.Center
    ) {
        Column(horizontalAlignment = Alignment.CenterHorizontally) {

            Text(
                text = "ONEKEY",
                color = Color.White.copy(alpha = 0.55f),
                fontSize = 13.sp,
                letterSpacing = 6.sp
            )

            Spacer(Modifier.height(36.dp))

            Box(
                modifier = Modifier
                    .size(230.dp)
                    .scale(if (state is ConnectionState.Connected) pulse else 1f)
                    .clip(CircleShape)
                    .background(color.copy(alpha = 0.16f))
                    .clickable { onToggle() },
                contentAlignment = Alignment.Center
            ) {
                Box(
                    modifier = Modifier
                        .size(165.dp)
                        .clip(CircleShape)
                        .background(color),
                    contentAlignment = Alignment.Center
                ) {
                    Icon(
                        imageVector = if (state is ConnectionState.Connected) Icons.Filled.Lock
                        else Icons.Filled.PowerSettingsNew,
                        contentDescription = null,
                        tint = Color.White,
                        modifier = Modifier.size(64.dp)
                    )
                }
            }

            Spacer(Modifier.height(28.dp))

            Text(
                text = label,
                color = Color.White,
                fontSize = 22.sp,
                fontWeight = FontWeight.SemiBold
            )

            Spacer(Modifier.height(8.dp))

            Text(
                text = sub,
                color = Color.White.copy(alpha = 0.6f),
                fontSize = 14.sp,
                textAlign = TextAlign.Center,
                modifier = Modifier.padding(horizontal = 32.dp)
            )
        }
    }
}

private fun describe(s: ConnectionState): Triple<String, Color, String> = when (s) {
    is ConnectionState.Idle ->
        Triple("قطع", Color(0xFF64748B), "برای اتصال ضربه بزن")
    is ConnectionState.Probing ->
        Triple("در حال بررسی…", Color(0xFFF59E0B), "جست‌وجوی بهترین مسیر")
    is ConnectionState.Connecting ->
        Triple("در حال اتصال…", Color(0xFFF59E0B), s.node.name)
    is ConnectionState.Connected ->
        Triple("متصل", Color(0xFF22C55E), "${s.node.name}  •  ${s.rttMs}ms")
    is ConnectionState.Degraded ->
        Triple("اتصال ناپایدار", Color(0xFFF59E0B), s.node.name)
    is ConnectionState.Blackout ->
        Triple("قطعی سراسری", Color(0xFFEF4444), "حالت اضطراری فعال شد")
    is ConnectionState.Failed ->
        Triple("ناموفق", Color(0xFFEF4444), s.reason)
}

// ==================== ۸) اکتیویتی اصلی ====================

class MainActivity : ComponentActivity() {

    private lateinit var engine: RaceEngine

    private val vpnPermission = registerForActivityResult(
        ActivityResultContracts.StartActivityForResult()
    ) { result ->
        if (result.resultCode == RESULT_OK) engine.start(lifecycleScope)
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        engine = RaceEngine(
            store = ConfigStore(this),
            probe = Probe(),
            connector = VpnConnector(this)
        )

        setContent {
            OneKeyTheme {
                val state by engine.state.collectAsStateWithLifecycle()
                HomeScreen(
                    state = state,
                    onToggle = {
                        if (engine.isActive) {
                            engine.stop(lifecycleScope)
                        } else {
                            val intent = OneKeyVpnService.prepare(this)
                            if (intent != null) vpnPermission.launch(intent)
                            else engine.start(lifecycleScope)
                        }
                    }
                )
            }
        }
    }
}
