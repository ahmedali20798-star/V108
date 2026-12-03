package com.canon.multicampro.data.driver

import com.canon.multicampro.domain.model.CameraProtocol
import com.canon.multicampro.domain.model.CameraTelemetry
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.IOException
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.Socket
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.concurrent.TimeUnit
import javax.net.SocketFactory

/** Experimental Canon EOS Utility-compatible transport. No CCAPI activation required.
 * Protocol framing reference: libgphoto2 camlibs/ptp2/ptpip.c.
 * Recording and autofocus intentionally disabled until hardware verification. Exposure uses explicit Canon property codes.
 */
class PtpIpDriver(
    private val host: String,
    private val port: Int,
    private val socketFactory: SocketFactory,
    private val guid: ByteArray
) : ICameraDriver {
    override val protocol = CameraProtocol.PTP_IP
    override val identityKey get() = "ptpip://$host:$port"
    private val busMutex = Mutex()
    private var command: Socket? = null
    private var event: Socket? = null
    private var tx = 0
    private var open = false
    private var healthy = false
    private var firstFrame: ByteArray? = null
    private var oldMode: Int? = null
    private var oldOutput: Int? = null
    private var changedMode = false
    private var changedOutput = false
    @Volatile private var telemetry = CameraTelemetry(modelName = "Canon PTP/IP", shutterSpeed = "—", aperture = "—", iso = "—", whiteBalance = "—", batteryLevel = "—")

    private fun socket(): Socket {
        val parts = host.trim().split('.').map { it.toIntOrNull() ?: -1 }
        require(parts.size == 4 && parts.all { it in 0..255 }) { "PTP/IP requires the camera IPv4 address" }
        require(port in 1..65535)
        val address = InetAddress.getByAddress(parts.map { it.toByte() }.toByteArray())
        val s = socketFactory.createSocket()
        try {
            s.connect(InetSocketAddress(address, port), 8000)
            s.tcpNoDelay = true
            s.soTimeout = 30000
            return s
        } catch (e: Exception) {
            s.close()
            throw IOException("PTP/IP TCP $host:$port: ${e.message}", e)
        }
    }

    override suspend fun connect(): CameraTelemetry {
        try {
            val c = socket().also { command = it }
            PtpIpWire.send(c, 1, guid + "CanonMultiCamPro\u0000".toByteArray(Charsets.UTF_16LE) + PtpIpWire.ints(0x10000))
            val ack = PtpIpWire.read(c)
            if (ack.type != 2 || ack.body.size < 26) throw IOException("PTP/IP pairing rejected: type=${ack.type}; use EOS Utility pairing mode")
            val connectionId = PtpIpWire.buffer(ack.body).int
            val cameraName = String(ack.body, 20, ack.body.size - 24, Charsets.UTF_16LE).substringBefore('\u0000').ifBlank { "Canon EOS" }
            val e = socket().also { event = it }
            PtpIpWire.send(e, 3, PtpIpWire.ints(connectionId))
            if (PtpIpWire.read(e).type != 4) throw IOException("PTP/IP event channel rejected")
            c.soTimeout = 5000
            e.soTimeout = 0
            Thread({ drainEvents(e) }, "CanonPtpIpEvents").apply { isDaemon = true; start() }
            tx = 0
            checked(0x1002, intArrayOf(1))
            open = true
            checked(0x9114, intArrayOf(1))
            checked(0x9115, intArrayOf(1))
            val props = pollEvents()
            oldMode = props[0xD1B1]
            oldOutput = props[0xD1B0]
            // Explicit experimental EOS EVF setup, matching the verified USB configuration.
            if (oldMode != 1) { property(0xD1B1, 1); changedMode = true }
            if (oldOutput == null || oldOutput!! and 1.inv() == 0) { property(0xD1B0, 2); changedOutput = true }
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(12)
            while (System.nanoTime() < deadline && firstFrame == null) {
                pollEvents()
                firstFrame = frame()
                if (firstFrame == null) delay(150)
            }
            if (firstFrame == null) throw IOException("PTP/IP EVF: no JPEG after startup; confirm camera pairing and shooting mode")
            telemetry = telemetry.copy(modelName = cameraName, serialOrIdentity = identityKey)
            return telemetry
        } catch (e: Exception) {
            close()
            throw e
        }
    }

    private fun drainEvents(s: Socket) {
        try {
            while (!s.isClosed) {
                val packet = PtpIpWire.read(s)
                if (packet.type == 13) PtpIpWire.send(s, 14, byteArrayOf())
            }
        } catch (_: IOException) {
            if (!s.isClosed) runCatching { command?.close() }
        }
    }

    private fun transact(op: Int, params: IntArray = intArrayOf(), data: ByteArray? = null): PtpIpWire.Result {
        val c = command ?: throw IOException("PTP/IP command channel closed")
        healthy = false
        val result = PtpIpWire.transact(c, op, tx++, params, data)
        healthy = true
        return result
    }
    private fun checked(op: Int, params: IntArray = intArrayOf(), data: ByteArray? = null): ByteArray? {
        val r = transact(op, params, data)
        if (r.code != 0x2001) throw IOException("PTP/IP op=0x${op.toString(16)} rejected: 0x${r.code.toString(16)}")
        return r.data
    }
    private suspend fun property(id: Int, value: Int) {
        repeat(3) {
            val r = transact(0x9110, data = PtpIpWire.ints(12, id, value))
            if (r.code == 0x2001) return
            if (!EvfReadiness.isTransient(r.code)) throw IOException("PTP/IP property 0x${id.toString(16)} rejected: 0x${r.code.toString(16)}")
            delay(150)
            pollEvents()
        }
        throw IOException("PTP/IP property 0x${id.toString(16)} not ready")
    }
    private fun pollEvents(): Map<Int, Int> {
        val r = transact(0x9116)
        if (EvfReadiness.isTransient(r.code)) return emptyMap()
        if (r.code != 0x2001) throw IOException("PTP/IP GetEvent rejected: 0x${r.code.toString(16)}")
        val payload = r.data ?: return emptyMap()
        telemetry = EosControls.update(telemetry, EosControls.eventValues(payload))
        return EvfReadiness.eventProperties(payload)
    }
    private fun frame(): ByteArray? {
        val r = transact(0x9153, intArrayOf(0x00200000, 0, 0))
        if (EvfReadiness.isTransient(r.code)) return null
        if (r.code != 0x2001) throw IOException("PTP/IP EVF rejected: 0x${r.code.toString(16)}")
        return r.data?.let(EvfJpegParser::extract)
    }
    override fun streamFramesAndTelemetry(): Flow<Pair<ByteArray?, CameraTelemetry>> = flow {
        var count = 0
        var start = System.nanoTime()
        var lastEvents = start
        while (currentCoroutineContext().isActive) {
            val jpeg = busMutex.withLock {
                val image = firstFrame?.also { firstFrame = null } ?: frame()
                val time = System.nanoTime()
                if (time - lastEvents >= 1_000_000_000L) { pollEvents(); lastEvents = time }
                image
            }
            val now = System.nanoTime()
            if (jpeg != null) {
                count++
                val elapsed = now - start
                if (elapsed >= 1_000_000_000L) {
                    telemetry = telemetry.copy(fps = (count * 1e9 / elapsed).toFloat())
                    start = now; count = 0
                }
                telemetry = telemetry.copy(lastFrameMonoNanos = android.os.SystemClock.elapsedRealtimeNanos())
            }
            emit(jpeg to telemetry)
            delay(if (jpeg == null) 100L else 25L)
        }
    }
    override suspend fun refreshStatus() = busMutex.withLock {
        if (!open || !healthy) throw IOException("PTP/IP not connected")
        pollEvents()
        val result = CameraStatusReader.read { op, params ->
            transact(op, params).let { it.data.takeIf { _ -> it.code == 0x2001 } }
        }
        telemetry = telemetry.copy(batteryLevel = result.battery ?: telemetry.batteryLevel, storageFreeBytes = result.freeBytes)
    }
    private fun unsupported(): Nothing = throw UnsupportedOperationException("PTP/IP preview only; use camera controls")
    override suspend fun setRecording(start: Boolean): Unit = unsupported()
    override suspend fun triggerShutter(): Unit = unsupported()
    override suspend fun triggerTouchAf(normalizedX: Float, normalizedY: Float): Unit = unsupported()
    override suspend fun setExposure(key: String, value: String) = busMutex.withLock {
        if (!open || !healthy) throw IOException("PTP/IP not connected")
        val (prop, number) = EosControls.encode(key, value)
        if (prop == 0xD10A) property(0xD109, 9)
        property(prop, number)
    }
    override suspend fun close() = busMutex.withLock {
        if (open && healthy) {
            runCatching {
                if (changedOutput) oldOutput?.let { checked(0x9110, data = PtpIpWire.ints(12, 0xD1B0, it)) }
                if (changedMode) oldMode?.let { checked(0x9110, data = PtpIpWire.ints(12, 0xD1B1, it)) }
                checked(0x1003)
            }
        }
        open = false; healthy = false
        runCatching { event?.close() }; runCatching { command?.close() }
        event = null; command = null; firstFrame = null
    }
}

internal object PtpIpWire {
    private const val MAX = 8 * 1024 * 1024
    data class Packet(val type: Int, val body: ByteArray)
    data class Result(val code: Int, val data: ByteArray?)
    fun buffer(bytes: ByteArray): ByteBuffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
    private fun alloc(n: Int) = ByteBuffer.allocate(n).order(ByteOrder.LITTLE_ENDIAN)
    fun ints(vararg values: Int): ByteArray = alloc(values.size * 4).apply { values.forEach { putInt(it) } }.array()
    fun send(s: Socket, type: Int, body: ByteArray) {
        s.getOutputStream().apply { write(ints(8 + body.size, type)); write(body); flush() }
    }
    fun read(s: Socket): Packet {
        val input = DataInputStream(s.getInputStream())
        val head = ByteArray(8).also(input::readFully)
        val b = buffer(head)
        val length = b.int
        if (length !in 8..MAX) throw IOException("PTP/IP invalid packet size $length")
        return Packet(b.int, ByteArray(length - 8).also(input::readFully))
    }
    fun transact(s: Socket, op: Int, tx: Int, params: IntArray, data: ByteArray?): Result {
        require(params.size <= 5)
        val req = alloc(10 + params.size * 4).putInt(if (data == null) 1 else 2).putShort(op.toShort()).putInt(tx)
        params.forEach { req.putInt(it) }
        send(s, 6, req.array())
        if (data != null) {
            send(s, 9, alloc(12).putInt(tx).putLong(data.size.toLong()).array())
            send(s, 12, ints(tx) + data)
        }
        var length: Long? = null
        var ended = false
        val payload = ByteArrayOutputStream()
        repeat(4096) {
            val packet = read(s)
            val b = buffer(packet.body)
            when (packet.type) {
                13 -> send(s, 14, byteArrayOf())
                7 -> {
                    if (b.remaining() < 6) throw IOException("PTP/IP short response")
                    val code = b.short.toInt() and 0xffff
                    if (b.int != tx) throw IOException("PTP/IP response transaction mismatch")
                    if (code == 0x2001 && length != null && (!ended || payload.size().toLong() != length)) throw IOException("PTP/IP incomplete data")
                    return Result(code, if (length == null) null else payload.toByteArray())
                }
                9 -> {
                    if (length != null || b.remaining() != 12 || b.int != tx) throw IOException("PTP/IP invalid start data")
                    length = b.long
                    if (length !in 0L..MAX.toLong()) throw IOException("PTP/IP invalid data length")
                }
                10, 12 -> {
                    if (length == null || ended || b.remaining() < 4 || b.int != tx) throw IOException("PTP/IP invalid data packet")
                    if (payload.size().toLong() + b.remaining() > length!!) throw IOException("PTP/IP data overflow")
                    payload.write(packet.body, 4, b.remaining())
                    ended = packet.type == 12
                }
                else -> throw IOException("PTP/IP unexpected packet ${packet.type}")
            }
        }
        throw IOException("PTP/IP packet limit exceeded")
    }
}
