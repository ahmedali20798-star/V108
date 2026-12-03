package com.canon.multicampro.data.network

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import okhttp3.OkHttpClient
import java.io.IOException
import java.net.InetAddress
import java.net.Socket
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import javax.net.SocketFactory

/**
 * Binds camera HTTP & raw PTP/IP sockets strictly to the active Wi-Fi Network.
 * Prevents Android OS from silently routing 192.168.1.x camera traffic over 4G/5G mobile data
 * when the Canon camera Wi-Fi Access Point has no Internet gateway.
 */
class NetworkBinder(context: Context) {

    private val connectivityManager =
        context.applicationContext.getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager

    private val initialized = AtomicBoolean(false)
    private val wifiNetworkRef = AtomicReference<Network?>(null)

    private val networkCallback = object : ConnectivityManager.NetworkCallback() {
        override fun onAvailable(network: Network) {
            wifiNetworkRef.set(network)
        }

        override fun onLost(network: Network) {
            wifiNetworkRef.compareAndSet(network, null)
        }
    }

    fun init() {
        if (!initialized.compareAndSet(false, true)) return
        refreshCurrentWifiNetwork()
        val request = NetworkRequest.Builder()
            .addTransportType(NetworkCapabilities.TRANSPORT_WIFI)
            .build()
        runCatching {
            connectivityManager.registerNetworkCallback(request, networkCallback)
        }
    }

    fun getActiveWifiNetwork(): Network? {
        val cached = wifiNetworkRef.get()
        if (cached != null) return cached
        return refreshCurrentWifiNetwork()
    }

    @Suppress("DEPRECATION")
    private fun refreshCurrentWifiNetwork(): Network? {
        val found = connectivityManager.allNetworks.firstOrNull { net ->
            val caps = connectivityManager.getNetworkCapabilities(net)
            caps != null && caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)
        }
        wifiNetworkRef.set(found)
        return found
    }

    fun createBoundSocketFactory(): SocketFactory {
        val wifiNet = getActiveWifiNetwork()
        return if (wifiNet != null) {
            wifiNet.socketFactory
        } else {
            FailFastWifiSocketFactory()
        }
    }

    fun buildBoundOkHttpClient(
        username: String = "admin",
        password: String = "",
        readTimeoutSec: Long = 10L
    ): OkHttpClient {
        val builder = OkHttpClient.Builder()
            .connectTimeout(4, TimeUnit.SECONDS)
            .writeTimeout(5, TimeUnit.SECONDS)
            .readTimeout(readTimeoutSec, TimeUnit.SECONDS)
            .retryOnConnectionFailure(false)
            .socketFactory(createBoundSocketFactory())

        if (password.isNotEmpty()) {
            builder.authenticator(DigestAuthAuthenticator(username, password))
        }
        return builder.build()
    }

    fun shutdown() {
        if (initialized.compareAndSet(true, false)) {
            runCatching { connectivityManager.unregisterNetworkCallback(networkCallback) }
            wifiNetworkRef.set(null)
        }
    }

    private class FailFastWifiSocketFactory : SocketFactory() {
        override fun createSocket(): Socket = throw IOException("Wi-Fi network unavailable; refusing cellular fallback")
        override fun createSocket(host: String?, port: Int): Socket = createSocket()
        override fun createSocket(host: String?, port: Int, localHost: InetAddress?, localPort: Int): Socket = createSocket()
        override fun createSocket(host: InetAddress?, port: Int): Socket = createSocket()
        override fun createSocket(address: InetAddress?, port: Int, localAddress: InetAddress?, localPort: Int): Socket = createSocket()
    }
}
