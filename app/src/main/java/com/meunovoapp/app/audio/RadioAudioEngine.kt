package com.meunovoapp.app.audio

import android.Manifest
import android.content.Context
import android.content.pm.PackageManager
import android.media.*
import android.net.wifi.WifiManager
import android.util.Log
import androidx.core.app.ActivityCompat
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import okhttp3.*
import okio.ByteString
import okio.ByteString.Companion.toByteString
import java.net.DatagramPacket
import java.net.InetAddress
import java.net.MulticastSocket
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit
import kotlin.math.sin
import kotlin.math.sqrt

enum class RadioMode {
    WIFI_LOCAL,
    INTERNET_GLOBAL
}

/**
 * Motor de Áudio Comunicador PTT Ultra-Simples e Universal.
 * Projetado para funcionar em 100% de qualquer smartphone Android (Samsung, Motorola, Xiaomi, Realme, etc.).
 * Usa AudioManager em MÍDIA/ALTO-FALANTE e gravações com áudio padrão MIC sem filtros obstrutivos.
 */
class RadioAudioEngine(private val context: Context) {

    private var scope = CoroutineScope(Dispatchers.IO + SupervisorJob())

    // ID Único de 8 Bytes para evitar retorno/eco da própria voz
    private val senderIdBytes: ByteArray = UUID.randomUUID().toString().replace("-", "").take(8).toByteArray(Charsets.UTF_8)

    // State Flows
    private val _isEngineActive = MutableStateFlow(true)
    val isEngineActive: StateFlow<Boolean> = _isEngineActive.asStateFlow()

    private val _isTransmitting = MutableStateFlow(false)
    val isTransmitting: StateFlow<Boolean> = _isTransmitting.asStateFlow()

    private val _isReceiving = MutableStateFlow(false)
    val isReceiving: StateFlow<Boolean> = _isReceiving.asStateFlow()

    private val _audioLevel = MutableStateFlow(0f)
    val audioLevel: StateFlow<Float> = _audioLevel.asStateFlow()

    private val _currentMode = MutableStateFlow(RadioMode.WIFI_LOCAL)
    val currentMode: StateFlow<RadioMode> = _currentMode.asStateFlow()

    private val _activeChannel = MutableStateFlow("CH-01 MILITAR")
    val activeChannel: StateFlow<String> = _activeChannel.asStateFlow()

    private val _connectionStatus = MutableStateFlow("Sintonizado | Canal Livre")
    val connectionStatus: StateFlow<String> = _connectionStatus.asStateFlow()

    // Wi-Fi Multicast Socket (UDP Subnet Local)
    private var multicastSocket: MulticastSocket? = null
    private var multicastLock: WifiManager.MulticastLock? = null
    private val MULTICAST_IP = "239.255.255.250"
    private val MULTICAST_PORT = 9999

    // Global WebSocket (Render Cloud 24/7)
    var globalServerHost = "radio-ptt-relay-server.onrender.com"
    private var okHttpClient = OkHttpClient.Builder()
        .readTimeout(0, TimeUnit.MILLISECONDS)
        .connectTimeout(10, TimeUnit.SECONDS)
        .pingInterval(15, TimeUnit.SECONDS)
        .build()
    private var webSocket: WebSocket? = null

    private val channelRoutes = mapOf(
        "CH-01 MILITAR" to "/ch1",
        "CH-02 TÁTICO" to "/ch2",
        "CH-03 OPERAÇÕES" to "/ch3",
        "CH-04 COMANDO" to "/ch4",
        "CH-05 VIP 🔒" to "/ch5"
    )

    // Parâmetros de Áudio Posição Universal (16kHz Mono 16-bit PCM)
    private val SAMPLE_RATE = 16000
    private val CHANNEL_IN = AudioFormat.CHANNEL_IN_MONO
    private val CHANNEL_OUT = AudioFormat.CHANNEL_OUT_MONO
    private val ENCODING = AudioFormat.ENCODING_PCM_16BIT
    private val VOLUME_BOOST_GAIN = 2.5f

    private var audioRecord: AudioRecord? = null
    private var audioTrack: AudioTrack? = null

    private var recordJob: Job? = null
    private var receiveJob: Job? = null
    private var playbackJob: Job? = null

    private val audioBufferQueue = ConcurrentLinkedQueue<ByteArray>()

    init {
        ensureSpeakerphoneMode()
        startEngine()
    }

    private fun ensureSpeakerphoneMode() {
        try {
            val audioManager = context.applicationContext.getSystemService(Context.AUDIO_SERVICE) as AudioManager
            audioManager.mode = AudioManager.MODE_NORMAL
            @Suppress("DEPRECATION")
            audioManager.isSpeakerphoneOn = true
        } catch (e: Exception) {
            Log.e("RadioAudioEngine", "Erro ao configurar alto-falante: ${e.message}")
        }
    }

    fun startEngine() {
        if (_isEngineActive.value && audioTrack != null) return
        _isEngineActive.value = true
        _connectionStatus.value = "Sintonizado | Canal Livre"

        if (scope.coroutineContext[Job]?.isActive != true) {
            scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
        }

        ensureSpeakerphoneMode()
        initWifiMulticast()
        initAudioTrack()

        if (_currentMode.value == RadioMode.WIFI_LOCAL) {
            startReceivingLoop()
        } else {
            connectGlobalWebSocket()
        }
    }

    fun stopEngine() {
        _isEngineActive.value = false
        _isTransmitting.value = false
        _isReceiving.value = false
        _audioLevel.value = 0f
        _connectionStatus.value = "Comunicador Desligado (Standby)"

        stopTransmitting()
        disconnectGlobalWebSocket()

        receiveJob?.cancel()
        receiveJob = null
        playbackJob?.cancel()
        playbackJob = null

        audioBufferQueue.clear()

        try {
            audioTrack?.stop()
            audioTrack?.release()
            audioTrack = null

            multicastSocket?.leaveGroup(InetAddress.getByName(MULTICAST_IP))
            multicastSocket?.close()
            multicastSocket = null

            multicastLock?.release()
            multicastLock = null
        } catch (e: Exception) {
            Log.e("RadioAudioEngine", "Erro ao parar comunicador: ${e.message}")
        }
    }

    fun toggleEngine() {
        if (_isEngineActive.value) {
            stopEngine()
        } else {
            startEngine()
        }
    }

    fun setMode(mode: RadioMode) {
        if (!_isEngineActive.value) startEngine()
        if (_currentMode.value == mode) return
        _currentMode.value = mode
        stopTransmitting()

        if (mode == RadioMode.WIFI_LOCAL) {
            disconnectGlobalWebSocket()
            _connectionStatus.value = "Rede Wi-Fi Local (UDP Subnet)"
            startReceivingLoop()
        } else {
            _connectionStatus.value = "Conectando ao Servidor Global..."
            connectGlobalWebSocket()
        }
    }

    fun setChannel(channel: String) {
        if (!_isEngineActive.value) startEngine()
        _activeChannel.value = channel
        if (_currentMode.value == RadioMode.INTERNET_GLOBAL) {
            connectGlobalWebSocket()
        } else {
            _connectionStatus.value = "Canal $channel Ativo"
        }
    }

    private fun connectGlobalWebSocket() {
        disconnectGlobalWebSocket()
        if (!_isEngineActive.value) return

        val route = channelRoutes[_activeChannel.value] ?: "/ch1"
        val wsScheme = if (globalServerHost.startsWith("192.168.") || globalServerHost.startsWith("127.") || globalServerHost.startsWith("10.")) "ws://" else "wss://"
        val wsUrl = if (globalServerHost.contains("://")) {
            "${globalServerHost.replace("http://", "ws://").replace("https://", "wss://")}$route"
        } else {
            "$wsScheme$globalServerHost$route"
        }

        try {
            val request = Request.Builder().url(wsUrl).build()
            webSocket = okHttpClient.newWebSocket(request, object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    _connectionStatus.value = "Conectado Online 🌐 (${_activeChannel.value})"
                    Log.d("RadioAudioEngine", "WebSocket conectado em $wsUrl")
                }

                override fun onMessage(webSocket: WebSocket, bytes: ByteString) {
                    val data = bytes.toByteArray()
                    if (data.size > 8 && !_isTransmitting.value) {
                        // Filtro Anti-Eco: ignora pacotes do próprio transmissor
                        var isSelf = true
                        for (i in 0 until 8) {
                            if (data[i] != senderIdBytes[i]) {
                                isSelf = false
                                break
                            }
                        }

                        if (!isSelf) {
                            val audioLen = data.size - 8
                            val audioData = ByteArray(audioLen)
                            System.arraycopy(data, 8, audioData, 0, audioLen)

                            _isReceiving.value = true
                            calculateAudioLevelFromPcm(audioData, audioLen)

                            audioBufferQueue.offer(audioData)
                            while (audioBufferQueue.size > 8) {
                                audioBufferQueue.poll()
                            }
                        }
                    }
                }

                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    Log.e("RadioAudioEngine", "WebSocket erro: ${t.message}")
                    _connectionStatus.value = "Reconectando ao Servidor..."
                    scope.launch {
                        delay(3500)
                        if (_currentMode.value == RadioMode.INTERNET_GLOBAL && _isEngineActive.value) {
                            connectGlobalWebSocket()
                        }
                    }
                }

                override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                    _connectionStatus.value = "Servidor Desconectado"
                }
            })
        } catch (e: Exception) {
            Log.e("RadioAudioEngine", "Erro no WebSocket: ${e.message}")
            _connectionStatus.value = "Erro ao conectar"
        }
    }

    private fun disconnectGlobalWebSocket() {
        try {
            webSocket?.close(1000, "Desconectando")
            webSocket = null
        } catch (e: Exception) {
            e.printStackTrace()
        }
    }

    private fun initWifiMulticast() {
        try {
            val wifiManager = context.applicationContext.getSystemService(Context.WIFI_SERVICE) as WifiManager
            multicastLock = wifiManager.createMulticastLock("TacticalRadioMulticastLock").apply {
                setReferenceCounted(true)
                acquire()
            }
            multicastSocket = MulticastSocket(MULTICAST_PORT).apply {
                reuseAddress = true
                joinGroup(InetAddress.getByName(MULTICAST_IP))
                timeToLive = 32
            }
        } catch (e: Exception) {
            Log.e("RadioAudioEngine", "Erro Multicast: ${e.message}")
        }
    }

    private fun initAudioTrack() {
        try {
            val minBufferSize = AudioTrack.getMinBufferSize(SAMPLE_RATE, CHANNEL_OUT, ENCODING)
            val bufferSize = if (minBufferSize > 0) (minBufferSize * 4).coerceAtLeast(8192) else 8192

            audioTrack = try {
                AudioTrack.Builder()
                    .setAudioAttributes(
                        AudioAttributes.Builder()
                            .setUsage(AudioAttributes.USAGE_MEDIA)
                            .setContentType(AudioAttributes.CONTENT_TYPE_SPEECH)
                            .build()
                    )
                    .setAudioFormat(
                        AudioFormat.Builder()
                            .setEncoding(ENCODING)
                            .setSampleRate(SAMPLE_RATE)
                            .setChannelMask(CHANNEL_OUT)
                            .build()
                    )
                    .setBufferSizeInBytes(bufferSize)
                    .setTransferMode(AudioTrack.MODE_STREAM)
                    .build()
            } catch (_: Exception) {
                @Suppress("DEPRECATION")
                AudioTrack(
                    AudioManager.STREAM_MUSIC,
                    SAMPLE_RATE,
                    CHANNEL_OUT,
                    ENCODING,
                    bufferSize,
                    AudioTrack.MODE_STREAM
                )
            }

            @Suppress("DEPRECATION")
            audioTrack?.setStereoVolume(1.0f, 1.0f)
            audioTrack?.play()
            startPlaybackThread()
        } catch (e: Exception) {
            Log.e("RadioAudioEngine", "Erro ao criar AudioTrack: ${e.message}")
        }
    }

    fun playPttStartBeep() {
        scope.launch {
            try {
                val beep = generateStartBeepPcm()
                audioTrack?.write(beep, 0, beep.size)
            } catch (e: Exception) {
                Log.e("RadioAudioEngine", "Erro Start Beep: ${e.message}")
            }
        }
    }

    fun playPttEndBeep() {
        scope.launch {
            try {
                val beep = generateEndBeepPcm()
                audioTrack?.write(beep, 0, beep.size)
            } catch (e: Exception) {
                Log.e("RadioAudioEngine", "Erro End Beep: ${e.message}")
            }
        }
    }

    private fun generateStartBeepPcm(): ByteArray {
        val samples1 = (20 * SAMPLE_RATE / 1000)
        val samples2 = (25 * SAMPLE_RATE / 1000)
        val pcm = ByteArray((samples1 + samples2) * 2)
        var idx = 0
        val amp = 8000

        for (i in 0 until samples1) {
            val s = (sin(2.0 * Math.PI * i / (SAMPLE_RATE / 1400.0)) * amp).toInt().coerceIn(-32768, 32767).toShort()
            pcm[idx++] = (s.toInt() and 0xFF).toByte()
            pcm[idx++] = (s.toInt() shr 8 and 0xFF).toByte()
        }
        for (i in 0 until samples2) {
            val s = (sin(2.0 * Math.PI * i / (SAMPLE_RATE / 1950.0)) * amp).toInt().coerceIn(-32768, 32767).toShort()
            pcm[idx++] = (s.toInt() and 0xFF).toByte()
            pcm[idx++] = (s.toInt() shr 8 and 0xFF).toByte()
        }
        return pcm
    }

    private fun generateEndBeepPcm(): ByteArray {
        val samples1 = (18 * SAMPLE_RATE / 1000)
        val samples2 = (22 * SAMPLE_RATE / 1000)
        val pcm = ByteArray((samples1 + samples2) * 2)
        var idx = 0
        val amp = 7000

        for (i in 0 until samples1) {
            val s = (sin(2.0 * Math.PI * i / (SAMPLE_RATE / 1950.0)) * amp).toInt().coerceIn(-32768, 32767).toShort()
            pcm[idx++] = (s.toInt() and 0xFF).toByte()
            pcm[idx++] = (s.toInt() shr 8 and 0xFF).toByte()
        }
        for (i in 0 until samples2) {
            val s = (sin(2.0 * Math.PI * i / (SAMPLE_RATE / 1200.0)) * amp).toInt().coerceIn(-32768, 32767).toShort()
            pcm[idx++] = (s.toInt() and 0xFF).toByte()
            pcm[idx++] = (s.toInt() shr 8 and 0xFF).toByte()
        }
        return pcm
    }

    fun startTransmitting() {
        if (!_isEngineActive.value) startEngine()
        if (_isTransmitting.value) return

        if (ActivityCompat.checkSelfPermission(
                context,
                Manifest.permission.RECORD_AUDIO
            ) != PackageManager.PERMISSION_GRANTED
        ) {
            _connectionStatus.value = "Sem permissão de microfone"
            return
        }

        ensureSpeakerphoneMode()
        playPttStartBeep()

        _isTransmitting.value = true
        _connectionStatus.value = if (_currentMode.value == RadioMode.WIFI_LOCAL) "TRANSMITINDO (WI-FI)..." else "TRANSMITINDO (GLOBAL)..."

        recordJob = scope.launch {
            try {
                val minBufferSize = AudioRecord.getMinBufferSize(SAMPLE_RATE, CHANNEL_IN, ENCODING)
                val bufferSize = if (minBufferSize > 0) (minBufferSize * 4).coerceAtLeast(4096) else 8192

                // Fonte MIC Universal: Funciona em 100% de todos os aparelhos Android
                audioRecord = try {
                    AudioRecord(
                        MediaRecorder.AudioSource.MIC,
                        SAMPLE_RATE,
                        CHANNEL_IN,
                        ENCODING,
                        bufferSize
                    )
                } catch (e: Exception) {
                    AudioRecord(
                        MediaRecorder.AudioSource.DEFAULT,
                        SAMPLE_RATE,
                        CHANNEL_IN,
                        ENCODING,
                        bufferSize
                    )
                }

                if (audioRecord?.state != AudioRecord.STATE_INITIALIZED) {
                    Log.e("RadioAudioEngine", "AudioRecord não inicializado!")
                    _connectionStatus.value = "Erro ao acessar Microfone"
                    _isTransmitting.value = false
                    return@launch
                }

                audioRecord?.startRecording()

                val buffer = ByteArray(bufferSize)
                val channelHeader = _activeChannel.value.toByteArray(Charsets.UTF_8)
                val localGroupAddress = InetAddress.getByName(MULTICAST_IP)

                while (_isTransmitting.value && isActive) {
                    val readBytes = audioRecord?.read(buffer, 0, buffer.size) ?: 0
                    if (readBytes > 0) {
                        val boostedBuffer = applyVolumeBoostAndCalculateLevel(buffer, readBytes)

                        if (_currentMode.value == RadioMode.WIFI_LOCAL) {
                            // Pacote UDP Wi-Fi Local: [8 bytes ID] [1 byte Len] [Channel] [PCM]
                            val packetSize = 8 + 1 + channelHeader.size + readBytes
                            val packetData = ByteArray(packetSize)
                            System.arraycopy(senderIdBytes, 0, packetData, 0, 8)
                            packetData[8] = channelHeader.size.toByte()
                            System.arraycopy(channelHeader, 0, packetData, 9, channelHeader.size)
                            System.arraycopy(boostedBuffer, 0, packetData, 9 + channelHeader.size, readBytes)

                            val packet = DatagramPacket(packetData, packetData.size, localGroupAddress, MULTICAST_PORT)
                            multicastSocket?.send(packet)
                        } else {
                            // Pacote WebSocket Global: [8 bytes ID] [PCM]
                            val packetSize = 8 + readBytes
                            val packetData = ByteArray(packetSize)
                            System.arraycopy(senderIdBytes, 0, packetData, 0, 8)
                            System.arraycopy(boostedBuffer, 0, packetData, 8, readBytes)

                            webSocket?.send(packetData.toByteString(0, packetData.size))
                        }
                    }
                }
            } catch (e: Exception) {
                Log.e("RadioAudioEngine", "Erro na gravação: ${e.message}")
            } finally {
                cleanUpRecording()
            }
        }
    }

    fun stopTransmitting() {
        if (!_isTransmitting.value) return
        _isTransmitting.value = false
        _audioLevel.value = 0f
        _connectionStatus.value = if (_currentMode.value == RadioMode.WIFI_LOCAL) "Sintonizado (Wi-Fi Local)" else "Sintonizado (Global Online)"
        cleanUpRecording()
        playPttEndBeep()
    }

    private fun cleanUpRecording() {
        try {
            recordJob?.cancel()
            recordJob = null
            audioRecord?.stop()
            audioRecord?.release()
            audioRecord = null
        } catch (e: Exception) {
            Log.e("RadioAudioEngine", "Erro ao fechar gravação: ${e.message}")
        }
    }

    private fun startReceivingLoop() {
        receiveJob?.cancel()
        receiveJob = scope.launch {
            val receiveBuffer = ByteArray(4096)
            while (isActive && _isEngineActive.value && _currentMode.value == RadioMode.WIFI_LOCAL) {
                try {
                    if (!_isTransmitting.value) {
                        val packet = DatagramPacket(receiveBuffer, receiveBuffer.size)
                        multicastSocket?.receive(packet)

                        if (packet.length > 9) {
                            var isSelf = true
                            for (i in 0 until 8) {
                                if (packet.data[i] != senderIdBytes[i]) {
                                    isSelf = false
                                    break
                                }
                            }

                            if (!isSelf) {
                                val headerLen = packet.data[8].toInt() and 0xFF
                                if (packet.length > 9 + headerLen) {
                                    val channelName = String(packet.data, 9, headerLen, Charsets.UTF_8)
                                    if (channelName == _activeChannel.value) {
                                        val audioLen = packet.length - (9 + headerLen)
                                        val audioData = ByteArray(audioLen)
                                        System.arraycopy(packet.data, 9 + headerLen, audioData, 0, audioLen)

                                        _isReceiving.value = true
                                        calculateAudioLevelFromPcm(audioData, audioLen)

                                        audioBufferQueue.offer(audioData)
                                        while (audioBufferQueue.size > 8) {
                                            audioBufferQueue.poll()
                                        }
                                    }
                                }
                            }
                        }
                    } else {
                        delay(40)
                    }
                } catch (e: Exception) {
                    if (isActive && _isEngineActive.value) delay(40)
                }
            }
        }
    }

    private fun startPlaybackThread() {
        playbackJob = scope.launch {
            while (isActive && _isEngineActive.value) {
                val audioData = audioBufferQueue.poll()
                if (audioData != null) {
                    ensureSpeakerphoneMode()
                    audioTrack?.write(audioData, 0, audioData.size)
                } else {
                    _isReceiving.value = false
                    delay(10)
                }
            }
        }
    }

    private fun applyVolumeBoostAndCalculateLevel(buffer: ByteArray, length: Int): ByteArray {
        val boosted = ByteArray(length)
        var sumSquare = 0.0

        for (i in 0 until length step 2) {
            if (i + 1 < length) {
                val sample = (buffer[i].toInt() and 0xFF) or (buffer[i + 1].toInt() shl 8)
                val shortSample = sample.toShort()

                var boostedSample = (shortSample * VOLUME_BOOST_GAIN).toInt()
                boostedSample = boostedSample.coerceIn(-32768, 32767)

                boosted[i] = (boostedSample and 0xFF).toByte()
                boosted[i + 1] = (boostedSample shr 8 and 0xFF).toByte()

                sumSquare += (boostedSample * boostedSample).toDouble()
            }
        }

        val sampleCount = length / 2
        if (sampleCount > 0) {
            val rms = sqrt(sumSquare / sampleCount)
            val level = (rms / 12000.0).toFloat().coerceIn(0f, 1f)
            _audioLevel.value = level
        }

        return boosted
    }

    private fun calculateAudioLevelFromPcm(buffer: ByteArray, length: Int) {
        var sumSquare = 0.0
        for (i in 0 until length step 2) {
            if (i + 1 < length) {
                val sample = (buffer[i].toInt() and 0xFF) or (buffer[i + 1].toInt() shl 8)
                val shortSample = sample.toShort()
                sumSquare += (shortSample * shortSample).toDouble()
            }
        }
        val sampleCount = length / 2
        if (sampleCount > 0) {
            val rms = sqrt(sumSquare / sampleCount)
            _audioLevel.value = (rms / 12000.0).toFloat().coerceIn(0f, 1f)
        }
    }

    fun release() {
        stopEngine()
        scope.cancel()
    }
}
