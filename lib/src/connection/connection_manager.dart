/// 连接管理模块
///
/// 基于 web_socket_channel 管理 WebSocket 物理连接，
/// 包含状态机、心跳保活、指数退避重连。
library;

import 'dart:async';

import 'package:logging/logging.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

import '../models/connection_state.dart';
import '../protocol/codec.dart';
import '../protocol/message.dart';

/// 连接状态变化回调
typedef OnStateChange = void Function(ConnectionState state);

/// 消息到达回调（原始协议帧）
typedef OnFrameReceived = void Function(ProtocolFrame frame);

/// 物理连接就绪回调
typedef OnSocketReady = Future<void> Function();

/// 连接管理器
///
/// 负责 WebSocket 物理连接的生命周期管理。
class ConnectionManager {
  final String _url;
  final ProtocolCodec _codec;
  final OnStateChange _onStateChange;
  final OnFrameReceived _onFrameReceived;
  final OnSocketReady? _onSocketReady;
  final Duration _connectTimeout;
  final Duration _heartbeatInterval;
  final int _maxPingMissCount;

  final Logger _log = Logger('ConnectionManager');

  WebSocketChannel? _channel;
  ConnectionState _state = ConnectionState.disconnected;

  Timer? _heartbeatTimer;
  Timer? _connectTimer;
  Timer? _reconnectTimer;

  int _pingMissCount = 0;
  int _reconnectAttempt = 0;

  /// 重连策略：指数退避
  static const _reconnectBaseDelay = Duration(seconds: 1);
  static const _reconnectMaxDelay = Duration(seconds: 60);

  /// 当前连接状态
  ConnectionState get state => _state;

  /// 是否已连接
  bool get isConnected => _state == ConnectionState.authenticated;

  ConnectionManager({
    required String url,
    ProtocolCodec? codec,
    required OnStateChange onStateChange,
    required OnFrameReceived onFrameReceived,
    OnSocketReady? onSocketReady,
    Duration connectTimeout = const Duration(seconds: 15),
    Duration heartbeatInterval = const Duration(seconds: 30),
    int maxPingMissCount = 2,
  })  : _url = url,
        _codec = codec ?? const ProtocolCodec(),
        _onStateChange = onStateChange,
        _onFrameReceived = onFrameReceived,
        _onSocketReady = onSocketReady,
        _connectTimeout = connectTimeout,
        _heartbeatInterval = heartbeatInterval,
        _maxPingMissCount = maxPingMissCount;

  // ========== 状态管理 ==========

  void _setState(ConnectionState newState) {
    if (_state != newState) {
      _state = newState;
      _log.info('State changed → ${newState.name}');
      _onStateChange(newState);
    }
  }

  // ========== 连接与断开 ==========

  /// 建立连接
  Future<void> connect() async {
    if (_state == ConnectionState.connecting ||
        _state == ConnectionState.authenticated) {
      return;
    }

    // 记录是否为首次连接（重连时保留指数退避计数器）
    final isFirstConnect = _state == ConnectionState.disconnected;
    _setState(ConnectionState.connecting);
    if (isFirstConnect) {
      _reconnectAttempt = 0;
    }

    try {
      _channel = WebSocketChannel.connect(Uri.parse(_url));

      // 连接超时检测
      _connectTimer = Timer(_connectTimeout, () {
        if (_state == ConnectionState.connecting) {
          _log.warning('Connect timeout');
          _closeChannel();
          _startReconnect();
        }
      });

      // 等待连接就绪
      await _channel!.ready;

      _connectTimer?.cancel();
      _connectTimer = null;

      _log.info('WebSocket connected to $_url');

      // 通知上层 Socket 就绪（需重新发送 auth）
      await _onSocketReady?.call();

      // 启动消息监听
      _channel!.stream.listen(
        _onData,
        onError: _onError,
        onDone: _onDone,
        cancelOnError: false,
      );

      // 连接成功，等待认证由上层 Client 触发
      // _setState 在认证成功后才调用
    } catch (e, stack) {
      _log.severe('Connect failed', e, stack);
      _closeChannel();
      _startReconnect();
    }
  }

  /// 标记认证成功
  void onAuthenticated() {
    _setState(ConnectionState.authenticated);
    _reconnectAttempt = 0;
    _pingMissCount = 0;
    _startHeartbeat();
  }

  /// 断开连接
  Future<void> disconnect() async {
    _log.info('Disconnecting...');
    _cancelTimers();
    _closeChannel();
    _setState(ConnectionState.disconnected);
  }

  // ========== 消息收发 ==========

  /// 发送原始帧（直接写入 WebSocket）
  void sendFrame(ProtocolFrame frame) {
    final data = _codec.encode(frame);
    _channel?.sink.add(data);
  }

  void _onData(dynamic data) {
    try {
      final frame = _codec.decode(data as String);
      _log.fine('← Received: ${frame.type.name}');

      // 心跳响应
      if (frame.type == MessageType.pong) {
        _pingMissCount = 0;
        return;
      }

      _onFrameReceived(frame);
    } catch (e) {
      _log.warning('Failed to decode message: $e');
    }
  }

  void _onError(dynamic error) {
    _log.warning('WebSocket error: $error');
    // Stream 错误不直接触发重连，由 onDone 统一处理
  }

  void _onDone() {
    _log.warning('WebSocket connection closed');
    _closeChannel();
    if (_state != ConnectionState.disconnected) {
      _startReconnect();
    }
  }

  // ========== 心跳 ==========

  void _startHeartbeat() {
    _heartbeatTimer?.cancel();
    _pingMissCount = 0;
    _heartbeatTimer = Timer.periodic(_heartbeatInterval, (_) {
      if (_state == ConnectionState.authenticated) {
        sendFrame(ProtocolCodec.ping);
        _pingMissCount++;

        if (_pingMissCount > _maxPingMissCount) {
          _log.warning('Heartbeat timeout ($_pingMissCount missed)');
          _closeChannel();
          _startReconnect();
        }
      }
    });
  }

  // ========== 重连 ==========

  void _startReconnect() {
    if (_state == ConnectionState.disconnected) return;

    _setState(ConnectionState.reconnecting);

    // 指数退避：1s → 2s → 4s → 8s → ... → 60s
    final delay = _reconnectBaseDelay * (1 << _reconnectAttempt);
    final clamped = delay > _reconnectMaxDelay ? _reconnectMaxDelay : delay;

    _reconnectAttempt++;
    _log.info('Reconnecting in ${clamped.inSeconds}s (attempt $_reconnectAttempt)');

    _reconnectTimer?.cancel();
    _reconnectTimer = Timer(clamped, () {
      connect();
    });
  }

  // ========== 资源释放 ==========

  void _closeChannel() {
    _channel?.sink.close();
    _channel = null;
  }

  void _cancelTimers() {
    _connectTimer?.cancel();
    _connectTimer = null;
    _heartbeatTimer?.cancel();
    _heartbeatTimer = null;
    _reconnectTimer?.cancel();
    _reconnectTimer = null;
  }

  /// 应用进入后台时调用：暂停心跳，可选断开连接
  void onAppBackground({bool disconnect = false}) {
    _heartbeatTimer?.cancel();
    if (disconnect) {
      this.disconnect();
    }
  }

  /// 应用回到前台时调用：恢复心跳，必要时重连
  void onAppForeground() {
    if (_state == ConnectionState.disconnected) {
      connect();
    } else if (_state == ConnectionState.authenticated) {
      _pingMissCount = 0;
      _startHeartbeat();
    }
  }

  /// 释放所有资源
  void dispose() {
    _cancelTimers();
    _closeChannel();
  }
}
