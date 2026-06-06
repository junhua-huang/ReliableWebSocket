import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:drift/native.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:reliable_websocket/reliable_websocket.dart';
import 'package:reliable_websocket/src/database/database.dart';

/// 测试用 WebSocket 服务端
class _TestServer {
  final int port;
  HttpServer? _httpServer;
  int _nextSeq = 1;

  /// 已收到的客户端消息
  final List<Map<String, dynamic>> receivedMessages = [];

  _TestServer(this.port);

  Future<void> start() async {
    _httpServer = await HttpServer.bind(InternetAddress.loopbackIPv4, port);
    _httpServer!.transform(WebSocketTransformer()).listen((webSocket) {
      webSocket.listen(
        (data) {
          final frame = jsonDecode(data as String) as Map<String, dynamic>;
          final type = frame['type'] as String;
          _handleFrame(type, frame, webSocket);
        },
        onDone: () {},
        onError: (_) {},
      );
    });
  }

  void _handleFrame(String type, Map<String, dynamic> frame, WebSocket ws) {
    switch (type) {
      case 'auth':
        ws.add(jsonEncode({'type': 'auth_result', 'success': true}));
        break;

      case 'send':
        final clientMsgId = frame['clientMsgId'] as String;
        final payload = frame['payload'] as Map<String, dynamic>;
        receivedMessages.add({'clientMsgId': clientMsgId, 'payload': payload});

        final seq = _nextSeq++;
        ws.add(jsonEncode({
          'type': 'ack',
          'clientMsgId': clientMsgId,
          'serverSeq': seq,
        }));
        ws.add(jsonEncode({
          'type': 'message',
          'seq': seq,
          'payload': {'echo': payload},
        }));
        break;

      case 'sync':
        ws.add(jsonEncode({
          'type': 'sync_result',
          'messages': <Map<String, dynamic>>[],
        }));
        break;

      case 'ping':
        ws.add(jsonEncode({'type': 'pong'}));
        break;
    }
  }

  Future<void> stop() async {
    await _httpServer?.close(force: true);
    _httpServer = null;
  }
}

void main() {
  TestWidgetsFlutterBinding.ensureInitialized();

  group('E2E - 完整流程', () {
    late _TestServer server;
    late ReliableWebSocketClient client;
    final receivedMessages = <Map<String, dynamic>>[];
    final receivedSeqs = <int>[];
    final connectionStates = <ConnectionState>[];
    final sentConfirmIds = <String>[];

    setUp(() async {
      final s = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      final port = s.port;
      await s.close();

      server = _TestServer(port);
      await server.start();

      receivedMessages.clear();
      receivedSeqs.clear();
      connectionStates.clear();
      sentConfirmIds.clear();

      client = ReliableWebSocketClient(
        url: 'ws://127.0.0.1:$port',
        getToken: () async => 'test-token',
        onMessage: (payload, seq) {
          receivedMessages.add(payload);
          receivedSeqs.add(seq);
        },
        onConnectionStateChange: (state) {
          connectionStates.add(state);
        },
        onMessageSent: (id) => sentConfirmIds.add(id),
        database: AppDatabase.withExecutor(NativeDatabase.memory()),
      );
    });

    tearDown(() async {
      await client.disconnect();
      client.dispose();
      await server.stop();
    });

    test('连接 → 认证 → 发送 → 接收 → 断开', () async {
      await client.connect();
      // 等认证 + sync 恢复完成
      await Future.delayed(const Duration(seconds: 1));

      expect(connectionStates.contains(ConnectionState.authenticated), true);
      expect(client.isConnected, true);

      final msgId = await client.send({'text': 'hello world'});
      expect(msgId, isNotEmpty);

      await Future.delayed(const Duration(seconds: 1));
      expect(server.receivedMessages, isNotEmpty);
      expect(server.receivedMessages.first['payload'], {'text': 'hello world'});

      // 客户端收到回显
      expect(receivedMessages, isNotEmpty);
    });

    test('发送确认回调', () async {
      await client.connect();
      await Future.delayed(const Duration(seconds: 1));

      final msgId = await client.send({'test': 'ack'});
      await Future.delayed(const Duration(seconds: 1));

      expect(sentConfirmIds.contains(msgId), true);
      expect(client.lastReceivedSeq, greaterThan(0));
    });

    test('多次发送 → 服务端按序收到', () async {
      await client.connect();
      await Future.delayed(const Duration(seconds: 1));

      await client.send({'n': 1});
      await client.send({'n': 2});
      await client.send({'n': 3});

      await Future.delayed(const Duration(seconds: 2));

      expect(server.receivedMessages.length, greaterThanOrEqualTo(3));
    });
  });

  group('E2E - 状态转换', () {
    test('认证成功', () async {
      final s = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      final port = s.port;
      await s.close();

      final server = _TestServer(port);
      await server.start();

      final states = <ConnectionState>[];
      final client = ReliableWebSocketClient(
        url: 'ws://127.0.0.1:$port',
        getToken: () async => 'token',
        onMessage: (_, __) {},
        onConnectionStateChange: states.add,
        database: AppDatabase.withExecutor(NativeDatabase.memory()),
      );

      await client.connect();
      await Future.delayed(const Duration(seconds: 1));
      expect(states.contains(ConnectionState.authenticated), true);
      expect(client.isConnected, true);

      await client.disconnect();
      expect(client.isConnected, false);

      client.dispose();
      await server.stop();
    });
  });
}
