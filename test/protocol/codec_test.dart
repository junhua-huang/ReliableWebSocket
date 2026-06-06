import 'dart:convert';

import 'package:reliable_websocket/src/protocol/codec.dart';
import 'package:reliable_websocket/src/protocol/message.dart';
import 'package:test/test.dart';

void main() {
  const codec = ProtocolCodec();

  group('ProtocolCodec.encode', () {
    test('auth 帧', () {
      final frame = ProtocolCodec.auth('my-token');
      final json = codec.encode(frame);
      final decoded = jsonDecode(json) as Map<String, dynamic>;

      expect(decoded['type'], 'auth');
      expect(decoded['token'], 'my-token');
      expect(decoded.length, 2);
    });

    test('send 帧', () {
      final frame = ProtocolCodec.send('uuid-123', {'msg': 'hello'});
      final json = codec.encode(frame);
      final decoded = jsonDecode(json) as Map<String, dynamic>;

      expect(decoded['type'], 'send');
      expect(decoded['clientMsgId'], 'uuid-123');
      expect(decoded['payload'], {'msg': 'hello'});
      expect(decoded.length, 3);
    });

    test('sync 帧', () {
      final frame = ProtocolCodec.sync(42);
      final json = codec.encode(frame);
      final decoded = jsonDecode(json) as Map<String, dynamic>;

      expect(decoded['type'], 'sync');
      expect(decoded['lastReceivedSeq'], 42);
      expect(decoded.length, 2);
    });

    test('ping 帧', () {
      final frame = ProtocolCodec.ping;
      final json = codec.encode(frame);
      final decoded = jsonDecode(json) as Map<String, dynamic>;

      expect(decoded['type'], 'ping');
      expect(decoded.length, 1);
    });

    test('ack 帧', () {
      final frame = ProtocolFrame(
        type: MessageType.ack,
        clientMsgId: 'uuid-456',
        serverSeq: 99,
      );
      final json = codec.encode(frame);
      final decoded = jsonDecode(json) as Map<String, dynamic>;

      expect(decoded['type'], 'ack');
      expect(decoded['clientMsgId'], 'uuid-456');
      expect(decoded['serverSeq'], 99);
    });

    test('message 帧', () {
      final frame = ProtocolFrame(
        type: MessageType.message,
        seq: 1,
        payload: {'data': 'x'},
      );
      final json = codec.encode(frame);
      final decoded = jsonDecode(json) as Map<String, dynamic>;

      expect(decoded['type'], 'message');
      expect(decoded['seq'], 1);
      expect(decoded['payload'], {'data': 'x'});
    });

    test('null 值不会出现在 JSON 中', () {
      final frame = ProtocolFrame(type: MessageType.send);
      final json = codec.encode(frame);
      final decoded = jsonDecode(json) as Map<String, dynamic>;

      expect(decoded.containsKey('token'), false);
      expect(decoded.containsKey('seq'), false);
    });
  });

  group('ProtocolCodec.decode', () {
    test('正常 JSON', () {
      final json = '{"type":"send","clientMsgId":"abc","payload":{"k":"v"}}';
      final frame = codec.decode(json);

      expect(frame.type, MessageType.send);
      expect(frame.clientMsgId, 'abc');
      expect(frame.payload, {'k': 'v'});
    });

    test('sync_result 嵌套消息', () {
      final json = jsonEncode({
        'type': 'sync_result',
        'messages': [
          {'type': 'message', 'seq': 1, 'payload': {'a': 1}},
          {'type': 'message', 'seq': 2, 'payload': {'b': 2}},
        ],
      });
      final frame = codec.decode(json);

      expect(frame.type, MessageType.syncResult);
      expect(frame.messages, isNotNull);
      expect(frame.messages!.length, 2);
      expect(frame.messages![0].seq, 1);
      expect(frame.messages![1].seq, 2);
    });

    test('无效 JSON 抛异常', () {
      expect(() => codec.decode('not-json'), throwsFormatException);
    });

    test('未知 type 抛异常', () {
      expect(
        () => codec.decode('{"type":"bogus"}'),
        throwsFormatException,
      );
    });

    test('auth_result 帧', () {
      final json = '{"type":"auth_result","success":true}';
      final frame = codec.decode(json);

      expect(frame.type, MessageType.authResult);
      expect(frame.success, true);
    });

    test('auth_result 失败帧', () {
      final json = '{"type":"auth_result","success":false,"error":"bad token"}';
      final frame = codec.decode(json);

      expect(frame.type, MessageType.authResult);
      expect(frame.success, false);
      expect(frame.error, 'bad token');
    });
  });

  group('ProtocolCodec encode+decode 往返', () {
    test('所有类型帧', () {
      final frames = [
        ProtocolCodec.auth('t'),
        ProtocolCodec.send('id', {'x': 1}),
        ProtocolCodec.sync(0),
        ProtocolCodec.ping,
        ProtocolFrame(type: MessageType.pong),
        ProtocolFrame(type: MessageType.authResult, success: true),
        ProtocolFrame(type: MessageType.ack, clientMsgId: 'a', serverSeq: 1),
        ProtocolFrame(type: MessageType.message, seq: 5, payload: {'y': 2}),
      ];

      for (final original in frames) {
        final encoded = codec.encode(original);
        final decoded = codec.decode(encoded);
        expect(decoded.type, original.type);
      }
    });
  });
}
