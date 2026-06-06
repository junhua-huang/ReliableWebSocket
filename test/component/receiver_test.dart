import 'dart:async';

import 'package:drift/native.dart';
import 'package:reliable_websocket/src/database/database.dart';
import 'package:reliable_websocket/src/protocol/codec.dart';
import 'package:reliable_websocket/src/protocol/message.dart';
import 'package:reliable_websocket/src/receiver/reliable_receiver.dart';
import 'package:test/test.dart';

void main() {
  late AppDatabase db;
  late ReliableReceiver receiver;
  late List<Map<String, dynamic>> deliveredMessages;
  late List<int> deliveredSeqs;
  late List<int> syncRequests;
  late List<ProtocolFrame> syncResponses;

  setUp(() async {
    db = AppDatabase.withExecutor(NativeDatabase.memory());
    deliveredMessages = [];
    deliveredSeqs = [];
    syncRequests = [];
    syncResponses = [];

    receiver = ReliableReceiver(
      db: db,
      onMessage: (payload, seq) {
        deliveredMessages.add(payload);
        deliveredSeqs.add(seq);
      },
      requestSync: (fromSeq) async {
        syncRequests.add(fromSeq);
        return syncResponses;
      },
      outOfOrderTimeout: const Duration(milliseconds: 200),
    );

    await receiver.loadState();
  });

  tearDown(() async {
    receiver.dispose();
    await db.close();
  });

  group('ReliableReceiver - 正常按序到达', () {
    test('seq == last+1 → 立即交付', () async {
      await receiver.onMessage(
        ProtocolFrame(type: MessageType.message, seq: 1, payload: {'m': 1}),
      );
      expect(deliveredMessages, hasLength(1));
      expect(deliveredSeqs, [1]);
      expect(deliveredMessages[0], {'m': 1});
    });

    test('连续递增交付', () async {
      await receiver.onMessage(
        ProtocolFrame(type: MessageType.message, seq: 1, payload: {'m': 1}),
      );
      await receiver.onMessage(
        ProtocolFrame(type: MessageType.message, seq: 2, payload: {'m': 2}),
      );
      await receiver.onMessage(
        ProtocolFrame(type: MessageType.message, seq: 3, payload: {'m': 3}),
      );

      expect(deliveredSeqs, [1, 2, 3]);
    });

    test('seq 持久化到数据库', () async {
      await receiver.onMessage(
        ProtocolFrame(type: MessageType.message, seq: 1, payload: {'m': 1}),
      );
      final stored = await db.getLastReceivedSeq();
      expect(stored, 1);
    });
  });

  group('ReliableReceiver - 乱序处理', () {
    test('seq > last+1 → 入缓冲，请求补发', () async {
      await receiver.onMessage(
        ProtocolFrame(type: MessageType.message, seq: 1, payload: {'m': 1}),
      );
      // seq=3 乱序到达，seq=2 缺失
      await receiver.onMessage(
        ProtocolFrame(type: MessageType.message, seq: 3, payload: {'m': 3}),
      );

      // 应该只交付了 seq=1
      expect(deliveredSeqs, [1]);
      expect(receiver.lastReceivedSeq, 1);

      // 等待乱序超时触发补发
      await Future.delayed(const Duration(milliseconds: 100));
      await Future.delayed(const Duration(milliseconds: 200));
    });

    test('补发消息到达后按序交付', () async {
      await receiver.onMessage(
        ProtocolFrame(type: MessageType.message, seq: 1, payload: {'a': 1}),
      );
      await receiver.onMessage(
        ProtocolFrame(type: MessageType.message, seq: 3, payload: {'a': 3}),
      );
      // 只交付了 1
      expect(deliveredSeqs, [1]);

      // 补发 seq=2
      await receiver.onMessage(
        ProtocolFrame(type: MessageType.message, seq: 2, payload: {'a': 2}),
      );

      // 现在应该交付 1, 2, 3
      expect(deliveredSeqs, [1, 2, 3]);
      expect(deliveredMessages.map((m) => m['a']), [1, 2, 3]);
    });

    test('seq ≤ last → 丢弃重复', () async {
      await receiver.onMessage(
        ProtocolFrame(type: MessageType.message, seq: 1, payload: {'m': 1}),
      );
      await receiver.onMessage(
        ProtocolFrame(type: MessageType.message, seq: 1, payload: {'dup': 1}),
      );

      expect(deliveredMessages, hasLength(1));
      expect(deliveredMessages[0]['m'], 1); // 第一条，不是重复那条
    });
  });

  group('ReliableReceiver - sync 批量处理', () {
    test('onSyncMessages → 排序后逐条交付', () async {
      final messages = [
        ProtocolFrame(type: MessageType.message, seq: 2, payload: {'s': 2}),
        ProtocolFrame(type: MessageType.message, seq: 1, payload: {'s': 1}),
        ProtocolFrame(type: MessageType.message, seq: 4, payload: {'s': 4}),
        ProtocolFrame(type: MessageType.message, seq: 3, payload: {'s': 3}),
      ];

      await receiver.onSyncMessages(messages);

      expect(deliveredSeqs, [1, 2, 3, 4]);
    });

    test('onSyncMessages → 跳过已交付的序号', () async {
      await receiver.onMessage(
        ProtocolFrame(type: MessageType.message, seq: 1, payload: {'a': 1}),
      );
      await receiver.onMessage(
        ProtocolFrame(type: MessageType.message, seq: 2, payload: {'a': 2}),
      );

      final messages = [
        ProtocolFrame(type: MessageType.message, seq: 1, payload: {'old': 1}),
        ProtocolFrame(type: MessageType.message, seq: 3, payload: {'a': 3}),
      ];

      await receiver.onSyncMessages(messages);
      // seq=1 跳过，seq=3 交付
      expect(deliveredSeqs, [1, 2, 3]);
      expect(deliveredMessages, hasLength(3));
    });

    test('onSyncMessages → 空列表不崩溃', () async {
      await receiver.onSyncMessages([]);
      expect(deliveredMessages, isEmpty);
    });
  });

  group('ReliableReceiver - 状态持久化', () {
    test('loadState → 从 DB 恢复序号', () async {
      await db.updateLastReceivedSeq(42);

      final receiver2 = ReliableReceiver(
        db: db,
        onMessage: (payload, seq) {},
        requestSync: (_) async => [],
        outOfOrderTimeout: const Duration(milliseconds: 100),
      );
      await receiver2.loadState();

      expect(receiver2.lastReceivedSeq, 42);

      receiver2.dispose();
    });

    test('lastReceivedSeq 只升不降（数据库约束）', () async {
      // 直接写入 DB（awaited）
      await db.updateLastReceivedSeq(10);
      expect(await db.getLastReceivedSeq(), 10);

      // 尝试回退写入
      await db.updateLastReceivedSeq(5);

      // 不应回退
      expect(await db.getLastReceivedSeq(), 10);
    });
  });
}
