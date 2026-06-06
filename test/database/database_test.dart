import 'package:drift/native.dart';
import 'package:reliable_websocket/src/database/database.dart';
import 'package:reliable_websocket/src/outbox/outbox_manager.dart';
import 'package:test/test.dart';

void main() {
  late AppDatabase db;

  setUp(() async {
    // 使用内存数据库，不落盘
    db = AppDatabase.withExecutor(NativeDatabase.memory());
  });

  tearDown(() async {
    await db.close();
  });

  group('AppDatabase - Outbox', () {
    test('insertPending → 写入成功', () async {
      await db.insertPending(
        clientMsgId: 'msg-1',
        payload: '{"text":"hello"}',
        timestamp: 1000,
      );

      final rows = await db.getPendingMessages();
      expect(rows, hasLength(1));
    });

    test('insertPending same id twice → IGNORE 不报错', () async {
      await db.insertPending(
        clientMsgId: 'msg-1',
        payload: '{"text":"hello"}',
        timestamp: 1000,
      );

      // 第二次插入相同 ID，应被忽略
      await db.insertPending(
        clientMsgId: 'msg-1',
        payload: '{"text":"duplicate"}',
        timestamp: 2000,
      );

      final rows = await db.getPendingMessages();
      expect(rows, hasLength(1));
      // payload 保持第一次的值（IGNORE 不更新已有行）
      expect(rows.first.read<String>('payload'), '{"text":"hello"}');
    });

    test('getPendingMessages → 按时间升序', () async {
      await db.insertPending(
        clientMsgId: 'msg-3',
        payload: 'third',
        timestamp: 3000,
      );
      await db.insertPending(
        clientMsgId: 'msg-1',
        payload: 'first',
        timestamp: 1000,
      );
      await db.insertPending(
        clientMsgId: 'msg-2',
        payload: 'second',
        timestamp: 2000,
      );

      final rows = await db.getPendingMessages();
      expect(rows, hasLength(3));
      expect(rows[0].read<String>('client_msg_id'), 'msg-1');
      expect(rows[1].read<String>('client_msg_id'), 'msg-2');
      expect(rows[2].read<String>('client_msg_id'), 'msg-3');
    });

    test('getPendingCount → 正确计数', () async {
      expect(await db.getPendingCount(), 0);

      await db.insertPending(
        clientMsgId: 'a', payload: 'x', timestamp: 1);
      await db.insertPending(
        clientMsgId: 'b', payload: 'y', timestamp: 2);

      expect(await db.getPendingCount(), 2);
    });

    test('ackMessage + deleteAckedMessage → 从 pending 移除', () async {
      await db.insertPending(
        clientMsgId: 'msg-1', payload: 'x', timestamp: 1);

      await db.ackMessage('msg-1');
      await db.deleteAckedMessage('msg-1');

      expect(await db.getPendingCount(), 0);
    });

    test('incrementRetry → 计数器自增', () async {
      await db.insertPending(
        clientMsgId: 'msg-1', payload: 'x', timestamp: 1);

      await db.incrementRetry('msg-1');
      await db.incrementRetry('msg-1');

      final count = await db.getRetryCount('msg-1');
      expect(count, 2);
    });

    test('markFailed → 状态变为 failed', () async {
      await db.insertPending(
        clientMsgId: 'msg-1', payload: 'x', timestamp: 1);

      await db.markFailed('msg-1');

      // pending 列表不应包含失败消息
      expect(await db.getPendingCount(), 0);
    });

    test('getRetryCount for 不存在的消息 → 返回 0', () async {
      final count = await db.getRetryCount('nonexistent');
      expect(count, 0);
    });

    test('cleanAckedMessages / cleanFailedMessages', () async {
      // 插入一条消息，标记为 acked
      await db.insertPending(
        clientMsgId: 'acked', payload: 'x', timestamp: 1);
      await db.ackMessage('acked');

      // 插入一条消息，标记为 failed
      await db.insertPending(
        clientMsgId: 'failed', payload: 'y', timestamp: 2);
      await db.markFailed('failed');

      // 插入一条 pending
      await db.insertPending(
        clientMsgId: 'pending', payload: 'z', timestamp: 3);

      // 清理
      await db.cleanAckedMessages();
      await db.cleanFailedMessages();

      // 只剩 pending
      final rows = await db.getPendingMessages();
      expect(rows, hasLength(1));
      expect(rows.first.read<String>('client_msg_id'), 'pending');
    });
  });

  group('AppDatabase - SyncState', () {
    test('getLastReceivedSeq → 初始返回 0', () async {
      final seq = await db.getLastReceivedSeq();
      expect(seq, 0);
    });

    test('updateLastReceivedSeq → 写入后读回', () async {
      await db.updateLastReceivedSeq(5);
      final seq = await db.getLastReceivedSeq();
      expect(seq, 5);
    });

    test('updateLastReceivedSeq → 只升不降', () async {
      await db.updateLastReceivedSeq(10);
      await db.updateLastReceivedSeq(5); // 尝试回退

      final seq = await db.getLastReceivedSeq();
      expect(seq, 10); // 保持更大的值
    });

    test('updateLastReceivedSeq → 递增更新', () async {
      await db.updateLastReceivedSeq(1);
      await db.updateLastReceivedSeq(2);
      await db.updateLastReceivedSeq(3);

      final seq = await db.getLastReceivedSeq();
      expect(seq, 3);
    });

    test('updateLastSyncTime', () async {
      await db.updateLastSyncTime(9999);
      // 不崩溃即为通过
    });
  });

  group('OutboxManager', () {
    late OutboxManager outbox;

    setUp(() {
      outbox = OutboxManager(db);
    });

    test('insertPending → getPendingMessages 往返', () async {
      await outbox.insertPending(
        clientMsgId: 'OO-1',
        payload: '{"type":"chat"}',
        timestamp: 100,
      );

      final items = await outbox.getPendingMessages();
      expect(items, hasLength(1));
      expect(items.first.clientMsgId, 'OO-1');
      expect(items.first.payload, '{"type":"chat"}');
      expect(items.first.retryCount, 0);
      expect(items.first.status, OutboxStatus.pending);
    });

    test('markAcked → 从数据库删除', () async {
      await outbox.insertPending(
        clientMsgId: 'OO-2', payload: 'x', timestamp: 100);

      await outbox.markAcked('OO-2');

      final items = await outbox.getPendingMessages();
      expect(items, isEmpty);
    });

    test('incrementRetry → 计数增加', () async {
      await outbox.insertPending(
        clientMsgId: 'OO-3', payload: 'x', timestamp: 100);

      final count1 = await outbox.incrementRetry('OO-3');
      expect(count1, 1);

      final count2 = await outbox.incrementRetry('OO-3');
      expect(count2, 2);
    });

    test('markFailed → 从 pending 移除', () async {
      await outbox.insertPending(
        clientMsgId: 'OO-4', payload: 'x', timestamp: 100);

      await outbox.markFailed('OO-4');

      final items = await outbox.getPendingMessages();
      expect(items, isEmpty);
    });

    test('getPendingCount 堆积检测', () async {
      expect(await outbox.getPendingCount(), 0);

      await outbox.insertPending(
        clientMsgId: 'A', payload: 'x', timestamp: 1);
      await outbox.insertPending(
        clientMsgId: 'B', payload: 'x', timestamp: 2);

      expect(await outbox.getPendingCount(), 2);
    });
  });
}
