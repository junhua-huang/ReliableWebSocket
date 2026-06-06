/// Web 数据库实现
///
/// 仅在 Web 平台编译加载。Native 平台使用 database_io.dart 存根。
library;

import 'package:drift/drift.dart';
import 'package:drift/web.dart';

/// 创建 Web 数据库（基于 IndexedDB）
QueryExecutor openWebDatabase(String name) => WebDatabase(name);
