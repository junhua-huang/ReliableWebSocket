/// Web 数据库存根（native 平台）
library;

import 'package:drift/drift.dart';

/// Native 平台不可用，抛异常
QueryExecutor openWebDatabase(String name) =>
    throw UnsupportedError('WebDatabase is not available on this platform');
