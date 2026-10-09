An embedded store for DynamoDB: In-memory or disk-based ([BadgerDB](https://github.com/dgraph-io/badger)).

## Out of scope
- This does not aim to replicate AWS HTTP API, it's instead meant to be a drop in replacement for your usual DynamoDB client interface. If you need AWS API support, look at projects like [moto](https://github.com/getmoto/moto/tree/master/other_langs) (which has go support!) and localstack.

## Future development & roadmap
- Actual TTL support, currently no background worker cleaning up.
- More supported client methods
- Use BadgerDB's managed mode and MVCC (Multi-Version Concurrency Control) to:
- - Properly support concurrency, with thorough tests. Right now there are race conditions.
- - Allow users to simulate latency and control eventual consistency behavior themselves, so you can fuzzy-test code for race conditions.

## Supported Methods

| Category | Method | Supported |
|----------|--------|-----------|
| **ReadWrite** | BatchGetItem | ✅ |
| **ReadWrite** | BatchWriteItem | ✅ |
| **ReadWrite** | DeleteItem | ✅ |
| **ReadWrite** | GetItem | ✅ |
| **ReadWrite** | PutItem | ✅ |
| **ReadWrite** | TransactGetItems | ✅ |
| **ReadWrite** | TransactWriteItems | ✅ |
| **ReadWrite** | Query | ✅ |
| **ReadWrite** | Scan | ✅ |
| **ReadWrite** | UpdateItem | ✅ |
| **ReadWrite** | BatchExecuteStatement (PartiQL) | ❌ |
| **ReadWrite** | ExecuteStatement (PartiQL)| ❌ |
| **ReadWrite** | ExecuteTransaction (PartiQL) | ❌ |
| **Admin** | CreateTable | ✅ |
| **Admin** | DeleteTable | ✅ |
| **Admin** | DescribeTable | ✅ |
| **Admin** | ListTables | ✅ |
| **Admin** | UpdateTable | ✅ |
| **Admin** | UpdateTimeToLive | ✅ |
| **Admin** | All other methods | ❌ |
