---
"@model-ts/dynamodb": minor
---

Add `DynamoDB.cursorKey(cursor, index?)` to recover the table or index start key for a custom connection. It uses the same cursor settings and key rotation as `DynamoDB.paginate` and performs no database reads.
