---
"@model-ts/dynamodb": minor
---

Use `Sandbox.layerMemory({ http: true })` to share an in-memory table with other processes through `sandbox.endpoint`. The listener binds to a random loopback port and closes with the layer. The default sandbox opens no sockets.
