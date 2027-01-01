# Scramjet Framework API

Scramjet Framework is a Node.js 22+ library for composing object-mode streams
on top of Scramjet Core. Values can be processed with synchronous or
asynchronous transforms, then combined into readable chains that preserve
normal Node stream backpressure and Framework stream types.

```js
import { DataStream } from "scramjet";

const doubled = await DataStream.from([1, 2, 3])
  .map(async (value) => value * 2)
  .filter((value) => value > 2)
  .toArray();
// doubled is [4, 6]
```

### `pipeline`

Compose a readable source with Core-compatible transforms.

### `from`

Create a typed DataStream from a general source.

### `fromArray`

Create a typed DataStream from an array.

### `scramjet`

Default object containing the complete public root API.

## Additional root exports

### `PromiseTransformStream`

Core promise-aware Transform constructor exposed for advanced pipelines.

### `StreamError`

Framework stream error constructor.

### `errors`

Core error namespace retained for compatibility.

### `default`

Default object containing the complete public root API.

## Stream classes

| Class | Reference |
| --- | --- |
| DataStream | [DataStream](./DataStream.md) |
| StringStream | [StringStream](./StringStream.md) |
| BufferStream | [BufferStream](./BufferStream.md) |
| MultiStream | [MultiStream](./MultiStream.md) |
| NumberStream | [NumberStream](./NumberStream.md) |
| WindowStream | [WindowStream](./WindowStream.md) |
