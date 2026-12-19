# Third-party notices

dtpipe is under the MIT license ([LICENSE](./LICENSE)). Its release archives, its `dtpipe` and
`DtPipe.Adapters` packages and its runner image also carry
[EngineeredWood](https://github.com/clast-project/engineered-wood) and the packages below that it
depends on. Each of them ships this file and, as `licenses/EngineeredWood/LICENSE`, the text of the
Apache License 2.0, the license of every Apache-2.0 entry below.

## EngineeredWood

Apache License 2.0. Copyright 2025 clast-project. EngineeredWood has no NOTICE file.

dtpipe carries its assemblies `EngineeredWood.Core`, `EngineeredWood.Expressions` and
`EngineeredWood.Parquet`, built from the commit
[`tools/engineered-wood/EngineeredWood.props`](./tools/engineered-wood/EngineeredWood.props) names,
fetched from the fork `nicopon/engineered-wood`, which holds no change of its own. No file of
EngineeredWood is changed: [the recipe](./tools/engineered-wood/pack_feed.sh) only sets the target
framework, the package version and the versions of the packages it depends on.

## The packages EngineeredWood depends on

| Package | License | Copyright |
|:---|:---|:---|
| `Clast.Alp`, `Clast.BloomFilter`, `Clast.DatabaseDecimal`, `Clast.Fsst` | [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0) | Copyright 2025 Curt Hagenlocher |
| `Apache.Arrow.Operations` | [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0) | Copyright 2018-2025 The Apache Software Foundation |
| `Snappier` | [BSD-3-Clause](https://licenses.nuget.org/BSD-3-Clause) | Copyright 2011-2020, Google, Inc. and Snappier Authors |
| `ZstdSharp.Port` | [MIT](https://licenses.nuget.org/MIT) | Copyright Oleg Stepanischev 2026 |
| `K4os.Compression.LZ4` | [MIT](https://licenses.nuget.org/MIT) | Milosz Krajewski |
| `System.IO.Hashing` | [MIT](https://licenses.nuget.org/MIT) | © Microsoft Corporation. All rights reserved. |

`Apache.Arrow.Operations` is part of Apache Arrow .NET, whose NOTICE reads:

```text
Apache Arrow .NET
Copyright 2018-2025 The Apache Software Foundation

This product includes software developed at
The Apache Software Foundation (http://www.apache.org/).
```

The other packages dtpipe depends on come from nuget.org, each under the license its package
declares.
