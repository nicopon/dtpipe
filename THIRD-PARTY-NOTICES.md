# Third-party notices

dtpipe is under the MIT license ([LICENSE](./LICENSE)). Its release archives, its `dtpipe` and
`DtPipe.Adapters` packages and its runner image also carry
[EngineeredWood](https://github.com/clast-project/engineered-wood) and the packages below that it
depends on. Each of them ships this file and, as `licenses/EngineeredWood/LICENSE`, the text of the
Apache License 2.0, the license of every Apache-2.0 entry below.

## EngineeredWood

Apache License 2.0. Copyright 2025 clast-project. EngineeredWood has no NOTICE file.

dtpipe carries its assemblies `EngineeredWood.Avro`, `EngineeredWood.Aws`, `EngineeredWood.Azure`,
`EngineeredWood.Core`, `EngineeredWood.Expressions`, `EngineeredWood.Expressions.Arrow`,
`EngineeredWood.Iceberg`, `EngineeredWood.Iceberg.Rest`, `EngineeredWood.Iceberg.Table`,
`EngineeredWood.Orc`, `EngineeredWood.Parquet` and `EngineeredWood.TableFormat`, unchanged, from the
packages of the same names on nuget.org.

## The packages EngineeredWood depends on

| Package | License | Copyright |
|:---|:---|:---|
| `Clast.Alp`, `Clast.BloomFilter`, `Clast.DatabaseDecimal`, `Clast.Fsst` | [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0) | Copyright 2025 Curt Hagenlocher |
| `Clast.Sketches` | [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0) | clast-project |
| `Apache.Arrow.Operations` | [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0) | Copyright 2018-2025 The Apache Software Foundation |
| `Snappier` | [BSD-3-Clause](https://licenses.nuget.org/BSD-3-Clause) | Copyright 2011-2020, Google, Inc. and Snappier Authors |
| `ZstdSharp.Port` | [MIT](https://licenses.nuget.org/MIT) | Copyright Oleg Stepanischev 2026 |
| `Google.Protobuf` | [BSD-3-Clause](https://licenses.nuget.org/BSD-3-Clause) | Copyright 2015, Google Inc. |
| `K4os.Compression.LZ4` | [MIT](https://licenses.nuget.org/MIT) | Milosz Krajewski |
| `System.IO.Hashing` | [MIT](https://licenses.nuget.org/MIT) | © Microsoft Corporation. All rights reserved. |

`Apache.Arrow.Operations` is part of Apache Arrow .NET, whose NOTICE reads:

```text
Apache Arrow .NET
Copyright 2018-2025 The Apache Software Foundation

This product includes software developed at
The Apache Software Foundation (http://www.apache.org/).
```

## The other packages the `dtpipe` binary carries

The release archives, the `dtpipe` package and the runner image also carry the .NET runtime
([MIT](https://licenses.nuget.org/MIT), © .NET Foundation and Contributors) and the packages below,
unchanged, from nuget.org. The text of each license follows the table. `DuckDB.NET.Bindings.Full`
carries the DuckDB library (MIT, Copyright Stichting DuckDB Foundation).

| Package | License | Copyright |
|:---|:---|:---|
| `Acornima` | BSD-3-Clause | Adam Simon |
| `Apache.Arrow` | Apache-2.0 | Copyright 2016-2025 The Apache Software Foundation |
| `Apache.Arrow.Compression` | Apache-2.0 | Copyright 2016-2025 The Apache Software Foundation |
| `Apache.Arrow.Scalars` | Apache-2.0 | Copyright 2016-2025 The Apache Software Foundation |
| `AWSSDK.Core` | Apache-2.0 | Amazon Web Services |
| `AWSSDK.Extensions.Numerics` | Apache-2.0 | Amazon Web Services |
| `AWSSDK.S3` | Apache-2.0 | Amazon Web Services |
| `AWSSDK.SecurityToken` | Apache-2.0 | Amazon Web Services |
| `AWSSDK.SSO` | Apache-2.0 | Amazon Web Services |
| `AWSSDK.SSOOIDC` | Apache-2.0 | Amazon Web Services |
| `Azure.Core` | MIT | © Microsoft Corporation. All rights reserved. |
| `Azure.Identity` | MIT | © Microsoft Corporation. All rights reserved. |
| `Azure.Storage.Blobs` | MIT | © Microsoft Corporation. All rights reserved. |
| `Azure.Storage.Common` | MIT | © Microsoft Corporation. All rights reserved. |
| `Bogus` | MIT | Brian Chavez |
| `CsvHelper` | Apache-2.0 | Copyright © 2009-2024 Josh Close |
| `DuckDB.NET.Bindings.Full` | MIT | Copyright © 2020 - 2026 Giorgi Dalakishvili |
| `DuckDB.NET.Data.Full` | MIT | Copyright © 2020 - 2026 Giorgi Dalakishvili |
| `Jint` | BSD-2-Clause | Sebastien Ros |
| `K4os.Compression.LZ4.Streams` | MIT | Milosz Krajewski |
| `K4os.Hash.xxHash` | MIT | Milosz Krajewski |
| `KeySharp` | MIT | goaaats |
| `Microsoft.AspNetCore.Http.Connections.Client` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.AspNetCore.SignalR.Client` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.AspNetCore.SignalR.Client.Core` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.Bcl.AsyncInterfaces` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.Bcl.Cryptography` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.Data.SqlClient` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.Data.SqlClient.Extensions.Abstractions` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.Data.SqlClient.Internal.Logging` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.Data.SqlClient.SNI.runtime` | Microsoft Software License | © Microsoft Corporation. All rights reserved. |
| `Microsoft.Data.Sqlite.Core` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.Extensions.AI.Abstractions` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.Identity.Client` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.Identity.Client.Extensions.Msal` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.IdentityModel.Abstractions` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.IdentityModel.JsonWebTokens` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.IdentityModel.Logging` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.IdentityModel.Protocols` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.IdentityModel.Protocols.OpenIdConnect` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.IdentityModel.Tokens` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.IO.RecyclableMemoryStream` | MIT | © Microsoft Corporation. All rights reserved. |
| `Microsoft.SqlServer.Server` | MIT | © Microsoft Corporation. All rights reserved. |
| `ModelContextProtocol` | Apache-2.0 | © Model Context Protocol a Series of LF Projects, LLC. |
| `ModelContextProtocol.Core` | Apache-2.0 | © Model Context Protocol a Series of LF Projects, LLC. |
| `MySqlConnector` | MIT | Copyright 2016–2026 Bradley Grainger |
| `Npgsql` | PostgreSQL | Copyright 2025 © The Npgsql Development Team |
| `OpenAI` | MIT | Copyright (c) 2026 OpenAI (https://openai.com) |
| `Oracle.ManagedDataAccess.Core` | Oracle Free Use Terms | Copyright © 2026, Oracle and/or its affiliates |
| `Serilog` | Apache-2.0 | Copyright © Serilog Contributors |
| `Serilog.Extensions.Logging` | Apache-2.0 | Microsoft,Serilog Contributors |
| `Serilog.Sinks.Console` | Apache-2.0 | Serilog Contributors |
| `Serilog.Sinks.File` | Apache-2.0 | Serilog Contributors |
| `Spectre.Console` | MIT | Patrik Svensson, Phil Scott, Nils Andresen, Cédric Luthi |
| `Spectre.Console.Ansi` | MIT | Patrik Svensson, Phil Scott, Nils Andresen, Cédric Luthi |
| `SQLitePCLRaw.bundle_e_sqlite3` | Apache-2.0 | Copyright 2014-2024 SourceGear, LLC |
| `SQLitePCLRaw.core` | Apache-2.0 | Copyright 2014-2024 SourceGear, LLC |
| `SQLitePCLRaw.lib.e_sqlite3` | Apache-2.0; SQLite is public domain | Copyright 2014-2026 SourceGear, LLC |
| `SQLitePCLRaw.provider.e_sqlite3` | Apache-2.0 | Copyright 2014-2024 SourceGear, LLC |
| `System.ClientModel` | MIT | © Microsoft Corporation. All rights reserved. |
| `System.CommandLine` | MIT | © Microsoft Corporation. All rights reserved. |
| `System.Configuration.ConfigurationManager` | MIT | © Microsoft Corporation. All rights reserved. |
| `System.Diagnostics.PerformanceCounter` | MIT | © Microsoft Corporation. All rights reserved. |
| `System.DirectoryServices.Protocols` | MIT | © Microsoft Corporation. All rights reserved. |
| `System.IdentityModel.Tokens.Jwt` | MIT | © Microsoft Corporation. All rights reserved. |
| `System.Memory.Data` | MIT | © Microsoft Corporation. All rights reserved. |
| `System.Security.Cryptography.Pkcs` | MIT | © Microsoft Corporation. All rights reserved. |
| `System.Security.Cryptography.ProtectedData` | MIT | © Microsoft Corporation. All rights reserved. |
| `TransportR` | MIT | Nicolas Ponsart |
| `TransportR.Client` | MIT | Nicolas Ponsart |
| `YamlDotNet` | MIT | Copyright (c) Antoine Aubry and contributors |

The text of the Apache License 2.0 is `licenses/EngineeredWood/LICENSE`. `CsvHelper` is offered
under MS-PL or Apache-2.0, and dtpipe takes it under Apache-2.0.

`Clast.Sketches` carries this NOTICE:

````text
Clast.Sketches
Copyright (c) clast-project

This product includes software derived from the Apache DataSketches project:

  Apache DataSketches (datasketches-java, datasketches-cpp)
  Copyright 2015-2025 The Apache Software Foundation
  https://datasketches.apache.org/
  Licensed under the Apache License, Version 2.0.

Algorithms, serialization layouts, and constants in this library are ported
from Apache DataSketches so that sketches serialized by either library can be
read by the other.

The serialized sketch snapshots under test/Clast.Sketches.Tests/data are copied
verbatim from the Apache DataSketches Technology Compatibility Kit:

  https://github.com/apache/datasketches-tck
  Copyright 2015-2025 The Apache Software Foundation
  Licensed under the Apache License, Version 2.0.

The MurmurHash3 implementation derives from Apache DataSketches'
org.apache.datasketches.hash.MurmurHash3, which is in turn derived from
Austin Appleby's MurmurHash3_x64_128 reference implementation
(https://github.com/aappleby/smhasher), released into the public domain.

This product is not affiliated with, endorsed by, or sponsored by the Apache
Software Foundation. "Apache", "Apache DataSketches", and "DataSketches" are
trademarks of the Apache Software Foundation.
````

### MIT License

Every entry marked MIT in the two tables, under its own copyright line.

````text
Permission is hereby granted, free of charge, to any person obtaining a copy of this software and
associated documentation files (the "Software"), to deal in the Software without restriction,
including without limitation the rights to use, copy, modify, merge, publish, distribute,
sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or
substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT
NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM,
DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
````

### BSD 3-Clause License

`Acornima`, `Google.Protobuf` and `Snappier`, under their own copyright line.

````text
Redistribution and use in source and binary forms, with or without modification, are permitted
provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this list of conditions
   and the following disclaimer.
2. Redistributions in binary form must reproduce the above copyright notice, this list of
   conditions and the following disclaimer in the documentation and/or other materials provided
   with the distribution.
3. Neither the name of the copyright holder nor the names of its contributors may be used to
   endorse or promote products derived from this software without specific prior written
   permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR
CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER
IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT
OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
````

### BSD 2-Clause License

`Jint`, under its own copyright line.

````text
Redistribution and use in source and binary forms, with or without modification, are permitted
provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this list of conditions
   and the following disclaimer.
2. Redistributions in binary form must reproduce the above copyright notice, this list of
   conditions and the following disclaimer in the documentation and/or other materials provided
   with the distribution.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR
CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER
IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT
OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
````

### PostgreSQL License

`Npgsql`, under its own copyright line.

````text
Permission to use, copy, modify, and distribute this software and its documentation for any
purpose, without fee, and without a written agreement is hereby granted, provided that the above
copyright notice and this paragraph and the following two paragraphs appear in all copies.

IN NO EVENT SHALL NPGSQL BE LIABLE TO ANY PARTY FOR DIRECT, INDIRECT, SPECIAL, INCIDENTAL, OR
CONSEQUENTIAL DAMAGES, INCLUDING LOST PROFITS, ARISING OUT OF THE USE OF THIS SOFTWARE AND ITS
DOCUMENTATION, EVEN IF NPGSQL HAS BEEN ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

NPGSQL SPECIFICALLY DISCLAIMS ANY WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE. THE SOFTWARE PROVIDED
HEREUNDER IS ON AN "AS IS" BASIS, AND NPGSQL HAS NO OBLIGATIONS TO PROVIDE MAINTENANCE, SUPPORT,
UPDATES, ENHANCEMENTS, OR MODIFICATIONS.
````

### Bogus

The license file of the package.

````text
MIT License

Bogus - Copyright (c) 2015 Brian Chavez 
* http://github.com/bchavez/Bogus
* http://bchavez.bitarmory.com

faker.js - Copyright (c) 2014-2015 Matthew Bergman & Marak Squires
http://github.com/marak/faker.js/

faker.js was inspired by and has used data definitions from:

Copyright (c) 2007-2010 Benjamin Curtis
https://github.com/stympy/faker/

Copyright 2004-2005 by Jason Kohles
http://search.cpan.org/~jasonk/Data-Faker-0.07/

Copyright (c) ZZZ Projects Inc. 2014 - 2016
https://github.com/zzzprojects/Z.ExtensionMethods/

Copyright (c) 2015 kernys
https://github.com/kernys/Kernys.Bson

Copyright (c) 2015 Victor Quinn
https://github.com/chancejs/chancejs

Copyright (c) 2014 Chris Veness
https://github.com/chrisveness/geodesy/

Copyright (c) 2013, Richard Morris
https://github.com/domaindrivendev/Swashbuckle/blob/master/LICENSE

Copyright (c) 2012 Daniele Faraglia
https://github.com/joke2k/faker/


Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.

================================================================================

The BSD 3-Clause License (BSD3)

Copyright (c) 2013-2017 Sascha Droste <pid@posteo.net>
All rights reserved.

Redistribution and use in source and binary forms, with or without modification,
are permitted provided that the following conditions are met:

* Redistributions of source code must retain the above copyright notice, this
list of conditions and the following disclaimer.
* Redistributions in binary form must reproduce the above copyright notice, this
list of conditions and the following disclaimer in the documentation and/or
other materials provided with the distribution.
* Neither the name of the author nor the names of its contributors may be used
to endorse or promote products derived from this software without specific prior
written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
````

### KeySharp

The license file of the package.

````text
Copyright (c) 2021 goaaats

Permission is hereby granted, free of charge, to any person obtaining
a copy of this software and associated documentation files (the
"Software"), to deal in the Software without restriction, including
without limitation the rights to use, copy, modify, merge, publish,
distribute, sublicense, and/or sell copies of the Software, and to
permit persons to whom the Software is furnished to do so, subject to
the following conditions:

The above copyright notice and this permission notice shall be
included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE
LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION
OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION
WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
````

### Oracle.ManagedDataAccess.Core

The license file of the package.

````text
Your use of this Program is governed by the Oracle Free Distribution, Hosting, and Use Terms and Conditions set forth below, unless you have received this Program (alone or as part of another Oracle product) under an Oracle license agreement (including but not limited to the Oracle Master Agreement), in which case your use of this Program is governed solely by such license agreement with Oracle.

Oracle Free Distribution, Hosting, and Use Terms and Conditions
Definitions
"Oracle" refers to Oracle America, Inc. "You" and "Your" refers to (a) a company or organization (each an "Entity") accessing the Programs, if use of the Programs will be on behalf of such Entity; or (b) an individual accessing the Programs, if use of the Programs will not be on behalf of an Entity. "Program(s)" refers to Oracle software provided by Oracle pursuant to the following terms and any updates, error corrections, and/or Program Documentation provided by Oracle. "Program Documentation" refers to Program user manuals and Program installation manuals, if any. If available, Program Documentation may be delivered with the Programs and/or may be accessed from www.oracle.com/documentation. "Separate Terms" refers to separate license terms that are specified in the Program Documentation, readmes or notice files and that apply to Separately Licensed Technology. "Separately Licensed Technology" refers to Oracle or third party technology that is licensed under Separate Terms and not under the terms of this license.

Separately Licensed Technology
Oracle may provide certain notices to You in Program Documentation, readmes or notice files in connection with Oracle or third party technology provided as or with the Programs. If specified in the Program Documentation, readmes or notice files, such technology will be licensed to You under Separate Terms. Your rights to use Separately Licensed Technology under Separate Terms are not restricted in any way by the terms herein. For clarity, notwithstanding the existence of a notice, third party technology that is not Separately Licensed Technology shall be deemed part of the Programs licensed to You under the terms of this license.

Source Code for Open Source Software
For software that You receive from Oracle in binary form that is licensed under an open source license that gives You the right to receive the source code for that binary, You can obtain a copy of the applicable source code from https://oss.oracle.com/sources/ or http://www.oracle.com/goto/opensourcecode. If the source code for such software was not provided to You with the binary, You can also receive a copy of the source code on physical media by submitting a written request pursuant to the instructions in the "Written Offer for Source Code" section of the latter website.

-------------------------------------------------------------------------------
The following license terms apply to those Programs that are not provided to You under Separate Terms.
License Rights and Restrictions
Oracle grants to You, as a recipient of this Program, a nonexclusive, nontransferable, limited license to, subject to the conditions stated herein, use the unmodified Programs, including, without limitation, for the purposes of:
•	developing, testing, prototyping and demonstrating applications; 
•	running the unmodified Programs for training, personal use, your business operations, and the business operations of third parties;
•	making the unmodified Programs available for use by third parties in your hosted environment and in cloud services; 
•	redistributing unmodified Programs and Programs Documentation under the terms of this License; and
•	copying the unmodified Programs and Program Documentation to the extent reasonably necessary to exercise the license rights granted herein and for backup purposes.
For the purposes of this license, compiling, interpreting or configuring an otherwise unmodified Program as necessary to run the Program shall not be considered modification.

Your license is contingent on Your compliance with the following conditions:
- You include a copy of this license with any distribution by You of the Programs;
- You do not charge your customers, end users, distributees or other third parties any additional fees for the distribution or use of the Programs; however, for clarity, if you comply with the foregoing condition, distribution or use of the Program as part of your for-fee product or service that adds substantial additional value is permitted; 
- You do not remove markings or notices of either Oracle's or a licensor's proprietary rights from the Programs or Program Documentation;
- You comply with all U.S. and applicable export control and economic sanctions laws and regulations that govern Your use of the Programs (including technical data); and
- You do not cause or permit reverse engineering, disassembly or decompilation of the Programs (except as allowed by law) by You nor allow an associated party to do so.
Any source code that may be included in the distribution with the Programs may not be modified, unless such source code is under Separate Terms permitting modification.
Ownership
Oracle or its licensors retain all ownership and intellectual property rights to the Programs.

Information Collection
The Programs' installation and/or auto-update processes, if any, may transmit a limited amount of data to Oracle or its service provider about those processes to help Oracle understand and optimize them. Oracle does not associate the data with personally identifiable information. Refer to Oracle's Privacy Policy at www.oracle.com/privacy.

Disclaimer of Warranties; Limitation of Liability
THE PROGRAMS ARE PROVIDED "AS IS" WITHOUT WARRANTY OF ANY KIND. ORACLE FURTHER DISCLAIMS ALL WARRANTIES, EXPRESS AND IMPLIED, INCLUDING WITHOUT LIMITATION, ANY IMPLIED WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE, OR NONINFRINGEMENT.
IN NO EVENT UNLESS REQUIRED BY APPLICABLE LAW WILL ORACLE BE LIABLE TO YOU FOR DAMAGES, INCLUDING ANY GENERAL, SPECIAL, INCIDENTAL OR CONSEQUENTIAL DAMAGES ARISING OUT OF THE USE OR INABILITY TO USE THE PROGRAM (INCLUDING BUT NOT LIMITED TO LOSS OF DATA OR DATA BEING RENDERED INACCURATE OR LOSSES SUSTAINED BY YOU OR THIRD PARTIES OR A FAILURE OF THE PROGRAM TO OPERATE WITH ANY OTHER PROGRAMS), EVEN IF SUCH HOLDER OR OTHER PARTY HAS BEEN ADVISED OF THE POSSIBILITY OF SUCH DAMAGES.

Version 1.0 
Last updated:  28 June 2022
````

### Microsoft.Data.SqlClient.SNI.runtime

The license file of the package.

````text
MICROSOFT SOFTWARE LICENSE TERMS

MICROSOFT.DATA.SQLCLIENT.SNI LIBRARY

These license terms are an agreement between you and Microsoft Corporation (or based on where you live, one of its affiliates). They apply to the software named above. The terms also apply to any Microsoft services or updates for the software, except to the extent those have different terms.

IF YOU COMPLY WITH THESE LICENSE TERMS, YOU HAVE THE RIGHTS BELOW.

1.  INSTALLATION AND USE RIGHTS.
    You may install and use any number of copies of the software to develop and test your applications. 
2.  THIRD PARTY COMPONENTS. The software may include third party components with separate legal notices or governed by other agreements, as may be described in the ThirdPartyNotices file(s) accompanying the software.
3.  ADDITIONAL LICENSING REQUIREMENTS AND/OR USE RIGHTS.
    a. DISTRIBUTABLE CODE.  The software is comprised of Distributable Code. "Distributable Code" is code that you are permitted to distribute in applications you develop if you comply with the terms below.
       i. Right to Use and Distribute.
          * You may copy and distribute the object code form of the software.
          * Third Party Distribution. You may permit distributors of your applications to copy and distribute the Distributable Code as part of those applications.
      ii. Distribution Requirements. For any Distributable Code you distribute, you must
          * use the Distributable Code in your applications and not as a standalone distribution;
          * require distributors and external end users to agree to terms that protect it at least as much as this agreement; and
          * indemnify, defend, and hold harmless Microsoft from any claims, including attorneys' fees, related to the distribution or use of your applications, except to the extent that any claim is based solely on the unmodified Distributable Code.
     iii. Distribution Restrictions. You may not
          * use Microsoft's trademarks in your applications' names or in a way that suggests your applications come from or are endorsed by Microsoft; or
          * modify or distribute the source code of any Distributable Code so that any part of it becomes subject to an Excluded License. An "Excluded License" is one that requires, as a condition of use, modification or distribution of code, that (i) it be disclosed or distributed in source code form; or (ii) others have the right to modify it.
4.  DATA.
    a. Data Collection. Some features in the software may enable collection of data from users of your applications that access or use the software. If you use these features to enable data collection in your applications, you must comply with applicable law, including getting any required user consent, and maintain a prominent privacy policy that accurately informs users about how you use, collect, and share their data. You agree to comply with all applicable provisions of the Microsoft Privacy Statement at [https://go.microsoft.com/fwlink/?LinkId=521839].
5.  SCOPE OF LICENSE. The software is licensed, not sold. This agreement only gives you some rights to use the software. Microsoft reserves all other rights. Unless applicable law gives you more rights despite this limitation, you may use the software only as expressly permitted in this agreement. In doing so, you must comply with any technical limitations in the software that only allow you to use it in certain ways. You may not
    * work around any technical limitations in the software;
    * reverse engineer, decompile or disassemble the software, or otherwise attempt to derive the source code for the software, except and to the extent required by third party licensing terms governing use of certain open source components that may be included in the software;
    * remove, minimize, block or modify any notices of Microsoft or its suppliers in the software;
    * use the software in any way that is against the law; or
    * share, publish, rent or lease the software, provide the software as a stand-alone offering for others to use, or transfer the software or this agreement to any third party.
6.  EXPORT RESTRICTIONS. You must comply with all domestic and international export laws and regulations that apply to the software, which include restrictions on destinations, end users, and end use. For further information on export restrictions, visit www.microsoft.com/exporting.  
7.  SUPPORT SERVICES. Because this software is "as is," we may not provide support services for it.
8.  ENTIRE AGREEMENT. This agreement, and the terms for supplements, updates, Internet-based services and support services that you use, are the entire agreement for the software and support services.
9.  APPLICABLE LAW.  If you acquired the software in the United States, Washington law applies to interpretation of and claims for breach of this agreement, and the laws of the state where you live apply to all other claims. If you acquired the software in any other country, its laws apply.
10. CONSUMER RIGHTS; REGIONAL VARIATIONS. This agreement describes certain legal rights. You may have other rights, including consumer rights, under the laws of your state or country. Separate and apart from your relationship with Microsoft, you may also have rights with respect to the party from which you acquired the software. This agreement does not change those other rights if the laws of your state or country do not permit it to do so. For example, if you acquired the software in one of the below regions, or mandatory country law applies, then the following provisions apply to you:
    a) Australia. You have statutory guarantees under the Australian Consumer Law and nothing in this agreement is intended to affect those rights.
    b) Canada. If you acquired this software in Canada, you may stop receiving updates by turning off the automatic update feature, disconnecting your device from the Internet (if and when you re-connect to the Internet, however, the software will resume checking for and installing updates), or uninstalling the software. The product documentation, if any, may also specify how to turn off updates for your specific device or software.
    c) Germany and Austria.
       (i) Warranty. The software will perform substantially as described in any Microsoft materials that accompany it. However, Microsoft gives no contractual guarantee in relation to the software.
       (ii) Limitation of Liability. In case of intentional conduct, gross negligence, claims based on the Product Liability Act, as well as in case of death or personal or physical injury, Microsoft is liable according to the statutory law.
    Subject to the foregoing clause (ii), Microsoft will only be liable for slight negligence if Microsoft is in breach of such material contractual obligations, the fulfillment of which facilitate the due performance of this agreement, the breach of which would endanger the purpose of this agreement and the compliance with which a party may constantly trust in (so-called "cardinal obligations"). In other cases of slight negligence, Microsoft will not be liable for slight negligence
11. DISCLAIMER OF WARRANTY. THE SOFTWARE IS LICENSED "AS-IS." YOU BEAR THE RISK OF USING IT. MICROSOFT GIVES NO EXPRESS WARRANTIES, GUARANTEES OR CONDITIONS. TO THE EXTENT PERMITTED UNDER YOUR LOCAL LAWS, MICROSOFT EXCLUDES THE IMPLIED WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NON-INFRINGEMENT.
12. LIMITATION ON AND EXCLUSION OF REMEDIES AND DAMAGES. YOU CAN RECOVER FROM MICROSOFT AND ITS SUPPLIERS ONLY DIRECT DAMAGES UP TO U.S. $5.00. YOU CANNOT RECOVER ANY OTHER DAMAGES, INCLUDING CONSEQUENTIAL, LOST PROFITS, SPECIAL, INDIRECT OR INCIDENTAL DAMAGES.
    This limitation applies to (a) anything related to the software, services, content (including code) on third party Internet sites, or third party applications; and (b) claims for breach of contract, breach of warranty, guarantee or condition, strict liability, negligence, or other tort to the extent permitted by applicable law.
    It also applies even if Microsoft knew or should have known about the possibility of the damages. The above limitation or exclusion may not apply to you because your state or country may not allow the exclusion or limitation of incidental, consequential or other damages.
````
