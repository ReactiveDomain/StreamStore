# Third-Party Notices

This project includes source code derived from and adapted from
**EventStoreDB / KurrentDB** (`release/oss-v24.6`,
https://github.com/kurrent-io/KurrentDB/tree/release/oss-v24.6).

Files under `src/Grpc/` (the gRPC `Streams` service implementation and its
supporting types — e.g. `Streams.*.cs`, `RpcExceptions.cs`, `Constants.cs`) and
the gRPC protocol definitions under `src/protos/api/` (`streams.proto`,
`shared.proto`, `serverfeatures.proto`) are derived from, or are direct copies
of, EventStoreDB source and are governed by the EventStoreDB License (the
3-Clause BSD License) reproduced below. Modifications made for this project
remain subject to the same license terms.

---

## EventStoreDB License

Copyright (c) 2011-2024, Event Store Ltd. All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:

Redistributions of source code must retain the above copyright notice, this
list of conditions and the following disclaimer.

Redistributions in binary form must reproduce the above copyright notice, this
list of conditions and the following disclaimer in the documentation and/or
other materials provided with the distribution.

Neither the name of Event Store Ltd nor the names of its contributors may be
used to endorse or promote products derived from this software without specific
prior written permission.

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
