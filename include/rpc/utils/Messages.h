/*
 * Copyright (c) 2025 Li Auto Inc. and its affiliates
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef INCLUDE_RPC_UTILS_MESSAGES_H_
#define INCLUDE_RPC_UTILS_MESSAGES_H_

#include <cstdint>

#define MSG_HEADER_SIZE 32U
#define MSG_TAILER_SIZE 8U

//特殊数字特殊数字是IDL生成代码过程中写死的
#define RPCHEAD_MAGICNUM 0xfb709394
#define RPCTAIL_MAGICNUM 0xfbacacfb

/* rpc message type*/
#define RPC_MSG_NORM_REQ 0
#define RPC_MSG_NORM_RES 1
#define RPC_MSG_STREAM_REQ 2
#define RPC_MSG_STREAM_RES 3
#define RPC_MSG_STREAM_STOP 4
#define RPC_MSG_FIRE_FORGET 5
#define RPC_MSG_EVENT 6
#define RPC_MSG_EVENT_ACK 7
#define RPC_MSG_HEARTBEAT 8
#define RPC_MSG_OFFLINE 9
#define RPC_MSG_HANDSHAKE 10
#define RPC_MSG_EVENT_RESET 11
#define RPC_MSG_FAIL (-1)

namespace vbs {
namespace rpc {}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_UTILS_MESSAGES_H_
