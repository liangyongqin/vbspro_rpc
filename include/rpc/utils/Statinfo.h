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

#ifndef INCLUDE_RPC_UTILS_STATINFO_H_
#define INCLUDE_RPC_UTILS_STATINFO_H_

#include <cstdint>
#include <mutex>

#define CLIENT_THREAD_POOL 3U
#define CLIENT_MEM_POOL 128U
#define CLIENT_MEM_DEFAULT 1480U

#define CLIENT_HEARTBEAT_COUNT 3U
#define CLIENT_HEARTBEAT_TIMEOUT 10U
namespace vbs {
namespace rpc {
typedef struct Client_Stat_Info {
    int async_num;
    int req_num;
    int req_success_num;
    int rep_success_num;
    int req_fail_num;
    int rep_fail_num;
    std::mutex update_mutex;

    Client_Stat_Info()
        : async_num(0), req_num(0), req_success_num(0), rep_success_num(0), req_fail_num(0), rep_fail_num(0) {}
} Client_Stat;

typedef struct Server_Stat_Info {
    int socket_num;
    int normal_req_num;
    int stream_req_num;
    int rep_success_num;
    int rep_fail_num;

    Server_Stat_Info() : socket_num(0), normal_req_num(0), stream_req_num(0), rep_success_num(0), rep_fail_num(0) {}
} Server_Stat;

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_UTILS_STATINFO_H_
