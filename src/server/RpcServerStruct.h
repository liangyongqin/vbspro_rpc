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

#ifndef INCLUDE_RPC_SERVER_RPCSERVERSTRUCT_H_
#define INCLUDE_RPC_SERVER_RPCSERVERSTRUCT_H_

#include <unordered_map>
#include <mutex>
#include <list>
#include <ecdr/Cdr.h>
#include <utils/RpcDataType.hpp>
#include <server/RpcServerTypes.h>
#include <server/RpcServerImpl.h>
#include "../transports/TCPServerTransport.h"

namespace vbs {
namespace rpc {
namespace server {

struct history_handler {
    uint32_t event_length;
    vbsutil::ecdr::FastBuffer fastbuf;

    history_handler(uint32_t event_length, vbsutil::ecdr::FastBuffer&& fastbuf)
        : event_length(event_length), fastbuf(std::move(fastbuf)) {}

    ~history_handler() {}
};

class RpcEventHistoryList {
 public:
    RpcEventHistoryList() : depth(0) {}

    RpcEventHistoryList(uint32_t depth) : depth(depth) {}

    ~RpcEventHistoryList() {}

    void push_event(vbsutil::ecdr::FastBuffer&& fastbuf, uint32_t event_length) {
        if (depth == 0) {
            return;
        }

        if (event_list.size() == depth) {
            event_list.pop_front();
        }

        event_list.emplace_back(event_length, std::move(fastbuf));
    }

 public:
    uint32_t depth;
    std::list<history_handler> event_list;
};

struct request_handler {
    uint32_t sn;
    uint32_t req_id;
    RequestMode req_mode;
    std::string session_id;

    request_handler() : sn(0), req_id(0), req_mode(RequestMode::SYNC) {}

    request_handler(uint32_t sn, const std::string& session_id)
        : sn(sn), req_id(0), req_mode(RequestMode::SYNC), session_id(session_id) {}

    request_handler(uint32_t sn, uint32_t req_id, RequestMode req_mode, const std::string& session_id)
        : sn(sn), req_id(req_id), req_mode(req_mode), session_id(session_id) {}

    ~request_handler() {}
};

struct operation_handler {
    int8_t freezed;
    std::string operation_name;
    std::mutex op_lock;
    std::unordered_map<uint32_t, std::list<request_handler>> conn_map;
    std::mutex idl_lock;
    IDL_information* IDL_info;  // this belongs to impl so no need to delete it
    //event related variable
    std::unordered_map<uint32_t, request_handler> event_map;
    RpcEventHistoryList history_list;

    operation_handler(std::string operation_name, IDL_information* IDL_info, uint32_t depth)
        : freezed(0), operation_name(std::move(operation_name)), IDL_info(IDL_info), history_list(depth) {}

    ~operation_handler() {}
};

}  // namespace server
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_SERVER_RPCSERVERSTRUCT_H_
