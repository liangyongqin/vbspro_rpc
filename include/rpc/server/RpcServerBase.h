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

#ifndef INCLUDE_RPC_SERVER_RPCSERVERBASE_H_
#define INCLUDE_RPC_SERVER_RPCSERVERBASE_H_

#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <ecdr/Cdr.h>
#include "../rpc_dll.h"
#include "../utils/Utilities.h"
#include "RpcServerTypes.h"
#include "../utils/RpcReturnCode.hpp"

namespace vbs {
namespace rpc {
namespace server {

class ServerMB;
struct request_handler;
struct operation_handler;

class RPC_DllAPI RpcServerBase {
    friend class ServerMB;

 protected:
    RpcServerBase(ServerMB* MB, std::string interface_name, init_callback init_func = nullptr,
                  deinit_callback deinit_func = nullptr);

    virtual ~RpcServerBase();

    void stop();

    int32_t handle(vbsutil::ecdr::Cdr& body_dcdr, uint32_t conn_id, request_handler& req_handler,
                   std::string operation_name);

    int32_t reply(uint32_t conn_id, operation_handler* op_handler, request_handler& req_handler,
                  RpcMessageType* response, int8_t endflag, int32_t ret_val);

    int32_t publish_event(uint32_t conn_id, operation_handler* op_handler, RpcMessageType* event, bool is_unicast);

    int32_t handle_event_register(operation_handler* op_handler, request_handler& req_handler);

    void close_connection(uint32_t conn_id, bool gracefully_close);

 public:
    /**
     * Suspend this server
     */
    void suspend();

    /**
     * Restart this server
     */
    void restart();

    /**
     * Suspend an operation of this server.
     *
     * @param operation_name the name of the operation that will be suspended
     * @return OK if success, otherwise an error number
     */
    int32_t suspend_operation(std::string operation_name);

    /**
     * Restart an operation of this server.
     *
     * @param operation_name the name of the operation that will be restarted
     * @return OK if success, otherwise an error number
     */
    int32_t restart_operation(std::string operation_name);

    /**
     * Get the interface name of this server.
     *
     * @return the interface name of this server
     */
    std::string get_interface_name();

 protected:
    int8_t freezed;
    int8_t discovery_registered;
    uint32_t cur_req_cnt;
    ServerMB* MB;
    std::mutex srv_mutex;
    std::string interface_name;
    std::unordered_map<std::string, operation_handler*> op_table;
    std::unordered_set<uint32_t> conn_set;
    exception_callback exception_func;
    init_callback init_func;
    deinit_callback deinit_func;
};

}  // namespace server
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_SERVER_RPCSERVERBASE_H_
