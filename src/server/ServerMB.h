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

#ifndef INCLUDE_RPC_SERVER_SERVERMB_H_
#define INCLUDE_RPC_SERVER_SERVERMB_H_

#include <mutex>
#include <condition_variable>
#include <unordered_map>
#include <ecdr/Cdr.h>
#include <utils/Messages.h>
#include <utils/RpcReturnCode.hpp>
#include <utils/Utilities.h>

namespace vbs {
namespace rpc {

class RpcDiscoveryProxy;
class RpcScheduler;

namespace server {

class RpcServerBase;
struct request_handler;
class RpcServerTransportManager;

class ServerMB {
 public:
    ServerMB(std::string service_name);

    ~ServerMB();

    int32_t run(uint32_t trans_type, const std::string& ip_address, uint32_t threadPoolSize, bool discovery,
                const std::string& remote_address, uint32_t discovery_trans_type);

    void stop();

    int32_t add_server(RpcServerBase* srv);

    void remove_server(RpcServerBase* srv);

    void service_entry(char* header_buffer, uint32_t conn_id, uint32_t req_id, const std::string& session_id);

    void service_entry(char* buffer, uint32_t body_len, uint32_t conn_id, uint32_t req_id,
                       const std::string& session_id);

    int32_t service_exit(vbsutil::ecdr::Cdr& scdr, request_handler& req_handler, int32_t ret_val, int8_t end_flag,
                         int8_t error_flag);

    int32_t event_exit(vbsutil::ecdr::Cdr& scdr, request_handler& req_handler, uint32_t event_length);

    void disconnection_handle(uint32_t conn_id, const std::string& session_id);

 private:
    int32_t enable_discovery(bool discovery, const std::string& remote_address, uint32_t discovery_trans_type);

    void stop_discovery();

    int32_t register_server(RpcServerBase* srv);

    void unregister_server(RpcServerBase* srv);

    void discovery_handle();

    void request_handle(vbsutil::ecdr::Cdr& dcdr, uint32_t conn_id, request_handler& req_handler);

    void error_handle(request_handler& req_handler, int32_t rpc_errno, std::string interface_name,
                      std::string operation_name);

    void offline_handle(vbsutil::ecdr::Cdr& dcdr, uint32_t conn_id);

    int32_t heartbeat_exit(request_handler& req_handler);

 public:
    std::mutex MB_mutex;
    std::condition_variable MB_cv;
    std::string service_name;
    RpcServerTransportManager* transport_manager;
    std::unordered_map<std::string, RpcServerBase*> srv_table;
    RpcDiscoveryProxy* m_discovery_proxy;
    RpcScheduler* m_scheduler;
};

}  // namespace server
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_SERVER_SERVERMB_H_
