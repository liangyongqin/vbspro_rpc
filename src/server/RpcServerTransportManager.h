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

#ifndef INCLUDE_RPC_SERVER_TRANSPORT_MANAGER_H_
#define INCLUDE_RPC_SERVER_TRANSPORT_MANAGER_H_

#include <ecdr/Cdr.h>
#include <unordered_map>
#include <mutex>

namespace vbs {
namespace rpc {

namespace transport {
class Session;
class TCPServerTransport;
class LocalServerTransport;
class UTCPServerTransport;
class UDSServerTransport;
class RTPSServerTransport;
}  // namespace transport

namespace server {

class RpcServerThreadPool;
class ServerMB;

struct SessionInfo {
 public:
    SessionInfo() : session(nullptr), conn_id(0), req_cnt(0) {}

    SessionInfo(transport::Session* session, uint32_t conn_id, uint32_t req_cnt)
        : session(session), conn_id(conn_id), req_cnt(req_cnt) {}

 public:
    transport::Session* session;
    uint32_t conn_id;
    uint32_t req_cnt;
};

class RpcServerTransportManager {
 public:
    RpcServerTransportManager(ServerMB* MB);

    ~RpcServerTransportManager();

    int32_t run(uint32_t trans_type, const std::string& ip_address, uint32_t threadpool_size);

    void stop();

    int32_t sync_send(const std::string& session_id, void* data, size_t dataLength);

    int32_t sync_recv(const std::string& session_id, char* buffer, size_t bufferLength, size_t& dataToRead);

    int32_t async_send(const std::string& session_id, void* data, size_t dataLength);

    void on_connection_created(const std::string& session_id, transport::Session* session);

    void on_message_received(const std::string& session_id, const unsigned char* data, int32_t datalen);

    void on_connection_destroyed(const std::string& session_id, transport::Session*& session);

    void on_message_received(const std::string& session_id, char* header_buffer);

    void on_connection_destroyed(const std::string& session_id);

    uint32_t get_transport_type();

    std::string get_service_name();

    std::string get_ip_address();

 private:
    int32_t create_threadpool(uint32_t threadpool_size);

    void destroy_threadpool();

    int32_t set_TCPTransport(const std::string& ip_address, uint32_t threadpool_size);

    int32_t set_LocalTransport(const std::string& path, uint32_t threadpool_size);

    int32_t set_UTCPTransport(const std::string& ip_address);

    int32_t set_UDSTransport(const std::string& path);

    int32_t set_RTPSTransport(const std::string& name);

    void remove_AllTransport();

 private:
    uint32_t m_trans_type;
    uint32_t m_conn_cnt;
    std::mutex m_mutex;
    ServerMB* m_MB;
    RpcServerThreadPool* m_pool;
    transport::TCPServerTransport* m_tcp_transport;
    transport::LocalServerTransport* m_local_transport;
    transport::UTCPServerTransport* m_utcp_transport;
#if !defined(_WIN32)
    transport::UDSServerTransport* m_uds_transport;
#endif
    transport::RTPSServerTransport* m_rtps_transport;
    std::unordered_map<std::string, SessionInfo> m_session_map;  //session_id<->session
};

}  // namespace server
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_SERVER_TRANSPORT_MANAGER_H_
