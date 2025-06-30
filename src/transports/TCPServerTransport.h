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

#ifndef INCLUDE_RPC_TRANSPORTS_TCPSERVERTRANSPORT_H_
#define INCLUDE_RPC_TRANSPORTS_TCPSERVERTRANSPORT_H_

#include <string>
#include <mutex>
#include <set>
#include "ServerTransport.h"

namespace vbs {
namespace rpc {
namespace transport {

class TCPSession;
class TCPTransportHandler;

class TCPServerTransport : public ServerTransport {
 public:
    TCPServerTransport(server::RpcServerTransportManager* manager, const std::string& ip_address,
                       uint32_t threadpool_size);

    virtual ~TCPServerTransport();

    int32_t run() override;

    void stop() override;

    int32_t sync_send(void* data, size_t dataLength, Session* session) override;

    int32_t sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead, Session* session) override;

    int32_t async_send(void* data, size_t dataLength, Session* session) override;

    std::string& ip_address();

 private:
    void start_accept();

    void start_recv(std::string remote_address, TCPSession* tcp_session);

 private:
    uint32_t m_conn_cnt;
    std::string m_ip_address;
    std::mutex m_mutex;
    std::set<TCPSession*> m_session_set;
    TCPSession* m_accepting_session;
    TCPTransportHandler* m_handler;
};

}  // namespace transport
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_TRANSPORTS_TCPSERVERTRANSPORT_H_
