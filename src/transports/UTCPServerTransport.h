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

#ifndef INCLUDE_RPC_TRANSPORTS_UTCPSERVERTRANSPORT_H_
#define INCLUDE_RPC_TRANSPORTS_UTCPSERVERTRANSPORT_H_

#include <string>
#include <mutex>
#include <unordered_set>
#include <memory>
#include "ServerTransport.h"

namespace vbs {
namespace transport {
class ReceiverResource;
class TransportFactory;
struct TCPv4TransportDescriptor;
}  // namespace transport

namespace rpc {

namespace transport {

class UTCPSession;
class UTCPMessageReceiver;

class UTCPServerTransport : public ServerTransport {
    friend class UTCPSession;
    friend class UTCPMessageReceiver;

 public:
    UTCPServerTransport(server::RpcServerTransportManager* manager, const std::string& ip_address);

    virtual ~UTCPServerTransport();

    int32_t run() override;

    void stop() override;

    int32_t sync_send(void* data, size_t dataLength, Session* session) override;

    int32_t sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead, Session* session) override;

    int32_t async_send(void* data, size_t dataLength, Session* session) override;

    std::string& ip_address();

 private:
    std::mutex m_mutex;
    std::string m_name;
    std::string m_ip_address;
    std::unordered_set<UTCPSession*> m_session_set;
    UTCPMessageReceiver* m_message_receiver;
    vbs::transport::TCPv4TransportDescriptor* m_descriptor;
    std::shared_ptr<vbs::transport::ReceiverResource> m_receiver_resource;
    std::shared_ptr<vbs::transport::TransportFactory> m_transportFactory;
};

}  // namespace transport
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_TRANSPORTS_TCPSERVERTRANSPORT_H_
