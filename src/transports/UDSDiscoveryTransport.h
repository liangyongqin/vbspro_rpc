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

#ifndef INCLUDE_RPC_TRANSPORTS_UDSDISCOVERYTRANSPORT_H_
#define INCLUDE_RPC_TRANSPORTS_UDSDISCOVERYTRANSPORT_H_

#include <cstdint>
#include <thread>
#include <mutex>
#include <utils/Messages.h>
#include "DiscoveryTransport.h"

namespace vbs {

namespace transport {
class ReceiverResource;
class TransportFactory;
struct UDSDgramTransportDescriptor;
}  // namespace transport

namespace rpc {
namespace transport {

class UDSDgramMessageReceiver;

class UDSDiscoveryTransport : public DiscoveryTransport {
    friend class UDSDgramMessageReceiver;

 public:
    UDSDiscoveryTransport(std::string name);

    virtual ~UDSDiscoveryTransport() override;

    virtual int32_t run(recv_callback cb) override;

    virtual void stop() override;

    virtual int32_t send(void* data, size_t dataLength, const std::string& remote_address) override;

    virtual bool is_available() override;

 private:
    UDSDgramMessageReceiver* m_message_receiver;
    vbs::transport::UDSDgramTransportDescriptor* m_descriptor;
    std::shared_ptr<vbs::transport::ReceiverResource> m_receiver_resource;
    std::shared_ptr<vbs::transport::TransportFactory> m_transportFactory;
};

}  // namespace transport
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_TRANSPORTS_UDSDISCOVERYTRANSPORT_H_
