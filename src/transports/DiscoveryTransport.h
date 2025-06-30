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

#ifndef INCLUDE_RPC_TRANSPORTS_DISCOVERYTRANSPORT_H_
#define INCLUDE_RPC_TRANSPORTS_DISCOVERYTRANSPORT_H_

#include <cstdint>
#include <string>
#include <utils/Utilities.h>
#include "../discovery/RpcDiscoveryTypes.h"

namespace vbs {
namespace rpc {
namespace transport {

using recv_callback = std::function<void(char* buffer, uint32_t length, AddressInfo info)>;

class DiscoveryTransport {
 public:
    DiscoveryTransport(std::string name) : m_name(std::move(name)), m_transport_type(TransportType::UDS) {}

    virtual ~DiscoveryTransport() {}

    virtual int32_t run(recv_callback cb) = 0;

    virtual void stop() = 0;

    virtual int32_t send(void* data, size_t dataLength, const std::string& remote_address) = 0;

    virtual bool is_available() = 0;

 protected:
    std::string m_name;
    recv_callback m_cb;
    TransportType m_transport_type;
};

}  // namespace transport
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_TRANSPORTS_DISCOVERYTRANSPORT_H_
