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

#ifndef INCLUDE_RPC_TRANSPORTS_RTPSDISCOVERYTRANSPORT_H_
#define INCLUDE_RPC_TRANSPORTS_RTPSDISCOVERYTRANSPORT_H_

#include <cstdint>
#include <thread>
#include <mutex>
#include <utils/Messages.h>
#include "DiscoveryTransport.h"

namespace vbs {
namespace rpc {
namespace transport {

class RTPSDiscoveryTransportManager;
class RTPSDiscoverySender;
class RTPSDiscoveryReceiver;

#define RPC_DISCOVERY_TOPIC_NAME_PREFIX "RpcDiscovery"

enum class RTPSTransportRole { REQUESTER, REPLIER };

class RTPSDiscoveryTransport : public DiscoveryTransport {
    friend class RTPSDiscoveryReceiverListener;
    friend class RTPSDiscoverySenderListener;

 public:
    RTPSDiscoveryTransport(std::string name, RTPSTransportRole type);

    virtual ~RTPSDiscoveryTransport() override;

    virtual int32_t run(recv_callback cb) override;

    virtual void stop() override;

    virtual int32_t send(void* data, size_t dataLength, const std::string& remote_address) override;

    virtual bool is_available() override;

 private:
    RTPSTransportRole m_type;
    RTPSDiscoveryTransportManager* m_rtps_manager;
    RTPSDiscoverySender* m_sender;
    RTPSDiscoveryReceiver* m_receiver;
};

}  // namespace transport
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_TRANSPORTS_RTPSDISCOVERYTRANSPORT_H_
