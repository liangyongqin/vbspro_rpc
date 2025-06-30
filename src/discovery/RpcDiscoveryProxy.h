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

#ifndef INCLUDE_RPC_DISCOVERY_PROXY_H_
#define INCLUDE_RPC_DISCOVERY_PROXY_H_

#include <cstdint>
#include <unordered_map>
#include <mutex>
#include <ecdr/Cdr.h>
#include <discovery/RpcDiscoveryMessages.h>
#include "RpcDiscoveryTypes.h"

namespace vbs {
namespace rpc {

namespace transport {
class DiscoveryTransport;
}

using discovery_callback = std::function<void(RpcDiscoveryType type, RpcDiscoveryMessageType* info)>;

class RpcDiscoveryProxy {
 public:
    RpcDiscoveryProxy();

    virtual ~RpcDiscoveryProxy();

    int32_t run(TransportType type = TransportType::UDS, const std::string& remote_address = "");

    void stop();

    //TODO,FIXME: notify server if this operation failed? May be just print log is enough
    int32_t register_service(RpcOfferMessage* offer_info);

    int32_t unregister_service(RpcStopOfferMessage* stop_offer_info);

    int32_t find_service(RpcFindMessage* find_info, discovery_callback func);

    int32_t send_heartbeat(RpcHeartbeatMessage* heartbeat_info);

    bool is_available();

 private:
    int32_t set_UDSTransport();

    int32_t set_RTPSTransport();

    void remove_AllTransport();

    void discovery_entry(char* buffer, uint32_t length, AddressInfo address_info);

    void handle_offer(vbsutil::ecdr::Cdr& dcdr);

    void handle_fail(vbsutil::ecdr::Cdr& dcdr);

    int32_t send_message(vbsutil::ecdr::Cdr& scdr, RpcDiscoveryType type);

 private:
    uint32_t m_use_count;
    std::string m_local_address;
    std::string m_remote_address;
    std::mutex m_cb_table_mutex;
    std::mutex m_mutex;
    transport::DiscoveryTransport* m_transport;
    std::unordered_map<std::string, discovery_callback> m_cb_table;
};

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_DISCOVERY_PROXY_H_
