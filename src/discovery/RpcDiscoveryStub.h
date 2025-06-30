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

#ifndef INCLUDE_RPC_DISCOVERY_STUB_H_
#define INCLUDE_RPC_DISCOVERY_STUB_H_

#include <cstdint>
#include <mutex>
#include <unordered_map>
#include <ecdr/Cdr.h>
#include <discovery/RpcDiscoveryInterfaces.h>
#include <discovery/RpcDiscoveryMessages.h>
#include "RpcDiscoveryTypes.h"

namespace vbs {
namespace rpc {

namespace transport {
class UDSDiscoveryTransport;
class RTPSDiscoveryTransport;
}  // namespace transport

class RpcScheduler;

#define RPC_HEALTH_CHECK_TIME_INTERVAL 10000

enum class RpcHealthStatus : int8_t { HEALTHY = 0, UNHEALTHY, DIED };

class RpcDiscoveryStub {
 public:
    RpcDiscoveryStub();

    virtual ~RpcDiscoveryStub();

    int32_t run(find_callback find_func, offer_callback offer_func, stop_offer_callback stop_offer_func,
                const std::string& local_address = "");

    void stop();

    int32_t update_service(RpcOfferMessage* offer_info);

 private:
    int32_t set_UDSTransport();

    int32_t set_RTPSTransport();

    void remove_AllTransport();

    void discovery_entry(char* buffer, uint32_t length, AddressInfo address_info);

    void handle_find(vbsutil::ecdr::Cdr& dcdr, AddressInfo& address_info);

    void handle_register(vbsutil::ecdr::Cdr& dcdr);

    void handle_unregister(vbsutil::ecdr::Cdr& dcdr);

    void handle_heartbeat(vbsutil::ecdr::Cdr& dcdr);

    int32_t handle_fail(RpcFailMessage* fail_info, AddressInfo& address_info);

    int32_t offer_service(RpcOfferMessage* offer_info, AddressInfo& address_info);

    //reserved
    int32_t stop_offer_service(RpcStopOfferMessage* stop_offer_info, AddressInfo& address_info);

    int32_t send_message(vbsutil::ecdr::Cdr& scdr, RpcDiscoveryType type, AddressInfo& address_info);

    void check_health();

 private:
    std::string m_local_address;
    find_callback m_find_cb;
    offer_callback m_offer_cb;
    stop_offer_callback m_stop_offer_cb;
#if !defined(_WIN32)
    transport::UDSDiscoveryTransport* m_uds_transport;
#endif
    transport::RTPSDiscoveryTransport* m_rtps_transport;
    RpcScheduler* m_scheduler;
    std::mutex m_listening_mutex;
    std::unordered_map<std::string, AddressInfo> m_listening_table;
    std::mutex m_health_mutex;
    std::unordered_map<std::string, RpcHealthStatus> m_health_table;
};

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_DISCOVERY_STUB_H_
