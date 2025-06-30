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

#ifndef INCLUDE_RPC_DISCOVERY_MANAGER_H_
#define INCLUDE_RPC_DISCOVERY_MANAGER_H_

#include <cstdint>
#include <unordered_map>
#include "../rpc_dll.h"
#include "RpcDiscoveryMessages.h"
#include "RpcDiscoveryInterfaces.h"

namespace vbs {
namespace rpc {

struct server_data {
    std::string service_name;
    uint32_t host_id;
    std::string ip;
    uint32_t transport_type;
};

class RpcDiscoveryStub;

class RPC_DllAPI RpcDiscoveryManager {
 public:
    RpcDiscoveryManager();

    virtual ~RpcDiscoveryManager();

    int32_t run();

    int32_t run(find_callback find_func, offer_callback offer_func, stop_offer_callback stop_offer_func,
                const std::string& remote_address = "");

    int32_t update(RpcOfferMessage* offer_info);

    void stop();

    //for self use with out Dserver
    int32_t get_info(std::string interface_name, server_data& data);

 private:
    int32_t on_find(RpcFindMessage& find_info, RpcOfferMessage& offer_info);

    int32_t on_offer(RpcOfferMessage& offer_info);

    int32_t on_stop_offer(RpcStopOfferMessage& stop_offer_info);

 private:
    RpcDiscoveryStub* m_discovery_stub;
    std::unordered_map<std::string, server_data> m_service_database;
};

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_DISCOVERY_MANAGER_H_
