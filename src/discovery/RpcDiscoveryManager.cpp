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

#include <utils/RpcLog.h>
#include <utils/RpcReturnCode.hpp>
#include <discovery/RpcDiscoveryManager.h>
#include "RpcDiscoveryStub.h"

namespace vbs {
namespace rpc {

RpcDiscoveryManager::RpcDiscoveryManager() : m_discovery_stub(nullptr) {}

RpcDiscoveryManager::~RpcDiscoveryManager() {}

int32_t RpcDiscoveryManager::run() {
    int32_t ret = 0;

    m_discovery_stub = new RpcDiscoveryStub();

    ret = m_discovery_stub->run(
        std::bind(&RpcDiscoveryManager::on_find, this, std::placeholders::_1, std::placeholders::_2),
        std::bind(&RpcDiscoveryManager::on_offer, this, std::placeholders::_1),
        std::bind(&RpcDiscoveryManager::on_stop_offer, this, std::placeholders::_1));
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ret, "run rpc discovery stub fail");
        return ret;
    }  // LCOV_EXCL_STOP

    return ReturnMessage::OK;
}

int32_t RpcDiscoveryManager::run(find_callback find_func, offer_callback offer_func,
                                 stop_offer_callback stop_offer_func, const std::string& remote_address) {
    int32_t ret = 0;

    if (find_func == nullptr || offer_func == nullptr || stop_offer_func == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    m_discovery_stub = new RpcDiscoveryStub();

    ret =
        m_discovery_stub->run(std::move(find_func), std::move(offer_func), std::move(stop_offer_func), remote_address);
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ret, "run rpc discovery stub fail");
        return ret;
    }  // LCOV_EXCL_STOP

    RpcLogInfo(RPC_DISCOVERY, "rpc discovery manager is running");

    return ReturnMessage::OK;
}

//TODO, FIXME, if this interface is called by main thread, use mutex!
int32_t RpcDiscoveryManager::update(RpcOfferMessage* offer_info) {
    int32_t ret = 0;

    if (offer_info == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    ret = m_discovery_stub->update_service(offer_info);
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        RpcLogError(RPC_DISCOVERY, ret, "update service fail");
        return ret;
    }  // LCOV_EXCL_STOP

    return ReturnMessage::OK;
}

void RpcDiscoveryManager::stop() {
    if (m_discovery_stub != nullptr) {
        m_discovery_stub->stop();
        delete m_discovery_stub;
        m_discovery_stub = nullptr;
    }
}

int32_t RpcDiscoveryManager::get_info(std::string interface_name, server_data& data) {
    if (m_service_database.count(interface_name) == 0) {
        RpcLogInfo(RPC_DISCOVERY, "can not find server data: " << interface_name);
        return ReturnMessage::ILLEGAL_OPERATION;
    }

    data = m_service_database[interface_name];

    return ReturnMessage::OK;
}

int32_t RpcDiscoveryManager::on_find(RpcFindMessage& find_info, RpcOfferMessage& offer_info) {
    if (m_service_database.count(find_info.interface_name) == 0) {
        RpcLogInfo(RPC_DISCOVERY, "can not find offer: " << find_info.interface_name);
        return -1;
    }

    server_data srv_data = m_service_database[find_info.interface_name];

    offer_info.interface_name = find_info.interface_name;
    offer_info.service_name = srv_data.service_name;
    offer_info.host_id = srv_data.host_id;
    offer_info.ip = srv_data.ip;
    offer_info.transport_type = srv_data.transport_type;

    RpcLogInfo(RPC_DISCOVERY, "find offer: " << find_info.interface_name);

    return 0;
}

int32_t RpcDiscoveryManager::on_offer(RpcOfferMessage& offer_info) {
    server_data srv_data;

    srv_data.service_name = offer_info.service_name;
    srv_data.host_id = offer_info.host_id;
    srv_data.ip = offer_info.ip;
    srv_data.transport_type = offer_info.transport_type;

    m_service_database[offer_info.interface_name] = std::move(srv_data);

    RpcLogInfo(RPC_DISCOVERY, "offer: " << offer_info.interface_name << " " << offer_info.service_name << " "
                                        << offer_info.host_id << " " << offer_info.ip << " "
                                        << (int)offer_info.transport_type);

    return 0;
}

int32_t RpcDiscoveryManager::on_stop_offer(RpcStopOfferMessage& stop_offer_info) {
    m_service_database.erase(stop_offer_info.interface_name);

    RpcLogInfo(RPC_DISCOVERY, "stop offer: " << stop_offer_info.interface_name);

    return 0;
}

}  // namespace rpc
}  // namespace vbs
