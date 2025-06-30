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

#include <discovery/RpcDiscoveryMessages.h>
#include <utils/RpcLog.h>
namespace vbs {
namespace rpc {

RpcFindMessage::RpcFindMessage() {}

RpcFindMessage::RpcFindMessage(std::string interface_name) : interface_name(std::move(interface_name)) {}

RpcFindMessage::~RpcFindMessage() {}

void RpcFindMessage::serialize(vbsutil::ecdr::Cdr& cdr) {
    cdr << interface_name;
}

void RpcFindMessage::deserialize(vbsutil::ecdr::Cdr& cdr) {
    cdr >> interface_name;
}

RpcOfferMessage::RpcOfferMessage() : host_id(0), transport_type(0) {}

RpcOfferMessage::RpcOfferMessage(std::string interface_name, std::string service_name, uint32_t host_id, std::string ip,
                                 uint32_t transport_type)
    : interface_name(std::move(interface_name)),
      service_name(std::move(service_name)),
      host_id(host_id),
      ip(std::move(ip)),
      transport_type(transport_type) {}

RpcOfferMessage::~RpcOfferMessage() {}

void RpcOfferMessage::serialize(vbsutil::ecdr::Cdr& cdr) {
    cdr << interface_name;
    cdr << service_name;
    cdr << host_id;
    cdr << ip;
    cdr << transport_type;
}

void RpcOfferMessage::deserialize(vbsutil::ecdr::Cdr& cdr) {
    cdr >> interface_name;
    cdr >> service_name;
    cdr >> host_id;
    cdr >> ip;
    cdr >> transport_type;
}

RpcStopOfferMessage::RpcStopOfferMessage() {}

RpcStopOfferMessage::RpcStopOfferMessage(std::string interface_name) : interface_name(std::move(interface_name)) {}

RpcStopOfferMessage::~RpcStopOfferMessage() {}

void RpcStopOfferMessage::serialize(vbsutil::ecdr::Cdr& cdr) {
    cdr << interface_name;
}

void RpcStopOfferMessage::deserialize(vbsutil::ecdr::Cdr& cdr) {
    cdr >> interface_name;
}

RpcHeartbeatMessage::RpcHeartbeatMessage() {}

RpcHeartbeatMessage::RpcHeartbeatMessage(std::vector<std::string> interface_array)
    : interface_array(std::move(interface_array)) {}

RpcHeartbeatMessage::~RpcHeartbeatMessage() {}

void RpcHeartbeatMessage::serialize(vbsutil::ecdr::Cdr& cdr) {
    cdr << static_cast<uint32_t>(interface_array.size());
    for (std::string interface_name : interface_array) {
        cdr << interface_name;
    }
}

void RpcHeartbeatMessage::deserialize(vbsutil::ecdr::Cdr& cdr) {
    uint32_t num = 0;
    std::string interface_name;

    cdr >> num;

    for (uint32_t i = 0; i < num; i++) {
        cdr >> interface_name;
        interface_array.emplace_back(interface_name);
    }
}

RpcFailMessage::RpcFailMessage() : rpc_errno(0) {}

RpcFailMessage::RpcFailMessage(std::string interface_name, int32_t rpc_errno)
    : interface_name(std::move(interface_name)), rpc_errno(rpc_errno) {}

RpcFailMessage::~RpcFailMessage() {}

void RpcFailMessage::serialize(vbsutil::ecdr::Cdr& cdr) {
    cdr << interface_name;
    cdr << rpc_errno;
}

void RpcFailMessage::deserialize(vbsutil::ecdr::Cdr& cdr) {
    cdr >> interface_name;
    cdr >> rpc_errno;
}

}  // namespace rpc
}  // namespace vbs
