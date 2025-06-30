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

#ifndef INCLUDE_RPC_DISCOVERY_MESSAGES_H_
#define INCLUDE_RPC_DISCOVERY_MESSAGES_H_

#include <cstdint>
#include <string>
#include <vector>
#include <ecdr/Cdr.h>
#include "../rpc_dll.h"

namespace vbs {
namespace rpc {

#define RPC_MSG_REGISTER_SERVICE 21
#define RPC_MSG_UNREGISTER_SERVICE 22
#define RPC_MSG_FIND_SERVICE 23
#define RPC_MSG_OFFER_SERVICE 24
#define RPC_MSG_STOP_OFFER_SERVICE 25

class RpcDiscoveryMessageType {
 public:
    RpcDiscoveryMessageType() {}

    virtual ~RpcDiscoveryMessageType() {}

    virtual void serialize(vbsutil::ecdr::Cdr& cdr) = 0;

    virtual void deserialize(vbsutil::ecdr::Cdr& cdr) = 0;
};

class RpcFindMessage : public RpcDiscoveryMessageType {
 public:
    RpcFindMessage();

    RpcFindMessage(std::string interface_name);

    virtual ~RpcFindMessage();

    void serialize(vbsutil::ecdr::Cdr& cdr) override;

    void deserialize(vbsutil::ecdr::Cdr& cdr) override;

 public:
    std::string interface_name;
};

class RpcOfferMessage : public RpcDiscoveryMessageType {
 public:
    RpcOfferMessage();

    RpcOfferMessage(std::string interface_name, std::string service_name, uint32_t host_id, std::string ip,
                    uint32_t transport_type);

    virtual ~RpcOfferMessage();

    void serialize(vbsutil::ecdr::Cdr& cdr) override;

    void deserialize(vbsutil::ecdr::Cdr& cdr) override;

 public:
    std::string interface_name;
    std::string service_name;
    uint32_t host_id;
    std::string ip;
    uint32_t transport_type;
};

class RpcStopOfferMessage : public RpcDiscoveryMessageType {
 public:
    RpcStopOfferMessage();

    RpcStopOfferMessage(std::string interface_name);

    virtual ~RpcStopOfferMessage();

    void serialize(vbsutil::ecdr::Cdr& cdr) override;

    void deserialize(vbsutil::ecdr::Cdr& cdr) override;

 public:
    std::string interface_name;
};

class RpcHeartbeatMessage : public RpcDiscoveryMessageType {
 public:
    RpcHeartbeatMessage();

    RpcHeartbeatMessage(std::vector<std::string> interface_array);

    virtual ~RpcHeartbeatMessage();

    void serialize(vbsutil::ecdr::Cdr& cdr) override;

    void deserialize(vbsutil::ecdr::Cdr& cdr) override;

 public:
    std::vector<std::string> interface_array;
};

class RpcFailMessage : public RpcDiscoveryMessageType {
 public:
    RpcFailMessage();

    RpcFailMessage(std::string interface_name, int32_t rpc_errno);

    virtual ~RpcFailMessage();

    void serialize(vbsutil::ecdr::Cdr& cdr) override;

    void deserialize(vbsutil::ecdr::Cdr& cdr) override;

 public:
    std::string interface_name;
    int32_t rpc_errno;
};

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_DISCOVERY_MESSAGES_H_
