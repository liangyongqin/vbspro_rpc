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

#ifndef INCLUDE_RPC_TRANSPORTS_RPCXMLPARSER_H_
#define INCLUDE_RPC_TRANSPORTS_RPCXMLPARSER_H_

#include "../utils/RpcLog.h"
#include "../utils/RpcReturnCode.hpp"
#include "../utils/Messages.h"
#include "../utils/Utilities.h"

// Forward declaration of tinyxml2::XMLDocument
namespace tinyxml2 {
class XMLDocument;
class XMLElement;
}  // namespace tinyxml2

namespace vbs {
namespace rpc {
namespace rpcxml {

struct RpcDiscoveryConfig {
    bool enable;
    uint32_t transport_type;
    std::string remote_address;
};

struct RpcServiceConfig {
    std::string profile_name;
    uint32_t transport_type;
    std::string ip;
    uint32_t threadpool_size;
    std::string service_name;
    RpcDiscoveryConfig discovery;
};

struct RpcServerConfig {
    std::string profile_name;
    std::string rpc_service;
    std::string interface_name;
    uint32_t event_depth;
};

struct RpcHeartbeatConfig {
    int32_t interval;
    int32_t threshold_count;
};

struct RpcServiceProxyConfig {
    std::string profile_name;
    TransportType transport_type;
    std::string server_ip;
    std::string service_proxy_name;
    RpcDiscoveryConfig discovery;
    RpcHeartbeatConfig heartbeat;
};

struct RpcClientConfig {
    std::string profile_name;
    std::string rpc_service_proxy;
    std::string interface_name;
};

using namespace tinyxml2;

class RpcXMLParser {
 public:
    RpcXMLParser(std::string xmlpath);

    ~RpcXMLParser();

    // client init
    int32_t RpcXML_Init_Client(const std::string profile_name);

    // proxy
    uint32_t RpcXML_Client_get_transport();

    std::string RpcXML_Client_get_serverip();

    std::string RpcXML_Client_get_proxy();

    // proxy discovery
    bool RpcXML_Client_get_discovery_enable();

    uint32_t RpcXML_Client_get_discovery_transport();

    std::string RpcXML_Client_get_discovery_remote_address();

    // proxy heartbeat
    int32_t RpcXML_Client_get_heartbeat_interval();

    int32_t RpcXML_Client_get_heartbeat_threshold_count();

    // client interface
    std::string RpcXML_Client_get_class();

    // server init
    int32_t RpcXML_Init_Server(const std::string profile_name);

    // service
    uint32_t RpcXML_Server_get_transport();

    std::string RpcXML_Server_get_ip();

    uint32_t RpcXML_Server_get_threadpool_size();

    std::string RpcXML_Server_get_service();

    uint32_t RpcXML_Server_get_event_depth();

    // service discovery
    bool RpcXML_Server_get_discovery_enable();

    uint32_t RpcXML_Server_get_discovery_transport();

    std::string RpcXML_Server_get_discovery_remote_address();

    // server interface
    std::string RpcXML_Server_get_class();

 private:
    XMLElement* parseRootElement(XMLDocument* doc, const char* name);

    bool parseRpcService(XMLDocument* doc, const char* profileName);

    bool parseRpcServer(XMLDocument* doc, const char* profileName);

    bool parseRpcServiceProxy(XMLDocument* doc, const char* profileName);

    bool parseRpcClient(XMLDocument* doc, const char* profileName);

    bool parseRpcLogLevel(XMLDocument* doc);

    bool parseRpcDiscovery(XMLElement* element, RpcDiscoveryConfig& discovery);

    bool parseRpcHeartbeat(XMLElement* element, RpcHeartbeatConfig& heartbeat);

 private:
    bool m_loadfile;
    bool m_setlog;
    RpcServiceConfig rpcServiceConfig;
    RpcServerConfig rpcServerConfig;
    RpcServiceProxyConfig rpcServiceProxyConfig;
    RpcClientConfig rpcClientConfig;
    XMLDocument* doc;
};

}  // namespace rpcxml
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_TRANSPORTS_RPCXMLPARSER_H_
