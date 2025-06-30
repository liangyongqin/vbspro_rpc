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

struct RpcDiscovery {
    bool enable;
    uint32_t transport_type;
    std::string remote_address;
};

struct RpcService {
    std::string profile_name;
    uint32_t transport_type;
    std::string ip;
    uint32_t threadpool_size;
    std::string service_name;
    RpcDiscovery discovery;
};

struct RpcServer {
    std::string profile_name;
    std::string rpc_service;
    std::string interface_name;
    uint32_t event_depth;
};

struct RpcServiceProxy {
    std::string profile_name;
    TransportType transport_type;
    std::string server_ip;
    std::string service_proxy_name;
    RpcDiscovery discovery;
};

struct RpcClient {
    std::string profile_name;
    std::string rpc_service_proxy;
    std::string interface_name;
};

using namespace tinyxml2;

class RpcXMLParser {
 public:
    RpcXMLParser(std::string xmlpath);

    ~RpcXMLParser();

    int32_t RpcXML_Init_Client(const std::string profile_name);

    uint32_t RpcXML_Client_get_transport();

    std::string RpcXML_Client_get_serverip();

    std::string RpcXML_Client_get_proxy();

    std::string RpcXML_Client_get_class();

    bool RpcXML_Proxy_get_discovery();

    int32_t RpcXML_Init_Server(const std::string profile_name);

    uint32_t RpcXML_Proxy_get_discovery_transport();

    std::string RpcXML_Proxy_get_remote_address();

    bool RpcXML_Server_get_discovery();

    uint32_t RpcXML_Server_get_discovery_transport();

    std::string RpcXML_Server_get_remote_address();

    uint32_t RpcXML_Server_get_transport();

    std::string RpcXML_Server_get_ip();

    uint32_t RpcXML_Server_get_threadpool_size();

    std::string RpcXML_Server_get_service();

    std::string RpcXML_Server_get_class();

    uint32_t RpcXML_Server_get_event_depth();

 private:
    XMLElement* parseRootElement(XMLDocument* doc, const char* name);

    bool parseRpcService(XMLDocument* doc, const char* profileName);

    bool parseRpcServer(XMLDocument* doc, const char* profileName);

    bool parseRpcServiceProxy(XMLDocument* doc, const char* profileName);

    bool parseRpcClient(XMLDocument* doc, const char* profileName);

    bool parseRpcLogLevel(XMLDocument* doc);

    bool parseRpcDiscovery(XMLElement* element, RpcDiscovery& discovery);

 private:
    bool m_loadfile;
    bool m_setlog;
    RpcService rpcService;
    RpcServer rpcServer;
    RpcServiceProxy rpcServiceProxy;
    RpcClient rpcClient;
    XMLDocument* doc;
};

}  // namespace rpcxml
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_TRANSPORTS_RPCXMLPARSER_H_
