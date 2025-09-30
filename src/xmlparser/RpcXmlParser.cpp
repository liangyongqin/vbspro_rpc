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

#include <string>
#include <xmlparser/RpcXmlParser.h>
#include <utils/RpcLog.h>
#include <utils/RpcReturnCode.hpp>
#include "tinyxml2.h"

namespace vbs {
namespace rpc {
namespace rpcxml {

using namespace tinyxml2;

std::string RpcXMLErrorToString(tinyxml2::XMLError error) {
    using namespace tinyxml2;
    switch (error) {
        case XML_SUCCESS:
            return "XML_SUCCESS";
        case XML_NO_ATTRIBUTE:
            return "XML_NO_ATTRIBUTE";
        case XML_WRONG_ATTRIBUTE_TYPE:
            return "XML_WRONG_ATTRIBUTE_TYPE";
        case XML_ERROR_FILE_NOT_FOUND:
            return "XML_ERROR_FILE_NOT_FOUND";
        case XML_ERROR_FILE_COULD_NOT_BE_OPENED:
            return "XML_ERROR_FILE_COULD_NOT_BE_OPENED";
        case XML_ERROR_FILE_READ_ERROR:
            return "XML_ERROR_FILE_READ_ERROR";
        case XML_ERROR_PARSING_ELEMENT:
            return "XML_ERROR_PARSING_ELEMENT";
        case XML_ERROR_PARSING_ATTRIBUTE:
            return "XML_ERROR_PARSING_ATTRIBUTE";
        case XML_ERROR_PARSING_TEXT:
            return "XML_ERROR_PARSING_TEXT";
        case XML_ERROR_PARSING_CDATA:
            return "XML_ERROR_PARSING_CDATA";
        case XML_ERROR_PARSING_COMMENT:
            return "XML_ERROR_PARSING_COMMENT";
        case XML_ERROR_PARSING_DECLARATION:
            return "XML_ERROR_PARSING_DECLARATION";
        case XML_ERROR_PARSING_UNKNOWN:
            return "XML_ERROR_PARSING_UNKNOWN";
        case XML_ERROR_EMPTY_DOCUMENT:
            return "XML_ERROR_EMPTY_DOCUMENT";
        case XML_ERROR_MISMATCHED_ELEMENT:
            return "XML_ERROR_MISMATCHED_ELEMENT";
        case XML_ERROR_PARSING:
            return "XML_ERROR_PARSING";
        case XML_CAN_NOT_CONVERT_TEXT:
            return "XML_CAN_NOT_CONVERT_TEXT";
        case XML_NO_TEXT_NODE:
            return "XML_NO_TEXT_NODE";
        case XML_ELEMENT_DEPTH_EXCEEDED:
            return "XML_ELEMENT_DEPTH_EXCEEDED";
        default:
            return "UNKNOWN_XML_ERROR";
    }
}

RpcXMLParser::RpcXMLParser(std::string xmlpath) : m_loadfile(false), m_setlog(false), doc(nullptr) {
    bool parseRpcLogLevel_OK = false;
    tinyxml2::XMLError ret = XMLError::XML_SUCCESS;

    doc = new tinyxml2::XMLDocument;

    ret = doc->LoadFile(xmlpath.c_str());
    if (ret != XMLError::XML_SUCCESS) {
        RpcLogError(RPC_XML, ReturnMessage::XML_ERROR,
                    "Failed to load profile file: " << xmlpath << ", error code: " << RpcXMLErrorToString(ret));
        delete doc;
        doc = nullptr;
        return;
    }

    parseRpcLogLevel_OK = parseRpcLogLevel(doc);
    if (!parseRpcLogLevel_OK) {
        RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "parse RPC Log Level fail");
        delete doc;
        doc = nullptr;
        return;
    }

    m_loadfile = true;

    RpcLogInfo(RPC_XML, "Success to load profile file: " << xmlpath);
}

RpcXMLParser::~RpcXMLParser() {
    if (doc != nullptr) {
        delete doc;
    }
}

int32_t RpcXMLParser::RpcXML_Init_Client(const std::string profile_name) {
    bool parseRpcClient_OK = false;
    bool parseRpcServiceProxy_OK = false;

    if (m_loadfile == false) {
        return vbs::rpc::ReturnMessage::XML_ERROR;
    }

    parseRpcClient_OK = parseRpcClient(doc, profile_name.c_str());
    if (!parseRpcClient_OK) {
        RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "parse RPC Client fail");
        return vbs::rpc::ReturnMessage::XML_ERROR;
    }

    parseRpcServiceProxy_OK = parseRpcServiceProxy(doc, rpcClientConfig.rpc_service_proxy.c_str());
    if (!parseRpcServiceProxy_OK) {
        RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "parse RPC Service Proxy fail");
        return vbs::rpc::ReturnMessage::XML_ERROR;
    }

    return vbs::rpc::ReturnMessage::OK;
}

uint32_t RpcXMLParser::RpcXML_Client_get_transport() {
    return rpcServiceProxyConfig.transport_type;
}

std::string RpcXMLParser::RpcXML_Client_get_serverip() {
    return rpcServiceProxyConfig.server_ip;
}

std::string RpcXMLParser::RpcXML_Client_get_proxy() {
    return rpcServiceProxyConfig.service_proxy_name;
}

std::string RpcXMLParser::RpcXML_Client_get_class() {
    return rpcClientConfig.interface_name;
}

bool RpcXMLParser::RpcXML_Client_get_discovery_enable() {
    return rpcServiceProxyConfig.discovery.enable;
}

uint32_t RpcXMLParser::RpcXML_Client_get_discovery_transport() {
    return rpcServiceProxyConfig.discovery.transport_type;
}

std::string RpcXMLParser::RpcXML_Client_get_discovery_remote_address() {
    return rpcServiceProxyConfig.discovery.remote_address;
}

int32_t RpcXMLParser::RpcXML_Client_get_heartbeat_interval() {
    return rpcServiceProxyConfig.heartbeat.interval;
}

int32_t RpcXMLParser::RpcXML_Client_get_heartbeat_threshold_count() {
    return rpcServiceProxyConfig.heartbeat.threshold_count;
}

int32_t RpcXMLParser::RpcXML_Init_Server(const std::string profile_name) {
    bool parseRpcServer_OK = false;
    bool parseRpcService_OK = false;

    if (m_loadfile == false) {
        return vbs::rpc::ReturnMessage::XML_ERROR;
    }

    parseRpcServer_OK = parseRpcServer(doc, profile_name.c_str());
    if (!parseRpcServer_OK) {
        RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "parse RPC Server fail");
        return vbs::rpc::ReturnMessage::XML_ERROR;
    }

    parseRpcService_OK = parseRpcService(doc, rpcServerConfig.rpc_service.c_str());
    if (!parseRpcService_OK) {
        RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "parse RPC Service fail");
        return vbs::rpc::ReturnMessage::XML_ERROR;
    }

    return vbs::rpc::ReturnMessage::OK;
}

bool RpcXMLParser::RpcXML_Server_get_discovery_enable() {
    return rpcServiceConfig.discovery.enable;
}

uint32_t RpcXMLParser::RpcXML_Server_get_discovery_transport() {
    return rpcServiceConfig.discovery.transport_type;
}

std::string RpcXMLParser::RpcXML_Server_get_discovery_remote_address() {
    return rpcServiceConfig.discovery.remote_address;
}

uint32_t RpcXMLParser::RpcXML_Server_get_transport() {
    return rpcServiceConfig.transport_type;
}

std::string RpcXMLParser::RpcXML_Server_get_ip() {
    return rpcServiceConfig.ip;
}

uint32_t RpcXMLParser::RpcXML_Server_get_threadpool_size() {
    return rpcServiceConfig.threadpool_size;
}

std::string RpcXMLParser::RpcXML_Server_get_service() {
    return rpcServiceConfig.service_name;
}

std::string RpcXMLParser::RpcXML_Server_get_class() {
    return rpcServerConfig.interface_name;
}

uint32_t RpcXMLParser::RpcXML_Server_get_event_depth() {
    return rpcServerConfig.event_depth;
}

// Internal interfaces

XMLElement* RpcXMLParser::parseRootElement(XMLDocument* doc, const char* name) {
    XMLElement* rpcRootElement = nullptr;
    XMLElement* rpcElement = nullptr;

    rpcRootElement = doc->FirstChildElement("profiles");  //for AD version
    if (rpcRootElement != nullptr) {                      //profiles exists
        // <profiles><dds><rpc_XXX>
        rpcElement = rpcRootElement->FirstChildElement("dds");
        if (rpcElement != nullptr) {  //dds exists
            return rpcElement->FirstChildElement(name);
        }
        //dds not exists, not support
        return nullptr;
    }
    //profiles not exists
    rpcRootElement = doc->FirstChildElement("vbs");
    if (rpcRootElement != nullptr) {  //vbs exists
        // <vbs><rpc><rpc_XXX>
        rpcElement = rpcRootElement->FirstChildElement("rpc");
        if (rpcElement != nullptr) {  //rpc exists
            return rpcElement->FirstChildElement(name);
        }
        // rpc not exists, not support
        return nullptr;
    }
    //profiles/vbs not exists
    rpcRootElement = doc->FirstChildElement("dds");
    if (rpcRootElement != nullptr) {  //rpc exists
        // <dds><rpc><rpc_XXX>
        rpcElement = rpcRootElement->FirstChildElement("rpc");
        if (rpcElement != nullptr) {  //rpc exists
            return rpcElement->FirstChildElement(name);
        }
        // rpc not exists, not support
        return nullptr;
    }
    //profiles/vbs/dds not exists
    rpcRootElement = doc->FirstChildElement("rpc");
    if (rpcRootElement != nullptr) {  //rpc exists
        // <rpc><rpc_XXX>
        return rpcRootElement->FirstChildElement(name);
    }

    //profiles/vbs/dds/rpc not exists, not support
    return nullptr;
}

/*
 *<discovery>
 *  <enable>True</enable>
 *  <transport>UDS/RTPS</transport>
 *  <remote_address>/tmp/RpcManager</remote_address>
 *</discovery>
 */
bool RpcXMLParser::parseRpcDiscovery(XMLElement* element, RpcDiscoveryConfig& discovery) {
    XMLElement* rpcDiscoveryElement = nullptr;

    rpcDiscoveryElement = element->FirstChildElement("enable");
    if (rpcDiscoveryElement == nullptr || rpcDiscoveryElement->GetText() == nullptr) {
        RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"discovery enable\" in XML");
        return false;
    } else {
        std::string enable_type = rpcDiscoveryElement->GetText();
        if (enable_type == "True" || enable_type == "true" || enable_type == "TRUE") {
            discovery.enable = true;
        } else if (enable_type == "False" || enable_type == "false" || enable_type == "FALSE") {
            discovery.enable = false;
        } else {
            RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "invalid discovery enable type in XML: True/False");
            return false;
        }
    }

    if (discovery.enable == false) {
        return true;
    }

    rpcDiscoveryElement = element->FirstChildElement("transport");
    if (rpcDiscoveryElement == nullptr || rpcDiscoveryElement->GetText() == nullptr) {
        discovery.transport_type = TransportType::UDS;
    } else {
        std::string trans_type = rpcDiscoveryElement->GetText();
        if (trans_type == "UDS" || trans_type == "Uds" || trans_type == "uds") {
            discovery.transport_type = TransportType::UDS;
        } else if (trans_type == "RTPS" || trans_type == "rtps") {
            discovery.transport_type = TransportType::RTPS;
        } else {
            RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "invalid discovery transport in XML: UDS/RTPS");
            return false;
        }
    }

    rpcDiscoveryElement = element->FirstChildElement("remote_address");
    if (rpcDiscoveryElement == nullptr || rpcDiscoveryElement->GetText() == nullptr) {
        discovery.remote_address = "";
    } else {
        discovery.remote_address = rpcDiscoveryElement->GetText();
    }

    return true;
}

bool RpcXMLParser::parseRpcService(XMLDocument* doc, const char* profileName) {
    XMLElement* rpcServiceElement = nullptr;
    XMLElement* rpcServiceChildElement = nullptr;

    rpcServiceElement = parseRootElement(doc, "rpc_service");
    if (rpcServiceElement == nullptr) {
        RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"rpc_service\" in XML");
        return false;
    }

    while (rpcServiceElement) {
        const char* currentProfileName = rpcServiceElement->Attribute("profile_name");
        if (currentProfileName == nullptr || std::string(currentProfileName) != profileName) {
            rpcServiceElement = rpcServiceElement->NextSiblingElement("rpc_service");
            continue;
        }

        rpcServiceConfig.profile_name = currentProfileName;

        // discovery type
        rpcServiceChildElement = rpcServiceElement->FirstChildElement("discovery");
        if (rpcServiceChildElement == nullptr) {
            rpcServiceConfig.discovery.enable = false;
            rpcServiceConfig.discovery.remote_address = "";
        } else {
            if (parseRpcDiscovery(rpcServiceChildElement, rpcServiceConfig.discovery) == false) {
                return false;
            }
        }

        // transport type
        rpcServiceConfig.transport_type = TransportType::NONE;
        rpcServiceChildElement = rpcServiceElement->FirstChildElement("transport");
        if (rpcServiceChildElement == nullptr || rpcServiceChildElement->GetText() == nullptr) {
            rpcServiceConfig.transport_type |= TransportType::TCP;
        } else {
            std::string trans_type = rpcServiceChildElement->GetText();
            if (trans_type.find("UTCP") != std::string::npos || trans_type.find("utcp") != std::string::npos ||
                trans_type.find("UTcp") != std::string::npos) {
                rpcServiceConfig.transport_type |= TransportType::UTCP;
            } else if (trans_type.find("TCP") != std::string::npos || trans_type.find("tcp") != std::string::npos ||
                       trans_type.find("Tcp") != std::string::npos) {
                rpcServiceConfig.transport_type |= TransportType::TCP;
            }
            if (trans_type.find("UDS") != std::string::npos || trans_type.find("uds") != std::string::npos ||
                trans_type.find("Uds") != std::string::npos) {
                rpcServiceConfig.transport_type |= TransportType::UDS;
            } else if (trans_type.find("Local") != std::string::npos || trans_type.find("LOCAL") != std::string::npos ||
                       trans_type.find("local") != std::string::npos) {
                rpcServiceConfig.transport_type |= TransportType::LOCAL;
            }
            if (trans_type.find("RTPS") != std::string::npos || trans_type.find("rtps") != std::string::npos) {
                rpcServiceConfig.transport_type |= TransportType::RTPS;
            }
            if (rpcServiceConfig.transport_type == TransportType::NONE) {
                RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "invalid transport in XML: TCP/UTCP/Local/UDS/RTPS");
                return false;
            }
        }

        // ip
        if ((rpcServiceConfig.transport_type & TransportType::TCP) ||
            (rpcServiceConfig.transport_type & TransportType::UTCP)) {
            rpcServiceChildElement = rpcServiceElement->FirstChildElement("ip");
            if (rpcServiceChildElement == nullptr || rpcServiceChildElement->GetText() == nullptr) {
                RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"ip\" in XML");
                return false;
            } else {
                rpcServiceConfig.ip = rpcServiceChildElement->GetText();
            }
        }

        // threadpool_size
        rpcServiceChildElement = rpcServiceElement->FirstChildElement("threadpool_size");
        if (rpcServiceChildElement == nullptr) {  // be compatible with "max_proxy"
            rpcServiceChildElement = rpcServiceElement->FirstChildElement("max_proxy");
        }
        if (rpcServiceChildElement == nullptr) {  //be compatible with "max_client"
            rpcServiceChildElement = rpcServiceElement->FirstChildElement("max_client");
        }
        if (rpcServiceChildElement == nullptr || rpcServiceChildElement->GetText() == nullptr) {
            rpcServiceConfig.threadpool_size = 5;
        } else {
            std::string threadpool_size = rpcServiceChildElement->GetText();
            if (threadpool_size == "Max" || threadpool_size == "max" || threadpool_size == "MAX") {
                rpcServiceConfig.threadpool_size = 5;
                RpcLogWarning(RPC_XML, "set <threadpool_size> to max is not supported , just use 5 threads");
            } else {
                try {
                    rpcServiceConfig.threadpool_size = std::stoul(threadpool_size);
                } catch (const std::exception& e) {
                    RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "Invalid number format for threadpool_size");
                    return false;
                }
            }
        }

        // service_name
        rpcServiceChildElement = rpcServiceElement->FirstChildElement("service_name");
        if (rpcServiceChildElement == nullptr || rpcServiceChildElement->GetText() == nullptr) {
            RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"service_name\" in XML");
            return false;
        }
        rpcServiceConfig.service_name = rpcServiceChildElement->GetText();

        return true;
    }

    RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "can not find rpc_service: " << profileName);

    return false;
}

bool RpcXMLParser::parseRpcServer(XMLDocument* doc, const char* profileName) {
    XMLElement* rpcServerElement = nullptr;
    XMLElement* rpcServerChildElement = nullptr;

    rpcServerElement = parseRootElement(doc, "rpc_server");
    if (rpcServerElement == nullptr) {
        RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"rpc_server\" in XML");
        return false;
    }

    while (rpcServerElement) {
        const char* currentProfileName = rpcServerElement->Attribute("profile_name");
        if (currentProfileName == nullptr || std::string(currentProfileName) != profileName) {
            rpcServerElement = rpcServerElement->NextSiblingElement("rpc_server");
            continue;
        }

        rpcServerConfig.profile_name = currentProfileName;

        // be compatible with rpc_service(new) and serviceName(old)
        rpcServerChildElement = rpcServerElement->FirstChildElement("rpc_service");
        if (rpcServerChildElement == nullptr) {
            rpcServerChildElement = rpcServerElement->FirstChildElement("serviceName");
        }
        if (rpcServerChildElement == nullptr || rpcServerChildElement->GetText() == nullptr) {
            RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"rpc_service\" in XML");
            return false;
        }
        rpcServerConfig.rpc_service = rpcServerChildElement->GetText();

        // be compatible with interface_name(new) and className(old)
        rpcServerChildElement = rpcServerElement->FirstChildElement("interface_name");
        if (rpcServerChildElement == nullptr) {
            rpcServerChildElement = rpcServerElement->FirstChildElement("className");
        }
        if (rpcServerChildElement == nullptr || rpcServerChildElement->GetText() == nullptr) {
            RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"interface_name\" in XML");
            return false;
        }
        rpcServerConfig.interface_name = rpcServerChildElement->GetText();

        // event_depth
        rpcServerChildElement = rpcServerElement->FirstChildElement("event_depth");
        if (rpcServerChildElement == nullptr || rpcServerChildElement->GetText() == nullptr) {
            rpcServerConfig.event_depth = 0;
        } else {
            try {
                rpcServerConfig.event_depth = std::stoi(rpcServerChildElement->GetText());
            } catch (const std::exception& e) {
                RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "Invalid number format for event_depth");
                return false;
            }
        }

        return true;
    }

    RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "can not find rpc_server: " << profileName);

    return false;
}

/*
 *<heartbeat>
 *  <interval>10</interval>
 *  <threshold_count>3</threshold_count>
 *</heartbeat>
 */
bool RpcXMLParser::parseRpcHeartbeat(XMLElement* element, RpcHeartbeatConfig& heartbeat) {
    XMLElement* rpcHeartbeatElement = nullptr;

    rpcHeartbeatElement = element->FirstChildElement("interval");
    if (rpcHeartbeatElement == nullptr || rpcHeartbeatElement->GetText() == nullptr) {
        RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"heartbeat interval\" in XML");
        return false;
    } else {
        try {
            heartbeat.interval = std::stoi(rpcHeartbeatElement->GetText());
        } catch (const std::exception& e) {
            RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "Invalid number format for heartbeat interval");
            return false;
        }
    }

    rpcHeartbeatElement = element->FirstChildElement("threshold_count");
    if (rpcHeartbeatElement == nullptr || rpcHeartbeatElement->GetText() == nullptr) {
        RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"heartbeat threshold_count\" in XML");
        return false;
    } else {
        try {
            heartbeat.threshold_count = std::stoi(rpcHeartbeatElement->GetText());
        } catch (const std::exception& e) {
            RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "Invalid number format for heartbeat threshold_count");
            return false;
        }
    }

    return true;
}

bool RpcXMLParser::parseRpcServiceProxy(XMLDocument* doc, const char* profileName) {
    XMLElement* rpcServiceProxyElement = nullptr;
    XMLElement* rpcServiceProxyChildElement = nullptr;

    rpcServiceProxyElement = parseRootElement(doc, "rpc_service_proxy");
    if (rpcServiceProxyElement == nullptr) {
        RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"rpc_service_proxy\" in XML");
        return false;
    }

    while (rpcServiceProxyElement) {
        const char* currentProfileName = rpcServiceProxyElement->Attribute("profile_name");
        if (currentProfileName == nullptr || std::string(currentProfileName) != profileName) {
            rpcServiceProxyElement = rpcServiceProxyElement->NextSiblingElement("rpc_service_proxy");
            continue;
        }

        rpcServiceProxyConfig.profile_name = currentProfileName;

        // heartbeat type
        rpcServiceProxyChildElement = rpcServiceProxyElement->FirstChildElement("heartbeat");
        if (rpcServiceProxyChildElement == nullptr) {
            rpcServiceProxyConfig.heartbeat.interval = 10;
            rpcServiceProxyConfig.heartbeat.threshold_count = 3;
        } else {
            if (parseRpcHeartbeat(rpcServiceProxyChildElement, rpcServiceProxyConfig.heartbeat) == false) {
                return false;
            }
        }

        // discovery type
        rpcServiceProxyChildElement = rpcServiceProxyElement->FirstChildElement("discovery");
        if (rpcServiceProxyChildElement == nullptr) {
            rpcServiceProxyConfig.discovery.enable = false;
            rpcServiceProxyConfig.discovery.remote_address = "";
        } else {
            if (parseRpcDiscovery(rpcServiceProxyChildElement, rpcServiceProxyConfig.discovery) == false) {
                return false;
            }
        }

        if (rpcServiceProxyConfig.discovery.enable == true) {
            return true;  // no need to parse transport/server_ip/proxy_name;
        }

        // transport type
        rpcServiceProxyConfig.transport_type = TransportType::NONE;
        rpcServiceProxyChildElement = rpcServiceProxyElement->FirstChildElement("transport");
        if (rpcServiceProxyChildElement == nullptr || rpcServiceProxyChildElement->GetText() == nullptr) {
            rpcServiceProxyConfig.transport_type = TransportType::TCP;
        } else {
            std::string trans_type = rpcServiceProxyChildElement->GetText();
            if (trans_type.find("|") != std::string::npos) {
                RpcLogError(RPC_XML, ReturnMessage::XML_ERROR,
                            "service proxy does not support multiple transport types");
                return false;
            }
            if (trans_type.find("UTCP") != std::string::npos || trans_type.find("utcp") != std::string::npos ||
                trans_type.find("UTcp") != std::string::npos) {
                rpcServiceProxyConfig.transport_type = TransportType::UTCP;
            } else if (trans_type.find("TCP") != std::string::npos || trans_type.find("tcp") != std::string::npos ||
                       trans_type.find("Tcp") != std::string::npos) {
                rpcServiceProxyConfig.transport_type = TransportType::TCP;
            } else if (trans_type.find("UDS") != std::string::npos || trans_type.find("uds") != std::string::npos ||
                       trans_type.find("Uds") != std::string::npos) {
                rpcServiceProxyConfig.transport_type = TransportType::UDS;
            } else if (trans_type.find("Local") != std::string::npos || trans_type.find("LOCAL") != std::string::npos ||
                       trans_type.find("local") != std::string::npos) {
                rpcServiceProxyConfig.transport_type = TransportType::LOCAL;
            } else if (trans_type.find("RTPS") != std::string::npos || trans_type.find("rtps") != std::string::npos) {
                rpcServiceProxyConfig.transport_type = TransportType::RTPS;
            }
            if (rpcServiceProxyConfig.transport_type == TransportType::NONE) {
                RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "invalid transport in XML: TCP/UTCP/Local/UDS/RTPS");
                return false;
            }
        }

        // server_ip
        if ((rpcServiceProxyConfig.transport_type & TransportType::TCP) ||
            (rpcServiceProxyConfig.transport_type & TransportType::UTCP)) {
            rpcServiceProxyChildElement = rpcServiceProxyElement->FirstChildElement("server_ip");
            if (rpcServiceProxyChildElement == nullptr || rpcServiceProxyChildElement->GetText() == nullptr) {
                RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"server_ip\" in XML");
                return false;
            } else {
                rpcServiceProxyConfig.server_ip = rpcServiceProxyChildElement->GetText();
            }
        }

        // be compatible with service_proxy(new) and proxy_name(old)
        rpcServiceProxyChildElement = rpcServiceProxyElement->FirstChildElement("service_proxy_name");
        if (rpcServiceProxyChildElement == nullptr) {
            rpcServiceProxyChildElement = rpcServiceProxyElement->FirstChildElement("proxy_name");
        }
        if (rpcServiceProxyChildElement == nullptr || rpcServiceProxyChildElement->GetText() == nullptr) {
            RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"service_proxy_name\" in XML");
            return false;
        }
        rpcServiceProxyConfig.service_proxy_name = rpcServiceProxyChildElement->GetText();

        return true;
    }

    RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "can not find rpc_service_proxy: " << profileName);

    return false;
}

bool RpcXMLParser::parseRpcClient(XMLDocument* doc, const char* profileName) {
    XMLElement* rpcClientElement = nullptr;
    XMLElement* rpcClientChildElement = nullptr;

    rpcClientElement = parseRootElement(doc, "rpc_client");
    if (rpcClientElement == nullptr) {
        RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"rpc_client\" in XML");
        return false;
    }

    while (rpcClientElement) {
        const char* currentProfileName = rpcClientElement->Attribute("profile_name");
        if (currentProfileName == nullptr || std::string(currentProfileName) != profileName) {
            rpcClientElement = rpcClientElement->NextSiblingElement("rpc_client");
            continue;
        }

        rpcClientConfig.profile_name = currentProfileName;

        // rpc_service_proxy
        rpcClientChildElement = rpcClientElement->FirstChildElement("rpc_service_proxy");
        if (rpcClientChildElement == nullptr || rpcClientChildElement->GetText() == nullptr) {
            RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"rpc_service_proxy\" in XML");
            return false;
        }
        rpcClientConfig.rpc_service_proxy = rpcClientChildElement->GetText();

        // be compatible with interface_name(new) and className(old)
        rpcClientChildElement = rpcClientElement->FirstChildElement("interface_name");
        if (rpcClientChildElement == nullptr) {
            rpcClientChildElement = rpcClientElement->FirstChildElement("className");
        }
        if (rpcClientChildElement == nullptr || rpcClientChildElement->GetText() == nullptr) {
            RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"interface_name\" in XML");
            return false;
        }
        rpcClientConfig.interface_name = rpcClientChildElement->GetText();

        return true;
    }

    RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "can not find rpc_client: " << profileName);

    return false;
}

bool RpcXMLParser::parseRpcLogLevel(XMLDocument* doc) {
    XMLElement* rpcLogElement = nullptr;
    XMLElement* rpcLogLevelElement = nullptr;
    std::string rpcLogLevel;

    if (m_setlog) {
        return true;
    }

    rpcLogElement = parseRootElement(doc, "rpc_log");
    if (rpcLogElement == nullptr) {
        return true;
    }

    rpcLogLevelElement = rpcLogElement->FirstChildElement("level");
    if (rpcLogLevelElement == nullptr) {
        RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "missing \"level\" in XML");
        return false;
    } else {
        rpcLogLevel = rpcLogLevelElement->GetText();
        if (std::strcmp(rpcLogLevel.c_str(), "None") == 0) {
            RpcLog::RpcLogLevel = RpcLogKind::None;
        } else if (std::strcmp(rpcLogLevel.c_str(), "Error") == 0) {
            RpcLog::RpcLogLevel = RpcLogKind::Error;
        } else if (std::strcmp(rpcLogLevel.c_str(), "Warning") == 0) {
            RpcLog::RpcLogLevel = RpcLogKind::Warning;
        } else if (std::strcmp(rpcLogLevel.c_str(), "Info") == 0) {
            RpcLog::RpcLogLevel = RpcLogKind::Info;
        } else {
            RpcLogError(RPC_XML, ReturnMessage::XML_ERROR, "Not expected level: " << rpcLogLevel.c_str());
            return false;
        }
    }

    m_setlog = true;

    return true;
}

}  // namespace rpcxml
}  // namespace rpc
}  // namespace vbs
