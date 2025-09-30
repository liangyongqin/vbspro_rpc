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

#include <client/ProxyMB.h>
#include <client/RpcClientFactory.h>
#include <transports/ProxyTransport.h>
#include <transports/TCPProxyTransport.h>
#include <transports/RTPSProxyTransport.h>
#include <transports/UTCPProxyTransport.h>
#include <transports/UDSProxyTransport.h>
#include <discovery/RpcDiscoveryProxy.h>
#include <utils/RpcLog.h>
#include <utils/RpcReturnCode.hpp>
#include <utils/Utilities.h>
#include "../strategies/ThreadPoolStrategy.h"

#define CLIENT_THREAD_POOL 3U

namespace vbs {
namespace rpc {

extern RpcDiscoveryProxy discovery_proxy;

ProxyMB::ProxyMB() {
    transport_type = TCP;
    pool = NULL;
    transport = NULL;
    m_discovery_proxy = &discovery_proxy;
}

ProxyMB::ProxyMB(vbs::rpc::rpcxml::RpcXMLParser& rpcConfig) {
    transport = NULL;

    m_discovery_proxy = &discovery_proxy;
    discovery_flag = rpcConfig.RpcXML_Client_get_discovery_enable();
    discovery_transport = rpcConfig.RpcXML_Client_get_discovery_transport();
    m_discovery_remote_addr = rpcConfig.RpcXML_Client_get_discovery_remote_address();

    m_heartbeat_interval = rpcConfig.RpcXML_Client_get_heartbeat_interval();
    m_heartbeat_threshold_count = rpcConfig.RpcXML_Client_get_heartbeat_threshold_count();

    pool = new vbs::rpc::strategy::ThreadPoolStrategy(CLIENT_THREAD_POOL);

    if (discovery_flag) {
        // 赋值放到get server info之后
        // uint32_t type = rpcConfig.RpcXML_Client_get_transport();
        // transport_type = static_cast<vbs::rpc::TransportType>(type);
        // m_proxyName = rpcConfig.RpcXML_Client_get_proxy();
        // m_serverip = rpcConfig.RpcXML_Client_get_serverip();
    } else {
        uint32_t type = rpcConfig.RpcXML_Client_get_transport();
        transport_type = static_cast<vbs::rpc::TransportType>(type);
        m_proxyName = rpcConfig.RpcXML_Client_get_proxy();
        m_serverip = rpcConfig.RpcXML_Client_get_serverip();

        init_transport();
    }
}

ProxyMB::~ProxyMB() {
    transport->Heartbeat_OverTime_Stat.mutexWait.lock();
    transport->delete_flag = true;
    transport->close_flag = true;
    transport->Heartbeat_OverTime_Stat.condWait.notify_one();
    transport->Heartbeat_OverTime_Stat.mutexWait.unlock();

    Delete_Proxy();
}

void ProxyMB::init_transport() {
    if (TransportType::TCP == transport_type) {
        transport = new vbs::rpc::transport::TCPProxyTransport(m_serverip.c_str());
        transport->m_proxyMB = this;
        transport->setStrategy(*pool);
        transport->initconnect();
    } else if (TransportType::LOCAL == transport_type) {
        std::string localpath = "/tmp/" + m_proxyName;
        transport = new vbs::rpc::transport::TCPProxyTransport(localpath.c_str());
        transport->m_proxyMB = this;
        transport->setStrategy(*pool);
        transport->initconnect();
    } else if (TransportType::RTPS == transport_type) {
        // uint32_t Locator_id = get_host_id() + get_process_id();
        std::stringstream ss;
        ss << m_proxyName << "_Reply";
        std::string proxy_topic_name = ss.str();
        std::string service_topic_name = m_proxyName + "_Request";
        transport = new vbs::rpc::transport::RTPSProxyTransport(proxy_topic_name.c_str(), service_topic_name.c_str());
        transport->m_proxyMB = this;
        transport->setStrategy(*pool);
        transport->initconnect();
    } else if (TransportType::UTCP == transport_type) {
        /* 获取ip端口字符串 */
        std::string ip_port = m_serverip;
        /* 找到冒号的位置 */
        size_t colonPos = ip_port.find(':');
        /* 提取IP地址 */
        std::string ip = ip_port.substr(0, colonPos);
        /* 提取端口并转换为int */
        int32_t port;
        std::istringstream(ip_port.substr(colonPos + 1)) >> port;

        transport = new vbs::rpc::transport::UTCPProxyTransport(ip, port, m_proxyName);
        transport->m_proxyMB = this;
        transport->setStrategy(*pool);
        transport->initconnect();
    } else if (TransportType::UDS == transport_type) {
#if !defined(_WIN32)
        transport = new vbs::rpc::transport::UDSProxyTransport(m_proxyName);
        transport->m_proxyMB = this;
        transport->setStrategy(*pool);
        transport->initconnect();
#else
        RpcLogError(RPC_CLIENT, ReturnMessage::TRANSPORT_ERROR, "UDS transport is not supported on Windows");
        throw std::runtime_error("UDS transport is not supported on Windows");
#endif
    }

    RpcLogInfo(RPC_CLIENT, "proxy manage block create transport success: " << m_proxyName);
    if ((TransportType::TCP == transport_type) || (TransportType::LOCAL == transport_type)) {
        try {
            /* start recv thread
            * create recv handle for response recvive
            */
            transport->getStrategy().schedule([this]() {
#if defined(__unix__)
                std::string thread_name = "RPCCrecv";
                (void)pthread_setname_np(pthread_self(), thread_name.c_str());
#endif  // defined(__unix__)
                transport->handle_recv();
            });
        } catch (...) {
            RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception: recv");
            throw;
        }
    } else if ((TransportType::UTCP == transport_type) || (TransportType::UDS == transport_type)) {
        if (transport->connect_flag == 0) {
            transport->getStrategy().schedule([this]() {
#if defined(__unix__)
                std::string thread_name = "RPCCreconnect";
                (void)pthread_setname_np(pthread_self(), thread_name.c_str());
#endif  // defined(__unix__)
                transport->reconnect();
            });
        }
    }
    try {
        /*
        * start heartbeat thread for send heartbeat to server
        */
        transport->getStrategy().schedule([this]() {
#if defined(__unix__)
            std::string thread_name = "RPCCheartbeat";
            (void)pthread_setname_np(pthread_self(), thread_name.c_str());
#endif  // defined(__unix__)
            RpcLogInfo(RPC_CLIENT, "proxy manage block start sending heartbeat, interval: "
                                       << m_heartbeat_interval << ", threshold_count: " << m_heartbeat_threshold_count);
            transport->heartbeat(m_heartbeat_interval, m_heartbeat_threshold_count);
        });
    } catch (...) {
        RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception: heartbeat");
        throw;
    }
}

vbs::rpc::RpcClient* ProxyMB::CreateRpcClient(const std::string& client_name) {
    std::lock_guard<std::mutex> lock(client::RpcClientFactory::m_clientregister_notify);
    auto it = ClientRegistry.find(client_name);
    if (it != ClientRegistry.end()) {
        it->second()->add_client();
        return it->second();
    }
    return nullptr;  // 类型未注册
}

void ProxyMB::RegisterRpcClient(const std::string& client_name, std::function<vbs::rpc::RpcClient*()> creator) {
    std::lock_guard<std::mutex> lock(client::RpcClientFactory::m_clientregister_notify);
    ClientRegistry[client_name] = std::move(creator);
}

void ProxyMB::NotifyAllClientException(int32_t error_number) {
    if (!transport->delete_flag) {
        std::lock_guard<std::mutex> lock(client::RpcClientFactory::m_clientregister_notify);
        for (auto& it : ClientRegistry) {
            auto client = it.second();
            if (client->exception_func) {
                client->exception_func(error_number);
            }
        }
    }
}

void ProxyMB::Delete_Proxy() {
    transport->shutdown();
    transport->socket_lock.lock();
    transport->close_sockfd();
    transport->clean_async();
    transport->clean_sync();
    transport->socket_lock.unlock();

    try {
        if (pool != nullptr) {
            pool->wait();
        }
    } catch (...) {
        RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception when stop threadpool");
    }

    delete pool;
    delete transport;
}

}  // namespace rpc
}  // namespace vbs
