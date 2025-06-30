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

#include <client/RpcClient.h>
#include <client/RpcClientFactory.h>
#include <transports/ProxyTransport.h>
#include <transports/TCPProxyTransport.h>
#include <transports/RTPSProxyTransport.h>
#include <transports/UTCPProxyTransport.h>
#include <discovery/RpcDiscoveryProxy.h>
#include <utils/RpcLog.h>
#include <utils/RpcReturnCode.hpp>
#include "../strategies/ThreadPoolStrategy.h"

namespace vbs {
namespace rpc {
RpcClient::RpcClient(vbs::rpc::transport::ProxyTransport& in_transport, std::string in_interface_name)
    : find_info(nullptr), exception_func(nullptr) {
    transport = &in_transport;
    m_interface_name = std::move(in_interface_name);
    m_operation_name = "operation";
    m_client_num = 1;
}

// RpcClient::RpcClient(std::string in_interface_name) {
//     m_interface_name = in_interface_name;
//     m_operation_name = "operation";
//     m_client_num     = 1;
// }

void RpcClient::set_transport(vbs::rpc::transport::ProxyTransport& in_transport) {
    transport = &in_transport;
}

RpcClient::~RpcClient() {
    client::RpcClientFactory::m_clientregister_notify.lock();
    auto itToDel = m_proxyMB->ClientRegistry.find(m_interface_name);
    if (itToDel != m_proxyMB->ClientRegistry.end()) {
        m_proxyMB->ClientRegistry.erase(itToDel);
        m_proxyMB->m_discovery_proxy->stop();
    }
    client::RpcClientFactory::m_clientregister_notify.unlock();
    if (m_proxyMB->ClientRegistry.empty()) {
        (void)client::RpcClientFactory::erase_RpcProxyMB(m_proxyMB->m_proxyName);
        delete m_proxyMB;
    }
}

void RpcClient::find_cb(RpcDiscoveryType type, RpcDiscoveryMessageType* info) {
    (void)info;
    if (type == RpcDiscoveryType::OFFER) {
        RpcOfferMessage* offer_info = static_cast<RpcOfferMessage*>(info);
        m_proxyMB->find_success = 1;
        m_proxyMB->transport_type = static_cast<vbs::rpc::TransportType>(offer_info->transport_type);
        m_proxyMB->m_proxyName = offer_info->service_name;
        m_proxyMB->m_serverip = offer_info->ip;
        m_proxyMB->host_id = offer_info->host_id;
        m_proxyMB->init_transport();
        transport = m_proxyMB->transport;

        std::function<vbs::rpc::ProxyMB*()> func = [this]() {
            return m_proxyMB;
        };
        vbs::rpc::client::RpcClientFactory::RegisterRpcProxyMB(m_proxyMB->m_proxyName, std::move(func));

    } else if (type == RpcDiscoveryType::FAIL) {
        m_proxyMB->find_success = 0;
    } else {
        m_proxyMB->find_success = -1;
    }
}

void RpcClient::set_proxyMB(ProxyMB* in_proxyMB) {
    m_proxyMB = in_proxyMB;
    int32_t ret = -1;

    if (transport == nullptr) {
        find_info = new RpcFindMessage(m_interface_name);
        ret = m_proxyMB->m_discovery_proxy->run(static_cast<TransportType>(m_proxyMB->discovery_transport),
                                                m_proxyMB->m_discovery_remote_addr);
        if (ret != ReturnMessage::OK) {
            RpcLogError(RPC_DISCOVERY, vbs::rpc::ReturnMessage::INITIALIZE_ERROR, "run discovery transport fail: ");
            return;
        }
        while (!m_proxyMB->m_discovery_proxy->is_available()) {
            vbs::rpc::sleep(50);
        }

        // auto find_cb = [&](RpcDiscoveryType type, RpcDiscoveryMessageType *info) {
        //     (void)info;
        //     if (type == RpcDiscoveryType::OFFER) {
        //         RpcOfferMessage *offer_info = dynamic_cast<RpcOfferMessage*>(info);
        //         m_proxyMB->find_success = 1;
        //         m_proxyMB->transport_type = static_cast<vbs::rpc::TransportType>(offer_info->transport_type);
        //         m_proxyMB->m_proxyName = offer_info->service_name;
        //         m_proxyMB->m_serverip = offer_info->ip;
        //         m_proxyMB->host_id = offer_info->host_id;
        //         m_proxyMB->init_transport();
        //         transport = m_proxyMB->transport;

        //         std::function<vbs::rpc::ProxyMB*()> func = [this]() { return m_proxyMB; };
        //         vbs::rpc::client::RpcClientFactory::RegisterRpcProxyMB(m_proxyMB->m_proxyName, func);

        //     } else if (type == RpcDiscoveryType::FAIL) {
        //         m_proxyMB->find_success = 0;
        //     } else {
        //         m_proxyMB->find_success = -1;
        //     }
        // };

        auto discoveryTask = [this]() {
            // 确保 find_cb 是一个可调用对象. 使用 lambda 捕获 `this` 指针, 调用 find_cb
            auto callback = [this](RpcDiscoveryType type, RpcDiscoveryMessageType* info) {
                find_cb(type, info);
            };

            int ret = m_proxyMB->m_discovery_proxy->find_service(find_info, callback);
            int32_t try_count = 0;
            while (ret != ReturnMessage::OK) {
                try_count++;
                ret = m_proxyMB->m_discovery_proxy->find_service(find_info, callback);
                std::this_thread::sleep_for(std::chrono::milliseconds(50 * try_count));
                if (try_count > 50) {
                    break;
                }
            }

            delete find_info;

            if (ret != ReturnMessage::OK) {
                RpcLogError(RPC_DISCOVERY, ret, "run discovery find_service fail: ");
            }
        };

        // 调用 schedule 来在某个线程中执行 Lambda 函数
        m_proxyMB->pool->schedule(discoveryTask);

        // ret = m_proxyMB->m_discovery_proxy->find_service(find_info, find_cb);
        // int32_t try_count = 0;
        // while (ret != ReturnMessage::OK)
        // {
        //     try_count++;
        //     ret = m_proxyMB->m_discovery_proxy->find_service(find_info, find_cb);
        //     std::this_thread::sleep_for(std::chrono::milliseconds(50 * try_count));
        //     if (try_count > 50) {
        //         break;
        //     }
        // }

        // if (ret != ReturnMessage::OK) {
        //     RpcLogError(RPC_DISCOVERY, vbs::rpc::ReturnMessage::SERVER_NOT_FOUND, "run discovery find_service fail: ");
        //     return;
        // }
    }
}

bool RpcClient::is_available() {
    if (transport == nullptr) {
        return false;
    }
    return transport->is_available();
}

int32_t RpcClient::sync_send(const vbs::rpc::RpcMessageType* request, vbs::rpc::RpcMessageType* response,
                             std::chrono::nanoseconds expire) {
    return transport->sync_send(m_interface_name.c_str(), m_operation_name.c_str(), request, response, expire);
}

int32_t RpcClient::async_send(const vbs::rpc::RpcMessageType* request,
                              std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func,
                              std::chrono::nanoseconds expire) {
    return transport->async_send(m_interface_name.c_str(), m_operation_name.c_str(), request, std::move(func), expire);
}

int32_t RpcClient::fire_forget_send(const vbs::rpc::RpcMessageType* request) {
    return transport->fire_forget_send(m_interface_name.c_str(), m_operation_name.c_str(), request);
}

int32_t RpcClient::event_register(std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func) {
    return transport->event_register(m_interface_name.c_str(), m_operation_name.c_str(), std::move(func));
}

void RpcClient::client_offline() {
    transport->client_offline(m_interface_name.c_str());
}

namespace client {
RpcServerObj::RpcServerObj(vbs::rpc::transport::ProxyTransport& in_transport, const std::string in_interface) {
    m_transport = &in_transport;
    m_interface_name = in_interface;
}

RpcServerObj::RpcServerObj(const std::string in_interface) {
    m_interface_name = in_interface;
}

void RpcServerObj::set_transport(vbs::rpc::transport::ProxyTransport& in_transport) {
    m_transport = &in_transport;
}

int32_t RpcServerObj::sync_send(const char* const interface_name, const char* const operation_name,
                                const vbs::rpc::RpcMessageType* request, vbs::rpc::RpcMessageType* response,
                                int32_t expire) {
    return m_transport->sync_send(interface_name, operation_name, request, response, expire);
}

int32_t RpcServerObj::async_send(const char* const interface_name, const char* const operation_name,
                                 const vbs::rpc::RpcMessageType* request,
                                 std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func, int32_t expire) {
    return m_transport->async_send(interface_name, operation_name, request, std::move(func), expire);
}

int32_t RpcServerObj::event_register(const char* interface_name, const char* operation_name,
                                     std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func) {
    return m_transport->event_register(interface_name, operation_name, std::move(func));
}

int32_t RpcServerObj::fire_forget_send(const char* interface_name, const char* operation_name,
                                       const vbs::rpc::RpcMessageType* request) {
    return m_transport->fire_forget_send(interface_name, operation_name, request);
}

RpcClient* RpcClientFactory::CreateRpcClient(const std::string&, const std::string&) {
    return nullptr;
}

std::map<std::string, std::function<ProxyMB*()>> RpcClientFactory::ProxyMBRegistry;
std::mutex vbs::rpc::client::RpcClientFactory::m_clientregister;
std::mutex vbs::rpc::client::RpcClientFactory::m_clientregister_notify;

ProxyMB* RpcClientFactory::CreateRpcProxyMB(const std::string& proxy_name) {
    if (proxy_name.empty()) {
        return nullptr;
    }
    auto it = ProxyMBRegistry.find(proxy_name);
    if (it != ProxyMBRegistry.end()) {
        return it->second();
    }
    return nullptr;  // 类型未注册
}

size_t RpcClientFactory::erase_RpcProxyMB(const std::string proxy_name) {
    return ProxyMBRegistry.erase(proxy_name);
}

void RpcClientFactory::RegisterRpcProxyMB(const std::string& proxy_name, std::function<ProxyMB*()> creator) {
    if (!proxy_name.empty()) {
        ProxyMBRegistry[proxy_name] = std::move(creator);
    }
}

void RpcClientFactory::DestroyRpcClient(RpcClient* cli) {
    std::lock_guard<std::mutex> lock(vbs::rpc::client::RpcClientFactory::m_clientregister);
    if (nullptr == cli) {
        RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::BAD_PARAMETER,
                    "DestroyRpcClient input RpcClient ptr is nullptr");
        return;
    }
    cli->del_client();
    if (cli->get_client_num() == 0) {
        // send destroy message to server
        { cli->client_offline(); }
        RpcLogInfo(RPC_CLIENT, "DestroyRpcClient");
        delete cli;
    }
}

}  // namespace client
}  // namespace rpc
}  // namespace vbs
