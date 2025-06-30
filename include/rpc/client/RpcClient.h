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

#ifndef INCLUDE_RPC_CLIENT_RPCCLIENT_H_
#define INCLUDE_RPC_CLIENT_RPCCLIENT_H_

#include <iostream>
#include <cstring>
#include <map>
#include <functional>
#include <string>

#include "../utils/RpcDataType.hpp"
#include "../xmlparser/RpcXmlParser.h"
#include "../rpc_dll.h"
#include "../utils/RpcReturnCode.hpp"
#include "../transports/ProxyTransport.h"

namespace vbs {
namespace rpc {
class ProxyMB;
class RpcFindMessage;
enum class RpcDiscoveryType : int8_t;
class RpcDiscoveryMessageType;

namespace transport {
class ProxyTransport;
}

namespace client {
using exception_callback = std::function<void(int32_t error_number)>;

class RpcClientFactory;
class RPC_DllAPI RpcServerObj {
 public:
    RpcServerObj(vbs::rpc::transport::ProxyTransport& in_transport, const std::string in_interface);

    RpcServerObj(const std::string in_interface);

    virtual ~RpcServerObj() {}

    vbs::rpc::transport::ProxyTransport* get_transport() { return m_transport; }

    int32_t sync_send(const char* const interface_name, const char* const operation_name,
                      const vbs::rpc::RpcMessageType* request, vbs::rpc::RpcMessageType* response, int32_t expire);

    int32_t async_send(const char* const interface_name, const char* const operation_name,
                       const vbs::rpc::RpcMessageType* request,
                       std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func, int32_t expire);

    int32_t event_register(const char* interface_name, const char* operation_name,
                           std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func);

    int32_t fire_forget_send(const char* interface_name, const char* operation_name,
                             const vbs::rpc::RpcMessageType* request);

    std::string get_interface() { return m_interface_name; }

    void set_transport(vbs::rpc::transport::ProxyTransport& in_transport);

 private:
    vbs::rpc::transport::ProxyTransport* m_transport = NULL;
    std::string m_interface_name;
};
}  // namespace client

// AD
class RPC_DllAPI RpcClient {
 public:
    friend class ProxyMB;

    RpcClient() : exception_func(nullptr) {}

    RpcClient(vbs::rpc::transport::ProxyTransport& in_transport, std::string in_interface_name);

    // RpcClient(std::string in_interface_name);

    virtual ~RpcClient();

    std::string get_interface() { return m_interface_name; }

    std::string get_operation() { return m_operation_name; }

    void find_cb(RpcDiscoveryType type, RpcDiscoveryMessageType* info);

    void set_proxyMB(ProxyMB* in_proxyMB);

    ProxyMB* get_proxyMB() { return m_proxyMB; }

    void add_client() {
        std::lock_guard<std::mutex> lock(m_clientnum_lock);
        m_client_num++;
    }

    void del_client() {
        std::lock_guard<std::mutex> lock(m_clientnum_lock);
        m_client_num--;
    }

    bool is_available();

    int32_t get_client_num() { return m_client_num; }

    int32_t sync_send(const vbs::rpc::RpcMessageType* request, vbs::rpc::RpcMessageType* response,
                      std::chrono::nanoseconds expire);

    int32_t async_send(const vbs::rpc::RpcMessageType* request,
                       std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func, std::chrono::nanoseconds expire);

    int32_t fire_forget_send(const vbs::rpc::RpcMessageType* request);

    int32_t event_register(std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func);

    void client_offline();

    void registerExceptionCallback(vbs::rpc::client::exception_callback callback) { exception_func = callback; }

 private:
    void set_transport(vbs::rpc::transport::ProxyTransport& in_transport);

    vbs::rpc::transport::ProxyTransport* transport = NULL;
    std::string m_interface_name;
    std::string m_operation_name = "operation";
    ProxyMB* m_proxyMB = NULL;
    int32_t m_client_num = 0;
    std::mutex m_clientnum_lock;
    RpcFindMessage* find_info;
    vbs::rpc::client::exception_callback exception_func;
};

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_CLIENT_RPCCLIENT_H_
